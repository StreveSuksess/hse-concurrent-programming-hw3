package edu.hse.concurrency.metrics;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(10)
class MetricsConcurrencyTest {
    private final MetricsRegistry registry = new MetricsRegistryImpl();

    @Test
    void snapshotAndScrapeKeepOneTimerStateWhileOtherThreadsRegisterAndRecord() throws Exception {
        var timer = registry.timer("latency_seconds", Map.of(), 0, 10);
        var start = new CountDownLatch(1);
        int workers = 4;
        int rounds = 2_000;
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var writers = new ArrayList<Future<?>>();
            for (int i = 0; i < workers; i++) {
                int worker = i;
                writers.add(executor.submit(() -> {
                    start.await();
                    for (int j = 0; j < rounds; j++) {
                        timer.record(10);
                        if (j % 100 == 0) {
                            registry.gauge("queue", Map.of("worker", "" + worker, "round", "" + j));
                        }
                    }
                    return null;
                }));
            }
            start.countDown();
            do {
                TimerSnapshot snapshot = timer.snapshot();
                long n = snapshot.count();
                assertEquals(10 * n, snapshot.totalNanos());
                assertEquals(n == 0 ? 0 : 10, snapshot.maxNanos());
                assertEquals(List.of(0L, n, n), snapshot.cumulativeBuckets());

                var samples = new HashMap<String, String>();
                registry.scrape().lines().filter(line -> line.startsWith("latency_seconds_")).forEach(line -> {
                    String[] fields = line.split(" ");
                    samples.put(fields[0], fields[1]);
                });
                long count = Long.parseLong(samples.get("latency_seconds_count"));
                assertEquals("0", samples.get("latency_seconds_bucket{le=\"0\"}"));
                assertEquals(Long.toString(count), samples.get("latency_seconds_bucket{le=\"0.00000001\"}"));
                assertEquals(Long.toString(count), samples.get("latency_seconds_bucket{le=\"+Inf\"}"));
                assertEquals(count * 10, new BigDecimal(samples.get("latency_seconds_sum"))
                        .movePointRight(9).longValueExact());
            } while (writers.stream().anyMatch(task -> !task.isDone()));
            for (var writer : writers) {
                writer.get();
            }
        }
        assertEquals(workers * rounds, timer.snapshot().count());
        assertEquals(workers * (rounds / 100), registry.scrape().lines().filter(line -> line.startsWith("queue{")).count());
    }

    @Test
    void conflictingConcurrentFamiliesPublishOnlyTheWinningSeries() throws Exception {
        var events = new ConcurrentLinkedQueue<MetricId>();
        registry.onRegistration((id, type) -> events.add(id));
        var start = new CountDownLatch(1);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var attempts = new ArrayList<Future<Boolean>>();
            for (int i = 0; i < 2; i++) {
                int boundary = i;
                attempts.add(executor.submit(() -> {
                    start.await();
                    try {
                        registry.timer("latency_seconds", Map.of("worker", "" + boundary), boundary);
                        return true;
                    } catch (IllegalArgumentException expected) {
                        return false;
                    }
                }));
            }
            start.countDown();
            assertNotEquals(attempts.getFirst().get(), attempts.getLast().get());
        }
        assertEquals(1, events.size());
        assertEquals(1, registry.scrape().lines().filter(line -> line.startsWith("latency_seconds_count")).count());
    }

    @Test
    void closingSubscriptionDuringDeliveryPreservesPendingCallback() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var events = new ConcurrentLinkedQueue<String>();
        registry.onRegistration((id, type) -> {
            if (id.name().equals("first")) {
                entered.countDown();
                try {
                    assertTrue(release.await(4, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
            }
            throw new IllegalStateException();
        });
        Registration later = registry.onRegistration((id, type) -> events.add(id.name()));
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var pending = executor.submit(() -> registry.gauge("first", Map.of()));
            try {
                assertTrue(entered.await(4, TimeUnit.SECONDS));
                later.close();
                later.close();
                Gauge published = registry.gauge("first", Map.of());
                published.set(7);
                registry.gauge("second", Map.of());
            } finally {
                release.countDown();
            }
            assertEquals(7, pending.get().get());
        }
        assertEquals(List.of("first"), List.copyOf(events));
    }

    @Test
    void repeatedSubscriptionsAreIndependentAndAllowNestedRegistration() {
        var events = new ArrayList<String>();
        RegistrationListener listener = (id, type) -> {
            events.add(id.name());
            if (id.name().equals("outer")) {
                registry.counter("nested_total", Map.of());
            }
        };
        Registration first = registry.onRegistration(listener);
        try (Registration second = registry.onRegistration(listener)) {
            registry.gauge("outer", Map.of());
            first.close();
            first.close();
            registry.gauge("next", Map.of());
        }
        registry.gauge("after", Map.of());
        assertEquals(List.of("outer", "nested_total", "nested_total", "outer", "next"), events);
    }

    @Test
    void invalidArgumentsDoNotPublishSeriesOrReserveTimerBounds() {
        var tags = new HashMap<String, String>();
        tags.put("bad tag", null);
        assertThrows(NullPointerException.class, () -> registry.timer("!", tags, -1));
        assertThrows(NullPointerException.class, () -> registry.timer("!", Map.of(), (long[]) null));
        assertThrows(IllegalArgumentException.class, () -> registry.timer("latency_seconds", Map.of(), 2, 2));
        assertThrows(IllegalArgumentException.class, () -> registry.timer("latency_seconds", Map.of(), -1));
        assertThrows(IllegalArgumentException.class, () -> registry.timer("latency_seconds", Map.of()));
        assertThrows(IllegalArgumentException.class, () -> registry.timer("latency_seconds", Map.of(), new long[21]));
        assertThrows(IllegalArgumentException.class, () -> registry.gauge("bad_bucket", Map.of()));
        assertEquals("", registry.scrape());
        var timer = registry.timer("latency_seconds", Map.of(), Long.MAX_VALUE);
        timer.record(Long.MAX_VALUE);
        assertTrue(registry.scrape().contains("latency_seconds_bucket{le=\"9223372036.854775807\"} 1\n"));
    }
}
