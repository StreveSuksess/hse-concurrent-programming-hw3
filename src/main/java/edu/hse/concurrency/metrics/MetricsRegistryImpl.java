package edu.hse.concurrency.metrics;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Supplier;

public class MetricsRegistryImpl implements MetricsRegistry {

    private final Object registrationLock = new Object();
    private final ConcurrentMap<String, Family> families = new ConcurrentHashMap<>();
    private final List<Subscription> subscriptions = new ArrayList<>();

    private static final class Family {
        final MetricType type;
        final long[] bounds;
        final ConcurrentMap<Map<String, String>, StoredMetric> series = new ConcurrentHashMap<>();

        Family(MetricType type, long[] bounds) {
            this.type = type;
            this.bounds = bounds;
        }
    }

    @Override
    public Counter counter(String name, Map<String, String> tags) {
        var id = new MetricId(name, tags);
        if (!name.endsWith("_total")) {
            throw new IllegalArgumentException("Counter name must end with _total");
        }
        return (Counter) register(id, MetricType.COUNTER, null, EventCounter::new);
    }

    @Override
    public Gauge gauge(String name, Map<String, String> tags) {
        var id = new MetricId(name, tags);
        if (name.endsWith("_total") || name.endsWith("_seconds") || name.endsWith("_bucket")
                || name.endsWith("_count") || name.endsWith("_sum")) {
            throw new IllegalArgumentException("Reserved gauge suffix: " + name);
        }
        return (Gauge) register(id, MetricType.GAUGE, null, ValueGauge::new);
    }

    @Override
    public Timer timer(String name, Map<String, String> tags, long... upperBoundsNanos) {
        Objects.requireNonNull(upperBoundsNanos, "upperBoundsNanos");
        var id = new MetricId(name, tags);
        if (!name.endsWith("_seconds")) {
            throw new IllegalArgumentException("Timer name must end with _seconds");
        }
        long[] bounds = upperBoundsNanos.clone();
        if (bounds.length < 1 || bounds.length > 20) {
            throw new IllegalArgumentException("Expected 1 to 20 bucket bounds");
        }
        long previous = -1;
        for (long bound : bounds) {
            if (bound <= previous) {
                throw new IllegalArgumentException("Bounds must be nonnegative and strictly increasing");
            }
            previous = bound;
        }
        return (Timer) register(id, MetricType.TIMER, bounds, () -> new HistogramTimer(bounds));
    }

    private StoredMetric register(MetricId id, MetricType type, long[] bounds, Supplier<StoredMetric> create) {
        StoredMetric metric;
        List<Subscription> recipients;
        synchronized (registrationLock) {
            Family family = families.get(id.name());
            boolean newFamily = family == null;
            if (newFamily) {
                family = new Family(type, bounds);
            } else if (!Arrays.equals(family.bounds, bounds)) {
                throw new IllegalArgumentException("Conflicting bounds for " + id.name());
            }
            metric = family.series.get(id.tags());
            if (metric != null) {
                return metric;
            }
            metric = create.get();
            family.series.put(id.tags(), metric);
            if (newFamily) {
                families.put(id.name(), family);
            }
            recipients = List.copyOf(subscriptions);
        }
        for (Subscription subscription : recipients) {
            try {
                subscription.listener.onRegistration(id, type);
            } catch (RuntimeException ignored) {
                // A failing callback must not interrupt delivery to other subscribers.
            }
        }
        return metric;
    }

    @Override
    public String scrape() {
        var text = new PrometheusText();
        families.forEach((name, family) -> {
            text.header(name, family.type);
            family.series.forEach((tags, metric) -> text.series(name, tags, metric, family.bounds));
        });
        return text.toString();
    }

    @Override
    public Registration onRegistration(RegistrationListener listener) {
        var subscription = new Subscription(Objects.requireNonNull(listener, "listener"));
        synchronized (registrationLock) {
            subscriptions.add(subscription);
        }
        return subscription;
    }

    private final class Subscription implements Registration {
        final RegistrationListener listener;

        Subscription(RegistrationListener listener) {
            this.listener = listener;
        }

        @Override
        public void close() {
            synchronized (registrationLock) {
                subscriptions.remove(this);
            }
        }
    }
}
