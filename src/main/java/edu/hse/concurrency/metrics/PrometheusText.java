package edu.hse.concurrency.metrics;

import java.math.BigDecimal;
import java.util.Map;
import java.util.StringJoiner;

final class PrometheusText {
    private final StringBuilder out = new StringBuilder();

    void header(String name, MetricType type) {
        String keyword = switch (type) {
            case COUNTER -> "counter";
            case GAUGE -> "gauge";
            case TIMER -> "histogram";
        };
        out.append("# TYPE ").append(name).append(' ').append(keyword).append('\n');
    }

    void series(String name, Map<String, String> tags, StoredMetric metric, long[] bounds) {
        var labels = new StringJoiner(",");
        tags.forEach((key, value) -> labels.add(key + "=\"" + escape(value) + "\""));
        String suffix = labels.length() == 0 ? "" : "{" + labels + "}";
        switch (metric) {
            case EventCounter counter -> sample(name, suffix, Long.toString(counter.count()));
            case ValueGauge gauge -> sample(name, suffix, Long.toString(gauge.get()));
            case HistogramTimer timer -> {
                TimerSnapshot snapshot = timer.snapshot();
                String prefix = labels.length() == 0 ? "{le=\"" : "{" + labels + ",le=\"";
                for (int i = 0; i <= bounds.length; i++) {
                    String limit = i == bounds.length ? "+Inf" : seconds(bounds[i]);
                    sample(name + "_bucket", prefix + limit + "\"}", snapshot.cumulativeBuckets().get(i).toString());
                }
                sample(name + "_count", suffix, Long.toString(snapshot.count()));
                sample(name + "_sum", suffix, seconds(snapshot.totalNanos()));
            }
        }
    }

    private void sample(String name, String labels, String value) {
        out.append(name).append(labels).append(' ').append(value).append('\n');
    }

    private static String escape(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
    }

    private static String seconds(long nanos) {
        return BigDecimal.valueOf(nanos, 9).stripTrailingZeros().toPlainString();
    }

    @Override
    public String toString() {
        return out.toString();
    }
}
