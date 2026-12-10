package org.owlang.night.actuator;

import dev.oreo.Interpreter;

/** Low-cardinality HTTP/latency counters, no raw URLs or client IDs. */
public final class NightMetrics {
    private static final long[] UPPER_NANOS = {
        5_000_000L, 10_000_000L, 25_000_000L, 50_000_000L, 100_000_000L,
        250_000_000L, 500_000_000L, 1_000_000_000L, 2_500_000_000L,
        5_000_000_000L, 10_000_000_000L
    };
    private static final String[] UPPER_SECONDS = {
        "0.005", "0.01", "0.025", "0.05", "0.1", "0.25",
        "0.5", "1", "2.5", "5", "10"
    };
    private static final String LATENCY = "night_http_request_duration_seconds";

    // One exclusive bucket per request; render cumulative buckets from a coherent snapshot.
    private final long[] buckets = new long[UPPER_NANOS.length];
    private long total;
    private long errors;
    private long unauthorized;
    private long durationMillis;
    private double durationSeconds;

    public synchronized void observe(int status, long elapsedNanos) {
        long nanos = Math.max(0, elapsedNanos);
        total++;
        if (status >= 500) errors++;
        if (status == 401 || status == 403) unauthorized++;
        durationMillis += nanos / 1_000_000;
        durationSeconds += nanos / 1_000_000_000.0;
        for (int i = 0; i < UPPER_NANOS.length; i++) {
            if (nanos <= UPPER_NANOS[i]) {
                buckets[i]++;
                break;
            }
        }
    }

    /** Prometheus 0.0.4 exposition text, no user-controlled labels. */
    public String prometheus() {
        long count, failures, denied, millis;
        double seconds;
        long[] observed;
        synchronized (this) {
            count = total;
            failures = errors;
            denied = unauthorized;
            millis = durationMillis;
            seconds = durationSeconds;
            observed = buckets.clone();
        }
        var output = new StringBuilder(
              "# HELP night_http_requests_total Total HTTP requests observed by Night\n"
            + "# TYPE night_http_requests_total counter\n"
            + "night_http_requests_total " + count + "\n"
            + "# HELP night_http_server_errors_total HTTP 5xx responses\n"
            + "# TYPE night_http_server_errors_total counter\n"
            + "night_http_server_errors_total " + failures + "\n"
            + "# HELP night_http_access_denied_total HTTP 401/403 responses\n"
            + "# TYPE night_http_access_denied_total counter\n"
            + "night_http_access_denied_total " + denied + "\n"
            + "# HELP night_http_request_duration_seconds_total Aggregate request duration\n"
            + "# TYPE night_http_request_duration_seconds_total counter\n"
            + "night_http_request_duration_seconds_total " + (millis / 1000.0) + "\n");
        output.append("# HELP ").append(LATENCY).append(" HTTP request duration in seconds\n")
              .append("# TYPE ").append(LATENCY).append(" histogram\n");
        long cumulative = 0;
        for (int i = 0; i < observed.length; i++) {
            cumulative += observed[i];
            appendBucket(output, UPPER_SECONDS[i], cumulative);
        }
        appendBucket(output, "+Inf", count);
        return output.append(LATENCY).append("_sum ").append(seconds).append('\n')
                     .append(LATENCY).append("_count ").append(count).append('\n').toString();
    }

    private static void appendBucket(StringBuilder output, String le, long count) {
        output.append(LATENCY).append("_bucket{le=\"").append(le)
              .append("\"} ").append(count).append('\n');
    }

    public synchronized Interpreter.OwRecord snapshot() {
        Interpreter.OwRecord result = new Interpreter.OwRecord();
        result.put("requests", total);
        result.put("server_errors", errors);
        result.put("access_denied", unauthorized);
        result.put("duration_ms_total", durationMillis);
        return result;
    }
}
