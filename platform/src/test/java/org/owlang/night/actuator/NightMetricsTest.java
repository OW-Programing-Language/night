package org.owlang.night.actuator;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class NightMetricsTest {
    @Test void exposesWellFormedPrometheusCounters() {
        NightMetrics metrics = new NightMetrics();
        metrics.observe(200, 1_500_000_000L);
        metrics.observe(403, 500_000_000L);
        String output = metrics.prometheus();
        assertTrue(output.contains("night_http_requests_total 2\n"));
        assertTrue(output.contains("night_http_access_denied_total 1\n"));
        assertTrue(output.contains("night_http_request_duration_seconds_total 2.0\n"));
        assertFalse(output.contains("\\n"));
        assertTrue(output.lines().filter(line -> line.contains("{"))
                .allMatch(line -> line.startsWith("night_http_request_duration_seconds_bucket{le=\"")));
    }

    @Test void exposesInclusiveCumulativeBucketsAndAccurateSum() {
        NightMetrics metrics = new NightMetrics();
        metrics.observe(200, -1);
        metrics.observe(200, 500_000);
        metrics.observe(200, 5_000_000);
        metrics.observe(200, 5_000_001);
        metrics.observe(500, 10_000_000_001L);
        String output = metrics.prometheus();
        String name = "night_http_request_duration_seconds";
        assertTrue(output.contains("# TYPE " + name + " histogram\n"));
        assertTrue(output.contains(name + "_bucket{le=\"0.005\"} 3\n"));
        assertTrue(output.contains(name + "_bucket{le=\"0.01\"} 4\n"));
        assertTrue(output.contains(name + "_bucket{le=\"10\"} 4\n"));
        assertTrue(output.contains(name + "_bucket{le=\"+Inf\"} 5\n"));
        assertTrue(output.contains(name + "_count 5\n"));
        double sum = output.lines().filter(line -> line.startsWith(name + "_sum "))
                .mapToDouble(line -> Double.parseDouble(line.substring((name + "_sum ").length())))
                .findFirst().orElseThrow();
        assertEquals(10.010500002, sum, 1e-12);
    }

    @Test void includesZeroValuedBucketsBeforeTheFirstRequest() {
        String output = new NightMetrics().prometheus();
        assertTrue(output.contains("night_http_request_duration_seconds_bucket{le=\"+Inf\"} 0\n"));
        assertTrue(output.contains("night_http_request_duration_seconds_count 0\n"));
    }

    @Test void concurrentObservationsAndScrapesKeepTheSampleCountCoherent() throws Exception {
        NightMetrics metrics = new NightMetrics();
        var pool = Executors.newFixedThreadPool(3);
        var ready = new CountDownLatch(1);
        try {
            var fast = pool.submit(() -> record(metrics, ready, 1_000_000L));
            var slow = pool.submit(() -> record(metrics, ready, 12_000_000_000L));
            var scrape = pool.submit(() -> {
                ready.await();
                for (int i = 0; i < 100; i++) {
                    String output = metrics.prometheus();
                    assertEquals(sample(output, "night_http_requests_total"),
                            sample(output, "night_http_request_duration_seconds_count"));
                    assertEquals(sample(output, "night_http_request_duration_seconds_count"),
                            sample(output, "night_http_request_duration_seconds_bucket{le=\"+Inf\"}"));
                }
                return null;
            });
            ready.countDown();
            fast.get(5, TimeUnit.SECONDS);
            slow.get(5, TimeUnit.SECONDS);
            scrape.get(5, TimeUnit.SECONDS);
            assertEquals(2_000, sample(metrics.prometheus(), "night_http_request_duration_seconds_count"));
            assertEquals(1_000, sample(metrics.prometheus(), "night_http_request_duration_seconds_bucket{le=\"10\"}"));
        } finally {
            pool.shutdownNow();
        }
    }

    private static Void record(NightMetrics metrics, CountDownLatch start, long nanos) throws InterruptedException {
        start.await();
        for (int i = 0; i < 1_000; i++) metrics.observe(200, nanos);
        return null;
    }

    private static long sample(String output, String name) {
        String prefix = name + " ";
        return output.lines().filter(line -> line.startsWith(prefix))
                .mapToLong(line -> Long.parseLong(line.substring(prefix.length()))).findFirst().orElseThrow();
    }

    @Test void countsOnlyLowCardinalityStatuses() {
        NightMetrics metrics = new NightMetrics();
        metrics.observe(200, 10_000_000L);
        metrics.observe(401, 2_000_000L);
        metrics.observe(500, 6_000_000L);
        assertEquals(3L, metrics.snapshot().get("requests"));
        assertEquals(1L, metrics.snapshot().get("server_errors"));
        assertEquals(1L, metrics.snapshot().get("access_denied"));
        assertEquals(18L, metrics.snapshot().get("duration_ms_total"));
    }
}
