package kz.tasktracker.benchmark;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Built-in Java 21 load generator (80% reads / 20% writes) for before/after benchmarks.
 * Usage: java ... kz.tasktracker.benchmark.DbLoadBenchmark [baseUrl] [totalRequests] [concurrency]
 */
public class DbLoadBenchmark {

    public static void main(String[] args) throws Exception {
        String baseUrl = args.length > 0 ? args[0] : "http://localhost:8080";
        int totalRequests = args.length > 1 ? Integer.parseInt(args[1]) : 4000;
        int concurrency = args.length > 2 ? Integer.parseInt(args[2]) : 32;

        HttpClient client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(2))
                .build();

        // Warmup
        runPhase(client, baseUrl, 400, 16);

        List<Double> latenciesMs = Collections.synchronizedList(new ArrayList<>(totalRequests));
        AtomicInteger failures = new AtomicInteger(0);
        long startNs = System.nanoTime();

        runPhaseWithMetrics(client, baseUrl, totalRequests, concurrency, latenciesMs, failures);

        double elapsedSec = (System.nanoTime() - startNs) / 1_000_000_000.0;
        List<Double> sorted = new ArrayList<>(latenciesMs);
        Collections.sort(sorted);

        double avg = sorted.stream().mapToDouble(Double::doubleValue).average().orElse(0.0);
        double p50 = percentile(sorted, 0.50);
        double p95 = percentile(sorted, 0.95);
        double p99 = percentile(sorted, 0.99);
        double rps = totalRequests / elapsedSec;

        System.out.printf("%n=== SIS #3 DB Benchmark (%d requests, %d concurrent) ===%n", totalRequests, concurrency);
        System.out.printf("Throughput : %.1f req/s%n", rps);
        System.out.printf("Avg        : %.2f ms%n", avg);
        System.out.printf("p50        : %.2f ms%n", p50);
        System.out.printf("p95        : %.2f ms%n", p95);
        System.out.printf("p99        : %.2f ms%n", p99);
        System.out.printf("Failures   : %d%n", failures.get());
    }

    private static void runPhase(HttpClient client, String baseUrl, int requests, int concurrency) throws Exception {
        runPhaseWithMetrics(client, baseUrl, requests, concurrency,
                Collections.synchronizedList(new ArrayList<>()), new AtomicInteger());
    }

    private static void runPhaseWithMetrics(
            HttpClient client,
            String baseUrl,
            int requests,
            int concurrency,
            List<Double> latenciesMs,
            AtomicInteger failures) throws Exception {
        CountDownLatch latch = new CountDownLatch(requests);
        try (ExecutorService executor = Executors.newFixedThreadPool(concurrency)) {
            for (int i = 0; i < requests; i++) {
                executor.submit(() -> {
                    try {
                        long userId = ThreadLocalRandom.current().nextLong(1, 20001);
                        boolean isRead = ThreadLocalRandom.current().nextDouble() < 0.80;
                        HttpRequest req;
                        if (isRead) {
                            String url = baseUrl + "/api/v1/tasks?userId=" + userId
                                    + "&status=TODO&createdFrom=2026-11-01T00:00:00Z&createdTo=2026-12-01T00:00:00Z&limit=20";
                            req = HttpRequest.newBuilder(URI.create(url))
                                    .timeout(Duration.ofSeconds(3))
                                    .GET()
                                    .build();
                        } else {
                            String json = """
                                    {"user_id":%d,"title":"Benchmark task","description":"SIS3 load","priority":2,"deadline":"2026-11-28T12:00:00Z"}
                                    """.formatted(userId);
                            req = HttpRequest.newBuilder(URI.create(baseUrl + "/api/v1/tasks"))
                                    .timeout(Duration.ofSeconds(3))
                                    .header("Content-Type", "application/json")
                                    .header("Idempotency-Key", UUID.randomUUID().toString())
                                    .POST(HttpRequest.BodyPublishers.ofString(json))
                                    .build();
                        }
                        long t0 = System.nanoTime();
                        HttpResponse<Void> resp = client.send(req, HttpResponse.BodyHandlers.discarding());
                        double elapsedMs = (System.nanoTime() - t0) / 1_000_000.0;
                        if (resp.statusCode() >= 400) {
                            failures.incrementAndGet();
                        } else {
                            latenciesMs.add(elapsedMs);
                        }
                    } catch (Exception ex) {
                        failures.incrementAndGet();
                    } finally {
                        latch.countDown();
                    }
                });
            }
            latch.await();
        }
    }

    private static double percentile(List<Double> sorted, double p) {
        if (sorted.isEmpty()) {
            return 0.0;
        }
        int idx = Math.min(sorted.size() - 1, Math.max(0, (int) Math.ceil(p * sorted.size()) - 1));
        return sorted.get(idx);
    }
}
