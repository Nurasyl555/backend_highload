package kz.tasktracker.controller;

import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.ratelimiter.RateLimiter;
import kz.tasktracker.cache.TaskCacheService;
import kz.tasktracker.messaging.OutboxRelayService;
import kz.tasktracker.messaging.TaskEventConsumer;
import kz.tasktracker.repository.TaskRepository;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/diagnostics")
public class SystemDiagnosticsController {

    private final TaskCacheService cacheService;
    private final TaskRepository taskRepository;
    private final CircuitBreaker redisCircuitBreaker;
    private final Bulkhead dbAccessBulkhead;
    private final RateLimiter apiRateLimiter;
    private final ObjectProvider<OutboxRelayService> outboxRelayProvider;
    private final ObjectProvider<TaskEventConsumer> consumerProvider;

    public SystemDiagnosticsController(
            TaskCacheService cacheService,
            TaskRepository taskRepository,
            CircuitBreaker redisCircuitBreaker,
            Bulkhead dbAccessBulkhead,
            RateLimiter apiRateLimiter,
            ObjectProvider<OutboxRelayService> outboxRelayProvider,
            ObjectProvider<TaskEventConsumer> consumerProvider) {
        this.cacheService = cacheService;
        this.taskRepository = taskRepository;
        this.redisCircuitBreaker = redisCircuitBreaker;
        this.dbAccessBulkhead = dbAccessBulkhead;
        this.apiRateLimiter = apiRateLimiter;
        this.outboxRelayProvider = outboxRelayProvider;
        this.consumerProvider = consumerProvider;
    }

    @GetMapping("/status")
    public Map<String, Object> getStatus() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("pod", System.getenv().getOrDefault("HOSTNAME", "local"));
        out.put("cache", cacheService.getStats());

        Map<String, Object> resilience = new LinkedHashMap<>();
        resilience.put("redisCircuitBreakerState", redisCircuitBreaker.getState().name());
        resilience.put("redisFailureRate", redisCircuitBreaker.getMetrics().getFailureRate());
        resilience.put("dbBulkheadAvailableConcurrentCalls", dbAccessBulkhead.getMetrics().getAvailableConcurrentCalls());
        resilience.put("dbBulkheadMaxAllowedConcurrentCalls", dbAccessBulkhead.getMetrics().getMaxAllowedConcurrentCalls());
        resilience.put("rateLimiterAvailablePermissions", apiRateLimiter.getMetrics().getAvailablePermissions());
        out.put("resilience", resilience);

        Map<String, Object> messaging = new LinkedHashMap<>(taskRepository.queryMessagingStats());
        OutboxRelayService relay = outboxRelayProvider.getIfAvailable();
        if (relay != null) {
            messaging.put("relayPublishedCount", relay.getPublishedCount());
            messaging.put("relayFailedBatches", relay.getFailedBatches());
        }
        TaskEventConsumer consumer = consumerProvider.getIfAvailable();
        if (consumer != null) {
            messaging.put("consumerProcessedCount", consumer.getProcessedCount());
            messaging.put("consumerDeduplicatedCount", consumer.getDeduplicatedCount());
            messaging.put("consumerDltCount", consumer.getDltCount());
        }
        out.put("messaging", messaging);
        return out;
    }

    @PostMapping("/poison-event")
    public ResponseEntity<Map<String, Object>> enqueuePoisonEvent(
            @RequestParam(defaultValue = "1") long userId,
            @RequestParam(defaultValue = "999999") long taskId) {
        UUID eventId = taskRepository.insertOutboxEvent(
                "POISON_TEST",
                taskId,
                userId,
                "TODO",
                "Poison event for DLT verification",
                true
        );
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of(
                "eventId", eventId.toString(),
                "status", "ENQUEUED_TO_OUTBOX"
        ));
    }
}
