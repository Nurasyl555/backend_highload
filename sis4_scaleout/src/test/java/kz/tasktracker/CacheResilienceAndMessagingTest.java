package kz.tasktracker;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.ratelimiter.RateLimiter;
import io.github.resilience4j.ratelimiter.RateLimiterConfig;
import io.github.resilience4j.ratelimiter.RequestNotPermitted;
import kz.tasktracker.cache.TaskCacheService;
import kz.tasktracker.config.ReadYourOwnWritesTracker;
import kz.tasktracker.messaging.TaskEventConsumer;
import kz.tasktracker.messaging.TaskEventPayload;
import kz.tasktracker.model.TaskDto;
import kz.tasktracker.repository.TaskRepository;
import kz.tasktracker.service.TaskNotFoundException;
import kz.tasktracker.service.TaskService;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.SetOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class CacheResilienceAndMessagingTest {

    private static ObjectMapper objectMapper() {
        return new ObjectMapper().registerModule(new JavaTimeModule());
    }

    @Test
    @SuppressWarnings("unchecked")
    void cachePenetrationStoresNullMarkerAndAvoidsRepeatedDbHits() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        ValueOperations<String, String> valueOps = mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(valueOps);
        when(valueOps.get("task:404")).thenReturn(null);
        when(valueOps.setIfAbsent(anyString(), anyString(), any())).thenReturn(true);

        CircuitBreaker cb = CircuitBreaker.ofDefaults("redis-test");
        TaskCacheService cache = new TaskCacheService(
                redis, cb, objectMapper(), true, 1000, 3000, 600000, 300000, 45000
        );

        AtomicInteger dbCalls = new AtomicInteger(0);
        assertThrows(TaskNotFoundException.class, () -> cache.getOrLoadTask(404L, () -> {
            dbCalls.incrementAndGet();
            throw new TaskNotFoundException(404L);
        }));
        assertThrows(TaskNotFoundException.class, () -> cache.getOrLoadTask(404L, () -> {
            dbCalls.incrementAndGet();
            throw new TaskNotFoundException(404L);
        }));

        assertEquals(1, dbCalls.get());
        verify(valueOps).set(eq("task:404"), eq("__NULL__"), any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void redisOutageTripsCircuitBreakerAndFallsBackToPostgres() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        ValueOperations<String, String> valueOps = mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(valueOps);
        when(valueOps.get(anyString())).thenThrow(new RedisConnectionFailureException("Redis down"));
        when(valueOps.setIfAbsent(anyString(), anyString(), any()))
                .thenThrow(new RedisConnectionFailureException("Redis down"));

        CircuitBreaker cb = CircuitBreaker.of("redis-cb", CircuitBreakerConfig.custom()
                .slidingWindowSize(4)
                .minimumNumberOfCalls(4)
                .failureRateThreshold(50.0f)
                .waitDurationInOpenState(Duration.ofSeconds(10))
                .build());

        TaskCacheService cache = new TaskCacheService(
                redis, cb, objectMapper(), true, 1000, 3000, 600000, 300000, 45000
        );

        TaskDto expected = new TaskDto(10L, 1L, "Test", "Desc", "TODO", 1, Instant.now(), 1, Instant.now(), Instant.now());

        // Several misses hit Redis errors -> CircuitBreaker opens, yet DB fallback returns tasks cleanly
        for (long id = 1; id <= 5; id++) {
            final long taskId = id;
            TaskDto loaded = cache.getOrLoadTask(taskId, () -> expected);
            assertEquals(10L, loaded.id());
        }
        assertEquals(CircuitBreaker.State.OPEN, cb.getState());
        assertTrue((long) cache.getStats().get("redisFallbacks") >= 4L);
    }

    @Test
    @SuppressWarnings("unchecked")
    void remotePubSubInvalidationEvictsL1Cache() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        ValueOperations<String, String> valueOps = mock(ValueOperations.class);
        SetOperations<String, String> setOps = mock(SetOperations.class);
        when(redis.opsForValue()).thenReturn(valueOps);
        when(redis.opsForSet()).thenReturn(setOps);
        when(valueOps.get("task:77")).thenReturn(null);
        when(valueOps.setIfAbsent(anyString(), anyString(), any())).thenReturn(true);

        TaskCacheService cache = new TaskCacheService(
                redis, CircuitBreaker.ofDefaults("cb"), objectMapper(), true, 1000, 5000, 600000, 300000, 45000
        );

        AtomicInteger dbCalls = new AtomicInteger(0);
        TaskDto t = new TaskDto(77L, 5L, "Cached", "Desc", "TODO", 1, Instant.now(), 1, Instant.now(), Instant.now());
        cache.getOrLoadTask(77L, () -> {
            dbCalls.incrementAndGet();
            return t;
        });
        // Served from L1 without hitting DB
        cache.getOrLoadTask(77L, () -> {
            dbCalls.incrementAndGet();
            return t;
        });
        assertEquals(1, dbCalls.get());

        // Remote pod sends invalidation over Redis Pub/Sub
        cache.onRemoteInvalidation("T:task:77");

        cache.getOrLoadTask(77L, () -> {
            dbCalls.incrementAndGet();
            return t;
        });
        assertEquals(2, dbCalls.get());
    }

    @Test
    void rateLimiterRejectsExcessRequestsAndBulkheadShedsDbOverload() throws Exception {
        TaskRepository repo = mock(TaskRepository.class);
        TaskCacheService cache = mock(TaskCacheService.class);
        ReadYourOwnWritesTracker ryow = new ReadYourOwnWritesTracker();

        RateLimiter strictLimiter = RateLimiter.of("strict-rl", RateLimiterConfig.custom()
                .limitForPeriod(1)
                .limitRefreshPeriod(Duration.ofSeconds(10))
                .timeoutDuration(Duration.ZERO)
                .build());
        Bulkhead tinyBulkhead = Bulkhead.of("tiny-bh", BulkheadConfig.custom()
                .maxConcurrentCalls(1)
                .maxWaitDuration(Duration.ofMillis(10))
                .build());

        TaskService rateLimitedService = new TaskService(
                repo, ryow, cache, strictLimiter, tinyBulkhead, noOpTxManager(), 3000
        );
        TaskDto t = new TaskDto(1L, 1L, "A", "B", "TODO", 1, Instant.now(), 1, Instant.now(), Instant.now());
        when(cache.getOrLoadTask(eq(1L), any())).thenReturn(t);

        assertEquals(1L, rateLimitedService.getTask(1L, 1L, null, null).id());
        assertThrows(RequestNotPermitted.class, () -> rateLimitedService.getTask(1L, 1L, null, null));

        // Now test Bulkhead load shedding on DB calls
        RateLimiter openLimiter = RateLimiter.of("open-rl", RateLimiterConfig.custom()
                .limitForPeriod(100)
                .limitRefreshPeriod(Duration.ofSeconds(1))
                .timeoutDuration(Duration.ZERO)
                .build());
        TaskCacheService disabledCache = new TaskCacheService(
                mock(StringRedisTemplate.class), CircuitBreaker.ofDefaults("cb"), objectMapper(),
                false, 100, 1000, 1000, 1000, 1000
        );
        TaskService bulkheadService = new TaskService(
                repo, ryow, disabledCache, openLimiter, tinyBulkhead, noOpTxManager(), 3000
        );

        CountDownLatch enteredDb = new CountDownLatch(1);
        CountDownLatch releaseDb = new CountDownLatch(1);
        when(repo.findById(eq(99L), isNull(), isNull())).thenAnswer(inv -> {
            enteredDb.countDown();
            releaseDb.await(2, TimeUnit.SECONDS);
            return Optional.of(t);
        });

        Thread holder = Thread.ofVirtual().start(() -> bulkheadService.getTask(99L, 1L, null, null));
        assertTrue(enteredDb.await(2, TimeUnit.SECONDS));

        assertThrows(BulkheadFullException.class, () -> bulkheadService.getTask(99L, 1L, null, null));
        releaseDb.countDown();
        holder.join(2000);
    }

    @Test
    void kafkaConsumerDeduplicatesByEventIdAndRejectsPoisonMessages() throws Exception {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        ObjectMapper mapper = objectMapper();
        TaskEventConsumer consumer = new TaskEventConsumer(jdbc, mapper, noOpTxManager());
        Acknowledgment ack = mock(Acknowledgment.class);

        UUID eventId = UUID.randomUUID();
        TaskEventPayload payload = new TaskEventPayload(
                eventId, "TASK_CREATED", 10L, 5L, "TODO", "Task", Instant.now(), false
        );
        String json = mapper.writeValueAsString(payload);

        // First delivery: processed_events returns 1 -> writes task_audit_log and acks
        when(jdbc.update(contains("INSERT INTO processed_events"), eq(eventId), eq("TASK_CREATED")))
                .thenReturn(1)
                .thenReturn(0); // Second delivery: ON CONFLICT DO NOTHING -> 0 rows

        consumer.onTaskEvent(json, ack);
        consumer.onTaskEvent(json, ack);

        verify(jdbc, times(1)).update(contains("INSERT INTO task_audit_log"), any(), any(), any(), any(), any());
        verify(ack, times(2)).acknowledge();
        assertEquals(1L, consumer.getProcessedCount());
        assertEquals(1L, consumer.getDeduplicatedCount());

        // Poison event throws without acknowledging so ErrorHandler sends to DLT
        TaskEventPayload poison = new TaskEventPayload(
                UUID.randomUUID(), "POISON_TEST", 10L, 5L, "TODO", "Poison", Instant.now(), true
        );
        String poisonJson = mapper.writeValueAsString(poison);
        assertThrows(IllegalStateException.class, () -> consumer.onTaskEvent(poisonJson, ack));
        verify(ack, times(2)).acknowledge();
    }

    private static PlatformTransactionManager noOpTxManager() {
        return new PlatformTransactionManager() {
            @Override
            public TransactionStatus getTransaction(TransactionDefinition definition) {
                return new SimpleTransactionStatus();
            }

            @Override
            public void commit(TransactionStatus status) {}

            @Override
            public void rollback(TransactionStatus status) {}
        };
    }
}
