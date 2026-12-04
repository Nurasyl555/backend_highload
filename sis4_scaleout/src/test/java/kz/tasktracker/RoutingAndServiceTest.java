package kz.tasktracker;

import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.ratelimiter.RateLimiter;
import io.github.resilience4j.ratelimiter.RateLimiterConfig;
import kz.tasktracker.cache.TaskCacheService;
import kz.tasktracker.config.DbTarget;
import kz.tasktracker.config.ReadYourOwnWritesTracker;
import kz.tasktracker.config.ReplicaLagMonitor;
import kz.tasktracker.config.ReplicationRoutingDataSource;
import kz.tasktracker.config.RoutingContext;
import kz.tasktracker.model.CreateTaskRequest;
import kz.tasktracker.model.CreateTaskResult;
import kz.tasktracker.model.TaskDto;
import kz.tasktracker.repository.TaskRepository;
import kz.tasktracker.service.TaskService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class RoutingAndServiceTest {

    @AfterEach
    void cleanup() {
        RoutingContext.clear();
        TransactionSynchronizationManager.setCurrentTransactionReadOnly(false);
    }

    @Test
    void routingSelectsReplicaOnlyWhenReadOnlyHealthyAndNotForcedPrimary() {
        ReplicaLagMonitor lagMonitor = mock(ReplicaLagMonitor.class);
        TestableRoutingDataSource ds = new TestableRoutingDataSource(lagMonitor);

        when(lagMonitor.isReplicaEligible()).thenReturn(true);
        TransactionSynchronizationManager.setCurrentTransactionReadOnly(true);
        assertEquals(DbTarget.REPLICA, ds.exposedKey());

        RoutingContext.forcePrimary(true);
        assertEquals(DbTarget.PRIMARY, ds.exposedKey());
        RoutingContext.clear();

        when(lagMonitor.isReplicaEligible()).thenReturn(false);
        assertEquals(DbTarget.PRIMARY, ds.exposedKey());

        when(lagMonitor.isReplicaEligible()).thenReturn(true);
        TransactionSynchronizationManager.setCurrentTransactionReadOnly(false);
        assertEquals(DbTarget.PRIMARY, ds.exposedKey());
    }

    @Test
    void readYourOwnWritesTrackerExpiresAfterWindow() throws InterruptedException {
        ReadYourOwnWritesTracker tracker = new ReadYourOwnWritesTracker();
        assertFalse(tracker.shouldReadFromPrimary(4217L, 50));

        tracker.recordWrite(4217L);
        assertTrue(tracker.shouldReadFromPrimary(4217L, 500));

        Thread.sleep(70);
        assertFalse(tracker.shouldReadFromPrimary(4217L, 50));
    }

    @Test
    void serviceRetriesDeadlockSqlState40P01() {
        TaskRepository repo = mock(TaskRepository.class);
        ReadYourOwnWritesTracker tracker = new ReadYourOwnWritesTracker();
        TaskCacheService cache = mock(TaskCacheService.class);
        TaskService service = new TaskService(
                repo, tracker, cache, permissiveRateLimiter(), permissiveBulkhead(), noOpTxManager(), 3000
        );

        AtomicInteger attempts = new AtomicInteger(0);
        TaskDto expected = new TaskDto(1L, 10L, "Title", "Desc", "TODO", 1, Instant.now(), 1, Instant.now(), Instant.now());

        when(repo.insertTaskWithIdempotency(any(), any())).thenAnswer(inv -> {
            if (attempts.incrementAndGet() == 1) {
                throw new CannotAcquireLockException("deadlock", new SQLException("deadlock detected", "40P01"));
            }
            return new CreateTaskResult(expected, false);
        });

        CreateTaskRequest req = new CreateTaskRequest(10L, "Title", "Desc", 1, Instant.now());
        CreateTaskResult result = service.createTask(req, UUID.randomUUID().toString());

        assertEquals(2, attempts.get());
        assertFalse(result.duplicate());
        assertEquals(1L, result.task().id());
        assertTrue(tracker.shouldReadFromPrimary(10L, 3000));
        verify(cache).evictOnMutation(1L, 10L);
    }

    @Test
    void serviceReturnsStoredTaskOnConcurrentIdempotencyRace() {
        TaskRepository repo = mock(TaskRepository.class);
        ReadYourOwnWritesTracker tracker = new ReadYourOwnWritesTracker();
        TaskCacheService cache = mock(TaskCacheService.class);
        TaskService service = new TaskService(
                repo, tracker, cache, permissiveRateLimiter(), permissiveBulkhead(), noOpTxManager(), 3000
        );

        UUID key = UUID.randomUUID();
        TaskDto stored = new TaskDto(55L, 10L, "Title", "Desc", "TODO", 1, Instant.now(), 1, Instant.now(), Instant.now());

        when(repo.insertTaskWithIdempotency(any(), eq(key)))
                .thenThrow(new DuplicateKeyException("duplicate key value violates unique constraint"));
        when(repo.findIdempotentResult(key)).thenReturn(Optional.of(stored));

        CreateTaskRequest req = new CreateTaskRequest(10L, "Title", "Desc", 1, Instant.now());
        CreateTaskResult result = service.createTask(req, key.toString());

        assertTrue(result.duplicate());
        assertEquals(55L, result.task().id());
    }

    private static RateLimiter permissiveRateLimiter() {
        return RateLimiter.of("test-rl", RateLimiterConfig.custom()
                .limitForPeriod(10_000)
                .limitRefreshPeriod(Duration.ofSeconds(1))
                .timeoutDuration(Duration.ZERO)
                .build());
    }

    private static Bulkhead permissiveBulkhead() {
        return Bulkhead.of("test-bh", BulkheadConfig.custom()
                .maxConcurrentCalls(50)
                .maxWaitDuration(Duration.ofMillis(100))
                .build());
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

    private static class TestableRoutingDataSource extends ReplicationRoutingDataSource {
        TestableRoutingDataSource(ReplicaLagMonitor lagMonitor) {
            super(lagMonitor);
        }

        Object exposedKey() {
            return determineCurrentLookupKey();
        }
    }
}
