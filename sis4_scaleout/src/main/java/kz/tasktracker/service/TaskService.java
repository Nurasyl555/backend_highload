package kz.tasktracker.service;

import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.ratelimiter.RateLimiter;
import io.github.resilience4j.ratelimiter.RequestNotPermitted;
import kz.tasktracker.cache.TaskCacheService;
import kz.tasktracker.config.ReadYourOwnWritesTracker;
import kz.tasktracker.config.RoutingContext;
import kz.tasktracker.model.CreateTaskRequest;
import kz.tasktracker.model.CreateTaskResult;
import kz.tasktracker.model.TaskDto;
import kz.tasktracker.model.TaskStatus;
import kz.tasktracker.model.UpdateStatusRequest;
import kz.tasktracker.model.UpdateTaskRequest;
import kz.tasktracker.repository.TaskRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;

@Service
public class TaskService {

    private final TaskRepository repository;
    private final ReadYourOwnWritesTracker ryowTracker;
    private final TaskCacheService cacheService;
    private final RateLimiter apiRateLimiter;
    private final Bulkhead dbAccessBulkhead;
    private final TransactionTemplate writeTxTemplate;
    private final TransactionTemplate readTxTemplate;
    private final long readYourOwnWritesWindowMs;

    public TaskService(
            TaskRepository repository,
            ReadYourOwnWritesTracker ryowTracker,
            TaskCacheService cacheService,
            RateLimiter apiRateLimiter,
            Bulkhead dbAccessBulkhead,
            PlatformTransactionManager txManager,
            @Value("${app.db.routing.read-your-writes-window-ms:3000}") long readYourOwnWritesWindowMs) {
        this.repository = repository;
        this.ryowTracker = ryowTracker;
        this.cacheService = cacheService;
        this.apiRateLimiter = apiRateLimiter;
        this.dbAccessBulkhead = dbAccessBulkhead;
        this.readYourOwnWritesWindowMs = readYourOwnWritesWindowMs;

        this.writeTxTemplate = new TransactionTemplate(txManager);
        this.writeTxTemplate.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);

        this.readTxTemplate = new TransactionTemplate(txManager);
        this.readTxTemplate.setReadOnly(true);
    }

    public CreateTaskResult createTask(CreateTaskRequest req, String rawIdempotencyKey) {
        enforceRateLimit();
        UUID idempotencyKey = parseUuidOrNull(rawIdempotencyKey);
        try {
            CreateTaskResult result = executeDbBulkhead(() -> executeWithRetry(() ->
                    writeTxTemplate.execute(status -> repository.insertTaskWithIdempotency(req, idempotencyKey))
            ));
            ryowTracker.recordWrite(req.userId());
            if (result != null && result.task() != null && !result.duplicate()) {
                cacheService.evictOnMutation(result.task().id(), req.userId());
            }
            return result;
        } catch (DuplicateKeyException dupEx) {
            if (idempotencyKey != null) {
                return executeDbBulkhead(() -> readTxTemplate.execute(status ->
                        repository.findIdempotentResult(idempotencyKey)
                                .map(task -> new CreateTaskResult(task, true))
                                .orElseThrow(() -> dupEx)
                ));
            }
            throw dupEx;
        }
    }

    public TaskDto getTask(long id, Long userIdHint, Instant createdAtFrom, Instant createdAtTo) {
        enforceRateLimit();
        return cacheService.getOrLoadTask(id, () -> executeDbBulkhead(() -> {
            boolean forcePrimary = userIdHint != null
                    && ryowTracker.shouldReadFromPrimary(userIdHint, readYourOwnWritesWindowMs);
            RoutingContext.forcePrimary(forcePrimary);
            try {
                return readTxTemplate.execute(status ->
                        repository.findById(id, createdAtFrom, createdAtTo)
                                .orElseThrow(() -> new TaskNotFoundException(id))
                );
            } finally {
                RoutingContext.clear();
            }
        }));
    }

    public List<TaskDto> listTasks(
            long userId,
            String statusName,
            Instant createdAtFrom,
            Instant createdAtTo,
            Instant cursorDeadline,
            Long cursorId,
            int limit) {
        enforceRateLimit();
        Short statusCode = statusName != null && !statusName.isBlank()
                ? TaskStatus.fromName(statusName).getCode()
                : null;

        Supplier<List<TaskDto>> dbLoader = () -> executeDbBulkhead(() -> {
            boolean forcePrimary = ryowTracker.shouldReadFromPrimary(userId, readYourOwnWritesWindowMs);
            RoutingContext.forcePrimary(forcePrimary);
            try {
                return readTxTemplate.execute(status ->
                        repository.listTasks(userId, statusCode, createdAtFrom, createdAtTo, cursorDeadline, cursorId, limit)
                );
            } finally {
                RoutingContext.clear();
            }
        });

        // Cache first page queries (cursorDeadline == null && cursorId == null); deeper pages hit indexed DB directly
        if (cursorDeadline == null && cursorId == null) {
            return cacheService.getOrLoadFirstPageList(userId, statusCode, createdAtFrom, createdAtTo, limit, dbLoader);
        }
        return dbLoader.get();
    }

    public TaskDto updateTask(long id, long userId, UpdateTaskRequest req) {
        enforceRateLimit();
        TaskDto updated = executeDbBulkhead(() -> executeWithRetry(() ->
                writeTxTemplate.execute(status -> repository.updateTask(id, userId, req))
        ));
        ryowTracker.recordWrite(userId);
        cacheService.evictOnMutation(id, userId);
        return updated;
    }

    public TaskDto updateStatus(long id, long userId, UpdateStatusRequest req) {
        enforceRateLimit();
        TaskDto updated = executeDbBulkhead(() -> executeWithRetry(() ->
                writeTxTemplate.execute(status -> repository.updateStatus(id, userId, req))
        ));
        ryowTracker.recordWrite(userId);
        cacheService.evictOnMutation(id, userId);
        return updated;
    }

    public void archiveTask(long id, long userId) {
        enforceRateLimit();
        executeDbBulkhead(() -> executeWithRetry(() -> {
            writeTxTemplate.executeWithoutResult(status -> repository.archiveTask(id, userId));
            return null;
        }));
        ryowTracker.recordWrite(userId);
        cacheService.evictOnMutation(id, userId);
    }

    private void enforceRateLimit() {
        if (!apiRateLimiter.acquirePermission()) {
            throw RequestNotPermitted.createRequestNotPermitted(apiRateLimiter);
        }
    }

    private <T> T executeDbBulkhead(Supplier<T> dbCall) {
        return Bulkhead.decorateSupplier(dbAccessBulkhead, dbCall).get();
    }

    private <T> T executeWithRetry(Supplier<T> action) {
        int maxAttempts = 3;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                return action.get();
            } catch (DataAccessException ex) {
                if (!isRetryableSqlState(ex) || attempt == maxAttempts) {
                    throw ex;
                }
                try {
                    Thread.sleep(10L * attempt);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw ex;
                }
            }
        }
        throw new IllegalStateException("Unreachable");
    }

    private static boolean isRetryableSqlState(Throwable ex) {
        Throwable curr = ex;
        while (curr != null) {
            if (curr instanceof SQLException sqlEx) {
                String state = sqlEx.getSQLState();
                if ("40001".equals(state) || "40P01".equals(state)) {
                    return true;
                }
            }
            curr = curr.getCause();
        }
        return false;
    }

    private static UUID parseUuidOrNull(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        return UUID.fromString(raw.trim());
    }
}
