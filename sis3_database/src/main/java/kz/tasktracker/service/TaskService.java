package kz.tasktracker.service;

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
import org.springframework.transaction.annotation.Transactional;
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
    private final TransactionTemplate writeTxTemplate;
    private final TransactionTemplate readTxTemplate;
    private final long readYourOwnWritesWindowMs;

    public TaskService(
            TaskRepository repository,
            ReadYourOwnWritesTracker ryowTracker,
            PlatformTransactionManager txManager,
            @Value("${app.db.routing.read-your-writes-window-ms:3000}") long readYourOwnWritesWindowMs) {
        this.repository = repository;
        this.ryowTracker = ryowTracker;
        this.readYourOwnWritesWindowMs = readYourOwnWritesWindowMs;

        this.writeTxTemplate = new TransactionTemplate(txManager);
        this.writeTxTemplate.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);

        this.readTxTemplate = new TransactionTemplate(txManager);
        this.readTxTemplate.setReadOnly(true);
    }

    /**
     * Idempotent task creation with retry on serialization/deadlock (40001 / 40P01)
     * and safe handling of concurrent identical Idempotency-Key inserts.
     */
    public CreateTaskResult createTask(CreateTaskRequest req, String rawIdempotencyKey) {
        UUID idempotencyKey = parseUuidOrNull(rawIdempotencyKey);
        try {
            CreateTaskResult result = executeWithRetry(() ->
                    writeTxTemplate.execute(status -> repository.insertTaskWithIdempotency(req, idempotencyKey))
            );
            ryowTracker.recordWrite(req.userId());
            return result;
        } catch (DuplicateKeyException dupEx) {
            if (idempotencyKey != null) {
                return readTxTemplate.execute(status ->
                        repository.findIdempotentResult(idempotencyKey)
                                .map(task -> new CreateTaskResult(task, true))
                                .orElseThrow(() -> dupEx)
                );
            }
            throw dupEx;
        }
    }

    @Transactional(readOnly = true)
    public TaskDto getTask(long id, Long userIdHint, Instant createdAtFrom, Instant createdAtTo) {
        boolean forcePrimary = userIdHint != null
                && ryowTracker.shouldReadFromPrimary(userIdHint, readYourOwnWritesWindowMs);
        RoutingContext.forcePrimary(forcePrimary);
        try {
            return repository.findById(id, createdAtFrom, createdAtTo)
                    .orElseThrow(() -> new TaskNotFoundException(id));
        } finally {
            RoutingContext.clear();
        }
    }

    @Transactional(readOnly = true)
    public List<TaskDto> listTasks(
            long userId,
            String statusName,
            Instant createdAtFrom,
            Instant createdAtTo,
            Instant cursorDeadline,
            Long cursorId,
            int limit) {
        boolean forcePrimary = ryowTracker.shouldReadFromPrimary(userId, readYourOwnWritesWindowMs);
        RoutingContext.forcePrimary(forcePrimary);
        try {
            Short statusCode = statusName != null && !statusName.isBlank()
                    ? TaskStatus.fromName(statusName).getCode()
                    : null;
            return repository.listTasks(userId, statusCode, createdAtFrom, createdAtTo, cursorDeadline, cursorId, limit);
        } finally {
            RoutingContext.clear();
        }
    }

    public TaskDto updateTask(long id, long userId, UpdateTaskRequest req) {
        TaskDto updated = executeWithRetry(() ->
                writeTxTemplate.execute(status -> repository.updateTask(id, userId, req))
        );
        ryowTracker.recordWrite(userId);
        return updated;
    }

    public TaskDto updateStatus(long id, long userId, UpdateStatusRequest req) {
        TaskDto updated = executeWithRetry(() ->
                writeTxTemplate.execute(status -> repository.updateStatus(id, userId, req))
        );
        ryowTracker.recordWrite(userId);
        return updated;
    }

    public void archiveTask(long id, long userId) {
        executeWithRetry(() -> {
            writeTxTemplate.executeWithoutResult(status -> repository.archiveTask(id, userId));
            return null;
        });
        ryowTracker.recordWrite(userId);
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
                // 40001 = serialization_failure, 40P01 = deadlock_detected (Lecture 6)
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
