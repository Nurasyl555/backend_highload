package kz.tasktracker.repository;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import kz.tasktracker.messaging.TaskEventPayload;
import kz.tasktracker.model.CreateTaskRequest;
import kz.tasktracker.model.CreateTaskResult;
import kz.tasktracker.model.TaskDto;
import kz.tasktracker.model.TaskStatus;
import kz.tasktracker.model.UpdateStatusRequest;
import kz.tasktracker.model.UpdateTaskRequest;
import kz.tasktracker.service.OptimisticLockConflictException;
import kz.tasktracker.service.TaskNotFoundException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Repository
public class TaskRepository {

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    private static final RowMapper<TaskDto> FULL_TASK_MAPPER = (rs, rowNum) -> new TaskDto(
            rs.getLong("id"),
            rs.getLong("user_id"),
            rs.getString("title"),
            rs.getString("description"),
            TaskStatus.fromCode(rs.getShort("status")).name(),
            rs.getInt("priority"),
            rs.getTimestamp("deadline").toInstant(),
            rs.getInt("version"),
            rs.getTimestamp("created_at").toInstant(),
            rs.getTimestamp("updated_at").toInstant()
    );

    private static final RowMapper<TaskDto> SUMMARY_TASK_MAPPER = (rs, rowNum) -> new TaskDto(
            rs.getLong("id"),
            rs.getLong("user_id"),
            rs.getString("title"),
            null,
            TaskStatus.fromCode(rs.getShort("status")).name(),
            rs.getInt("priority"),
            rs.getTimestamp("deadline").toInstant(),
            rs.getInt("version"),
            rs.getTimestamp("created_at").toInstant(),
            rs.getTimestamp("updated_at").toInstant()
    );

    public TaskRepository(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper.copy().setSerializationInclusion(JsonInclude.Include.NON_NULL);
    }

    public Optional<TaskDto> findIdempotentResult(UUID idempotencyKey) {
        List<String> bodies = jdbcTemplate.query(
                "SELECT response_body::text FROM idempotency_keys WHERE key = ?",
                (rs, rowNum) -> rs.getString(1),
                idempotencyKey
        );
        if (bodies.isEmpty()) {
            return Optional.empty();
        }
        try {
            return Optional.of(objectMapper.readValue(bodies.getFirst(), TaskDto.class));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to deserialize stored idempotent response", e);
        }
    }

    public CreateTaskResult insertTaskWithIdempotency(CreateTaskRequest req, UUID idempotencyKey) {
        if (idempotencyKey != null) {
            Optional<TaskDto> existing = findIdempotentResult(idempotencyKey);
            if (existing.isPresent()) {
                return new CreateTaskResult(existing.get(), true);
            }
        }

        TaskDto created = jdbcTemplate.queryForObject(
                """
                INSERT INTO tasks (user_id, title, description, status, priority, deadline)
                VALUES (?, ?, ?, ?, ?, ?)
                RETURNING id, user_id, title, description, status, priority, deadline, version, created_at, updated_at
                """,
                FULL_TASK_MAPPER,
                req.userId(),
                req.title(),
                req.description(),
                TaskStatus.TODO.getCode(),
                (short) req.priority(),
                Timestamp.from(req.deadline())
        );

        if (created == null) {
            throw new IllegalStateException("Failed to insert task");
        }

        if (idempotencyKey != null) {
            jdbcTemplate.update(
                    """
                    INSERT INTO idempotency_keys (key, user_id, response_code, response_body)
                    VALUES (?, ?, 201, ?::jsonb)
                    """,
                    idempotencyKey,
                    req.userId(),
                    toJson(created)
            );
        }

        insertOutboxEvent("TASK_CREATED", created.id(), created.userId(), created.status(), created.title(), false);
        return new CreateTaskResult(created, false);
    }

    public Optional<TaskDto> findById(long id, Instant createdAtFrom, Instant createdAtTo) {
        StringBuilder sql = new StringBuilder(
                """
                SELECT id, user_id, title, description, status, priority, deadline, version, created_at, updated_at
                FROM tasks
                WHERE id = ?
                """
        );
        List<Object> params = new ArrayList<>();
        params.add(id);

        if (createdAtFrom != null) {
            sql.append(" AND created_at >= ?");
            params.add(Timestamp.from(createdAtFrom));
        }
        if (createdAtTo != null) {
            sql.append(" AND created_at < ?");
            params.add(Timestamp.from(createdAtTo));
        }
        sql.append(" LIMIT 1");

        List<TaskDto> rows = jdbcTemplate.query(sql.toString(), FULL_TASK_MAPPER, params.toArray());
        return rows.stream().findFirst();
    }

    public List<TaskDto> listTasks(
            long userId,
            Short statusCode,
            Instant createdAtFrom,
            Instant createdAtTo,
            Instant cursorDeadline,
            Long cursorId,
            int limit) {
        StringBuilder sql = new StringBuilder(
                """
                SELECT id, user_id, title, status, priority, deadline, version, created_at, updated_at
                FROM tasks
                WHERE user_id = ?
                """
        );
        List<Object> params = new ArrayList<>();
        params.add(userId);

        if (statusCode != null) {
            sql.append(" AND status = ?");
            params.add(statusCode);
        }
        if (createdAtFrom != null) {
            sql.append(" AND created_at >= ?");
            params.add(Timestamp.from(createdAtFrom));
        }
        if (createdAtTo != null) {
            sql.append(" AND created_at < ?");
            params.add(Timestamp.from(createdAtTo));
        }
        if (cursorDeadline != null && cursorId != null) {
            sql.append(" AND (deadline, id) > (?, ?)");
            params.add(Timestamp.from(cursorDeadline));
            params.add(cursorId);
        }

        sql.append(" ORDER BY deadline ASC, id ASC LIMIT ?");
        params.add(Math.min(Math.max(limit, 1), 100));

        return jdbcTemplate.query(sql.toString(), SUMMARY_TASK_MAPPER, params.toArray());
    }

    public TaskDto updateTask(long id, long userId, UpdateTaskRequest req) {
        List<TaskDto> updated = jdbcTemplate.query(
                """
                UPDATE tasks
                SET title = ?, description = ?, priority = ?, deadline = ?,
                    version = version + 1, updated_at = now()
                WHERE id = ? AND user_id = ? AND version = ?
                RETURNING id, user_id, title, description, status, priority, deadline, version, created_at, updated_at
                """,
                FULL_TASK_MAPPER,
                req.title(),
                req.description(),
                (short) req.priority(),
                Timestamp.from(req.deadline()),
                id,
                userId,
                req.version()
        );

        if (!updated.isEmpty()) {
            TaskDto task = updated.getFirst();
            insertOutboxEvent("TASK_UPDATED", task.id(), task.userId(), task.status(), task.title(), false);
            return task;
        }
        throw resolveUpdateFailure(id, req.version());
    }

    public TaskDto updateStatus(long id, long userId, UpdateStatusRequest req) {
        TaskStatus targetStatus = TaskStatus.fromName(req.status());
        List<TaskDto> updated = jdbcTemplate.query(
                """
                UPDATE tasks
                SET status = ?, version = version + 1, updated_at = now()
                WHERE id = ? AND user_id = ? AND version = ?
                RETURNING id, user_id, title, description, status, priority, deadline, version, created_at, updated_at
                """,
                FULL_TASK_MAPPER,
                targetStatus.getCode(),
                id,
                userId,
                req.version()
        );

        if (!updated.isEmpty()) {
            TaskDto task = updated.getFirst();
            insertOutboxEvent("TASK_STATUS_CHANGED", task.id(), task.userId(), task.status(), task.title(), false);
            return task;
        }
        throw resolveUpdateFailure(id, req.version());
    }

    public void archiveTask(long id, long userId) {
        List<TaskDto> archived = jdbcTemplate.query(
                """
                UPDATE tasks
                SET status = ?, version = version + 1, updated_at = now()
                WHERE id = ? AND user_id = ?
                RETURNING id, user_id, title, description, status, priority, deadline, version, created_at, updated_at
                """,
                FULL_TASK_MAPPER,
                TaskStatus.ARCHIVED.getCode(),
                id,
                userId
        );
        if (archived.isEmpty()) {
            throw new TaskNotFoundException(id);
        }
        TaskDto task = archived.getFirst();
        insertOutboxEvent("TASK_ARCHIVED", task.id(), task.userId(), task.status(), task.title(), false);
    }

    public UUID insertOutboxEvent(
            String eventType,
            long taskId,
            long userId,
            String status,
            String title,
            boolean poison) {
        UUID eventId = UUID.randomUUID();
        TaskEventPayload payload = new TaskEventPayload(
                eventId,
                eventType,
                taskId,
                userId,
                status,
                title,
                Instant.now(),
                poison
        );
        jdbcTemplate.update(
                """
                INSERT INTO outbox_events (id, aggregate_id, event_type, payload)
                VALUES (?, ?, ?, ?::jsonb)
                """,
                eventId,
                String.valueOf(userId),
                eventType,
                toJson(payload)
        );
        return eventId;
    }

    public Map<String, Object> queryMessagingStats() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("outboxPending", jdbcTemplate.queryForObject(
                "SELECT count(*) FROM outbox_events WHERE sent_at IS NULL", Long.class));
        out.put("outboxSent", jdbcTemplate.queryForObject(
                "SELECT count(*) FROM outbox_events WHERE sent_at IS NOT NULL", Long.class));
        out.put("processedEventsCount", jdbcTemplate.queryForObject(
                "SELECT count(*) FROM processed_events", Long.class));
        out.put("auditLogCount", jdbcTemplate.queryForObject(
                "SELECT count(*) FROM task_audit_log", Long.class));
        return out;
    }

    public List<Map<String, Object>> queryReplicationStatus() {
        return jdbcTemplate.queryForList(
                """
                SELECT application_name, state, sync_state,
                       write_lag::text, flush_lag::text, replay_lag::text
                FROM pg_stat_replication
                """
        );
    }

    public List<Map<String, Object>> queryActiveBackends() {
        return jdbcTemplate.queryForList(
                """
                SELECT state, count(*) AS cnt
                FROM pg_stat_activity
                WHERE datname = current_database()
                GROUP BY state
                """
        );
    }

    private String toJson(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize JSON payload", e);
        }
    }

    private RuntimeException resolveUpdateFailure(long id, int expectedVersion) {
        Integer exists = jdbcTemplate.queryForObject(
                "SELECT count(*) FROM tasks WHERE id = ?",
                Integer.class,
                id
        );
        if (exists == null || exists == 0) {
            return new TaskNotFoundException(id);
        }
        return new OptimisticLockConflictException(id, expectedVersion);
    }
}
