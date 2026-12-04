package kz.tasktracker.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Idempotent Kafka Consumer (Lecture 9):
 * 1. Deduplicates by event_id inside the same PostgreSQL transaction (INSERT ... ON CONFLICT DO NOTHING).
 * 2. Writes downstream business side effect (task_audit_log) only when fresh == 1.
 * 3. Acknowledges Kafka offset AFTER the DB transaction commits.
 * 4. Throws on poison messages so DefaultErrorHandler retries N times and routes to task-events-dlt.
 */
@Service
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class TaskEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(TaskEventConsumer.class);

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;
    private final TransactionTemplate txTemplate;

    private final AtomicLong processedCount = new AtomicLong();
    private final AtomicLong deduplicatedCount = new AtomicLong();
    private final AtomicLong dltCount = new AtomicLong();

    public TaskEventConsumer(
            JdbcTemplate jdbcTemplate,
            ObjectMapper objectMapper,
            PlatformTransactionManager txManager) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
        this.txTemplate = new TransactionTemplate(txManager);
    }

    @KafkaListener(
            topics = "${app.kafka.topic:task-events}",
            groupId = "${spring.kafka.consumer.group-id:task-audit-group}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onTaskEvent(String rawPayload, Acknowledgment ack) {
        TaskEventPayload event;
        try {
            event = objectMapper.readValue(rawPayload, TaskEventPayload.class);
        } catch (Exception parseEx) {
            throw new IllegalArgumentException("Unparseable poison message: " + parseEx.getMessage(), parseEx);
        }

        if (event.poison()) {
            throw new IllegalStateException("Simulated poison event " + event.eventId() + " routed to DLT");
        }

        Boolean applied = txTemplate.execute(status -> {
            int fresh = jdbcTemplate.update(
                    """
                    INSERT INTO processed_events (event_id, event_type)
                    VALUES (?, ?)
                    ON CONFLICT (event_id) DO NOTHING
                    """,
                    event.eventId(),
                    event.eventType()
            );
            if (fresh == 1) {
                jdbcTemplate.update(
                        """
                        INSERT INTO task_audit_log (event_id, task_id, user_id, event_type, payload)
                        VALUES (?, ?, ?, ?, ?::jsonb)
                        """,
                        event.eventId(),
                        event.taskId(),
                        event.userId(),
                        event.eventType(),
                        rawPayload
                );
                return Boolean.TRUE;
            }
            return Boolean.FALSE;
        });

        // Commit Kafka offset only AFTER PostgreSQL commit
        ack.acknowledge();

        if (Boolean.TRUE.equals(applied)) {
            processedCount.incrementAndGet();
        } else {
            deduplicatedCount.incrementAndGet();
        }
    }

    @KafkaListener(
            topics = "${app.kafka.dlt-topic:task-events-dlt}",
            groupId = "${spring.kafka.consumer.group-id:task-audit-group}-dlt"
    )
    public void onDeadLetterEvent(String rawPayload, Acknowledgment ack) {
        dltCount.incrementAndGet();
        log.warn("Received event in Dead Letter Topic (DLT): {}", rawPayload);
        ack.acknowledge();
    }

    public long getProcessedCount() {
        return processedCount.get();
    }

    public long getDeduplicatedCount() {
        return deduplicatedCount.get();
    }

    public long getDltCount() {
        return dltCount.get();
    }
}
