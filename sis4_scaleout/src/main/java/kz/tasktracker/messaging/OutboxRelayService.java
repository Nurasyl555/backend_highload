package kz.tasktracker.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Transactional Outbox Polling Relay (Lecture 9):
 * Uses SELECT ... FOR UPDATE SKIP LOCKED so multiple K8s pods can safely poll without duplicate claims.
 * Updates sent_at only after Kafka acks=all confirmation; on crash before commit, consumer deduplicates by eventId.
 */
@Service
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class OutboxRelayService {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelayService.class);

    private final JdbcTemplate jdbcTemplate;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final TransactionTemplate txTemplate;
    private final String topic;
    private final int batchSize;

    private final AtomicLong publishedCount = new AtomicLong();
    private final AtomicLong failedBatches = new AtomicLong();

    public OutboxRelayService(
            JdbcTemplate jdbcTemplate,
            KafkaTemplate<String, String> kafkaTemplate,
            PlatformTransactionManager txManager,
            @Value("${app.kafka.topic:task-events}") String topic,
            @Value("${app.kafka.outbox-batch-size:100}") int batchSize) {
        this.jdbcTemplate = jdbcTemplate;
        this.kafkaTemplate = kafkaTemplate;
        this.txTemplate = new TransactionTemplate(txManager);
        this.topic = topic;
        this.batchSize = batchSize;
    }

    @Scheduled(fixedDelayString = "${app.kafka.outbox-poll-ms:150}")
    public void pollAndPublish() {
        try {
            txTemplate.executeWithoutResult(status -> publishBatch());
        } catch (Exception ex) {
            failedBatches.incrementAndGet();
            log.warn("Outbox relay batch failed (will retry on next poll): {}", ex.getMessage());
        }
    }

    void publishBatch() {
        List<OutboxRow> rows = jdbcTemplate.query(
                """
                SELECT id, aggregate_id, payload::text
                FROM outbox_events
                WHERE sent_at IS NULL
                ORDER BY created_at ASC
                LIMIT ?
                FOR UPDATE SKIP LOCKED
                """,
                (rs, rowNum) -> new OutboxRow(
                        rs.getObject("id", UUID.class),
                        rs.getString("aggregate_id"),
                        rs.getString("payload")
                ),
                batchSize
        );
        if (rows.isEmpty()) {
            return;
        }

        List<CompletableFuture<SendResult<String, String>>> futures = new ArrayList<>(rows.size());
        for (OutboxRow row : rows) {
            CompletableFuture<SendResult<String, String>> future =
                    kafkaTemplate.send(topic, row.aggregateId(), row.payload())
                            .whenComplete((res, err) -> {
                                if (err != null) {
                                    log.error("Kafka publish callback error for event {}: {}", row.id(), err.getMessage());
                                }
                            });
            futures.add(future);
        }

        try {
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                    .get(10, TimeUnit.SECONDS);
        } catch (Exception ex) {
            throw new IllegalStateException("Kafka send confirmation timed out or failed", ex);
        }

        List<Object[]> batchArgs = rows.stream()
                .map(r -> new Object[]{r.id()})
                .toList();
        jdbcTemplate.batchUpdate("UPDATE outbox_events SET sent_at = now() WHERE id = ?", batchArgs);
        publishedCount.addAndGet(rows.size());
    }

    public long getPublishedCount() {
        return publishedCount.get();
    }

    public long getFailedBatches() {
        return failedBatches.get();
    }

    private record OutboxRow(UUID id, String aggregateId, String payload) {}
}
