package kz.tasktracker.messaging;

import java.time.Instant;
import java.util.UUID;

public record TaskEventPayload(
        UUID eventId,
        String eventType,
        long taskId,
        long userId,
        String status,
        String title,
        Instant occurredAt,
        boolean poison
) {
    public TaskEventPayload(UUID eventId, String eventType, long taskId, long userId, String status, String title, Instant occurredAt) {
        this(eventId, eventType, taskId, userId, status, title, occurredAt, false);
    }
}
