package kz.tasktracker.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;

public record TaskDto(
        long id,
        @JsonProperty("user_id") long userId,
        String title,
        String description,
        String status,
        int priority,
        Instant deadline,
        int version,
        @JsonProperty("created_at") Instant createdAt,
        @JsonProperty("updated_at") Instant updatedAt
) {
}
