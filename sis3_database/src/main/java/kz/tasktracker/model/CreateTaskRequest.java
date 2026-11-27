package kz.tasktracker.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.time.Instant;

public record CreateTaskRequest(
        @Positive @JsonProperty("user_id") long userId,
        @NotBlank String title,
        String description,
        @Min(1) @Max(3) int priority,
        @NotNull Instant deadline
) {
}
