package kz.tasktracker.model;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.time.Instant;

public record UpdateTaskRequest(
        @NotBlank String title,
        String description,
        @Min(1) @Max(3) int priority,
        @NotNull Instant deadline,
        @Min(1) int version
) {
}
