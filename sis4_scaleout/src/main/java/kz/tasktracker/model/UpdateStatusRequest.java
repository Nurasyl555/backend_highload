package kz.tasktracker.model;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

public record UpdateStatusRequest(
        @NotBlank String status,
        @Min(1) int version
) {
}
