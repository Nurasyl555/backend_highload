package kz.tasktracker.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public record CreateTaskResult(
        TaskDto task,
        @JsonProperty("is_duplicate") boolean duplicate
) {
}
