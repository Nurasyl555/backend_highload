package kz.tasktracker.controller;

import kz.tasktracker.model.CreateTaskRequest;
import kz.tasktracker.model.CreateTaskResult;
import kz.tasktracker.model.TaskDto;
import kz.tasktracker.model.UpdateStatusRequest;
import kz.tasktracker.model.UpdateTaskRequest;
import kz.tasktracker.service.TaskService;
import jakarta.validation.Valid;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.List;

@RestController
@RequestMapping("/api/v1/tasks")
public class TaskController {

    private final TaskService taskService;

    public TaskController(TaskService taskService) {
        this.taskService = taskService;
    }

    @PostMapping
    public ResponseEntity<CreateTaskResult> createTask(
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @Valid @RequestBody CreateTaskRequest request) {
        CreateTaskResult result = taskService.createTask(request, idempotencyKey);
        return ResponseEntity.status(HttpStatus.CREATED).body(result);
    }

    @GetMapping("/{id}")
    public ResponseEntity<TaskDto> getTask(
            @PathVariable long id,
            @RequestParam(required = false) Long userId,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant createdFrom,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant createdTo) {
        return ResponseEntity.ok(taskService.getTask(id, userId, createdFrom, createdTo));
    }

    @GetMapping
    public ResponseEntity<List<TaskDto>> listTasks(
            @RequestParam long userId,
            @RequestParam(required = false) String status,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant createdFrom,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant createdTo,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant cursorDeadline,
            @RequestParam(required = false) Long cursorId,
            @RequestParam(defaultValue = "20") int limit) {
        return ResponseEntity.ok(
                taskService.listTasks(userId, status, createdFrom, createdTo, cursorDeadline, cursorId, limit)
        );
    }

    @PutMapping("/{id}")
    public ResponseEntity<TaskDto> updateTask(
            @PathVariable long id,
            @RequestParam long userId,
            @Valid @RequestBody UpdateTaskRequest request) {
        return ResponseEntity.ok(taskService.updateTask(id, userId, request));
    }

    @PatchMapping("/{id}/status")
    public ResponseEntity<TaskDto> updateStatus(
            @PathVariable long id,
            @RequestParam long userId,
            @Valid @RequestBody UpdateStatusRequest request) {
        return ResponseEntity.ok(taskService.updateStatus(id, userId, request));
    }

    @DeleteMapping("/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void archiveTask(@PathVariable long id, @RequestParam long userId) {
        taskService.archiveTask(id, userId);
    }
}
