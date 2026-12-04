package kz.tasktracker.controller;

import kz.tasktracker.config.ReplicaLagMonitor;
import kz.tasktracker.repository.TaskRepository;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/db")
public class DbDiagnosticsController {

    private final ReplicaLagMonitor lagMonitor;
    private final TaskRepository taskRepository;

    public DbDiagnosticsController(ReplicaLagMonitor lagMonitor, TaskRepository taskRepository) {
        this.lagMonitor = lagMonitor;
        this.taskRepository = taskRepository;
    }

    @GetMapping("/status")
    public Map<String, Object> getStatus() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("replicaHealthy", lagMonitor.isReplicaHealthy());
        out.put("replicaEligible", lagMonitor.isReplicaEligible());
        out.put("replicaLagMs", lagMonitor.getCurrentLagMs());
        out.put("maxReplicaLagMs", lagMonitor.getMaxReplicaLagMs());
        out.put("backends", taskRepository.queryActiveBackends());
        out.put("replication", taskRepository.queryReplicationStatus());
        return out;
    }
}
