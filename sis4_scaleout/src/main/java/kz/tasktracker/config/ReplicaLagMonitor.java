package kz.tasktracker.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Monitors async PostgreSQL replica replay lag and health.
 * When lag exceeds the configured threshold or the replica is unreachable,
 * read-only traffic is automatically routed back to Primary.
 */
@Component
public class ReplicaLagMonitor {
    private static final Logger log = LoggerFactory.getLogger(ReplicaLagMonitor.class);

    private final JdbcTemplate replicaJdbc;
    private final long maxReplicaLagMs;
    private final boolean routingEnabled;

    private final AtomicBoolean replicaHealthy = new AtomicBoolean(false);
    private final AtomicLong currentLagMs = new AtomicLong(-1);

    public ReplicaLagMonitor(
            @Qualifier("replicaDataSource") DataSource replicaDataSource,
            @Value("${app.db.routing.max-replica-lag-ms:1000}") long maxReplicaLagMs,
            @Value("${app.db.routing.enabled:true}") boolean routingEnabled) {
        this.replicaJdbc = new JdbcTemplate(replicaDataSource);
        this.maxReplicaLagMs = maxReplicaLagMs;
        this.routingEnabled = routingEnabled;
    }

    @Scheduled(fixedDelayString = "${app.db.routing.lag-check-interval-ms:2000}")
    public void pollReplicaLag() {
        if (!routingEnabled) {
            replicaHealthy.set(false);
            return;
        }
        try {
            Double lagMs = replicaJdbc.queryForObject(
                    """
                    SELECT CASE
                        WHEN NOT pg_is_in_recovery() THEN 0.0
                        WHEN pg_last_wal_receive_lsn() IS NOT DISTINCT FROM pg_last_wal_replay_lsn() THEN 0.0
                        WHEN pg_last_xact_replay_timestamp() IS NULL THEN 0.0
                        ELSE GREATEST(0.0, EXTRACT(EPOCH FROM (now() - pg_last_xact_replay_timestamp())) * 1000.0)
                    END
                    """,
                    Double.class
            );
            long roundedLag = lagMs != null ? Math.round(lagMs) : 0L;
            currentLagMs.set(roundedLag);
            replicaHealthy.set(true);
            if (roundedLag > maxReplicaLagMs) {
                log.warn("Replica lag {} ms exceeds threshold {} ms; routing reads to primary", roundedLag, maxReplicaLagMs);
            }
        } catch (Exception ex) {
            replicaHealthy.set(false);
            currentLagMs.set(-1);
            log.debug("Replica health check failed; routing reads to primary: {}", ex.getMessage());
        }
    }

    public boolean isReplicaEligible() {
        if (!routingEnabled || !replicaHealthy.get()) {
            return false;
        }
        long lag = currentLagMs.get();
        return lag >= 0 && lag <= maxReplicaLagMs;
    }

    public long getCurrentLagMs() {
        return currentLagMs.get();
    }

    public boolean isReplicaHealthy() {
        return replicaHealthy.get();
    }

    public long getMaxReplicaLagMs() {
        return maxReplicaLagMs;
    }
}
