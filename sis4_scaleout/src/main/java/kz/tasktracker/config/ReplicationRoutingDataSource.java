package kz.tasktracker.config;

import org.springframework.jdbc.datasource.lookup.AbstractRoutingDataSource;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Routes @Transactional(readOnly = true) queries to the read replica unless:
 * - RoutingContext forces primary (e.g., read-your-own-writes window), or
 * - ReplicaLagMonitor marks the replica unhealthy or lagging above threshold.
 */
public class ReplicationRoutingDataSource extends AbstractRoutingDataSource {
    private final ReplicaLagMonitor lagMonitor;

    public ReplicationRoutingDataSource(ReplicaLagMonitor lagMonitor) {
        this.lagMonitor = lagMonitor;
    }

    @Override
    protected Object determineCurrentLookupKey() {
        if (RoutingContext.isForcePrimary()) {
            return DbTarget.PRIMARY;
        }
        boolean isReadOnly = TransactionSynchronizationManager.isCurrentTransactionReadOnly();
        if (isReadOnly && lagMonitor.isReplicaEligible()) {
            return DbTarget.REPLICA;
        }
        return DbTarget.PRIMARY;
    }
}
