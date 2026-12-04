package kz.tasktracker.service;

public class OptimisticLockConflictException extends RuntimeException {
    public OptimisticLockConflictException(long id, int expectedVersion) {
        super("Optimistic lock conflict for task " + id + " with expected version " + expectedVersion);
    }
}
