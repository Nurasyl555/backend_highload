package kz.tasktracker.config;

import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;

/**
 * Tracks the last write timestamp per userId so reads within the
 * read-your-own-writes window are routed to Primary instead of an async Replica.
 */
@Component
public class ReadYourOwnWritesTracker {
    private final ConcurrentHashMap<Long, Long> lastWriteEpochMs = new ConcurrentHashMap<>();

    public void recordWrite(long userId) {
        if (userId > 0) {
            lastWriteEpochMs.put(userId, System.currentTimeMillis());
        }
    }

    public boolean shouldReadFromPrimary(long userId, long windowMs) {
        if (userId <= 0 || windowMs <= 0) {
            return false;
        }
        Long lastWrite = lastWriteEpochMs.get(userId);
        if (lastWrite == null) {
            return false;
        }
        long elapsed = System.currentTimeMillis() - lastWrite;
        if (elapsed > windowMs) {
            lastWriteEpochMs.remove(userId, lastWrite);
            return false;
        }
        return true;
    }
}
