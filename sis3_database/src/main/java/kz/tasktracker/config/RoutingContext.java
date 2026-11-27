package kz.tasktracker.config;

/**
 * Per-request override forcing queries onto the primary database
 * (e.g., for read-your-own-writes guarantees after a recent mutation).
 */
public final class RoutingContext {
    private static final ThreadLocal<Boolean> FORCE_PRIMARY = ThreadLocal.withInitial(() -> Boolean.FALSE);

    private RoutingContext() {}

    public static void forcePrimary(boolean force) {
        FORCE_PRIMARY.set(force);
    }

    public static boolean isForcePrimary() {
        return Boolean.TRUE.equals(FORCE_PRIMARY.get());
    }

    public static void clear() {
        FORCE_PRIMARY.remove();
    }
}
