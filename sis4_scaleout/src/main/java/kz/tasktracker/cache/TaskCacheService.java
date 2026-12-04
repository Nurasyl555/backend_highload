package kz.tasktracker.cache;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.stats.CacheStats;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import kz.tasktracker.model.TaskDto;
import kz.tasktracker.service.TaskNotFoundException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Two-level Cache-Aside implementation (L1 Caffeine + L2 Redis) with:
 * - Delete on write + Redis Pub/Sub fan-out to invalidate L1 across pods
 * - Distributed stampede lock (SET NX PX) + Caffeine coalescing
 * - TTL jitter to prevent Cache Avalanche
 * - Negative caching ("__NULL__") to prevent Cache Penetration
 * - Circuit Breaker fallback to PostgreSQL on Redis outage
 */
@Service
public class TaskCacheService {

    private static final Logger log = LoggerFactory.getLogger(TaskCacheService.class);
    private static final String NULL_SENTINEL = "__NULL__";
    private static final DefaultRedisScript<Long> RELEASE_LOCK_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
            Long.class
    );

    private final StringRedisTemplate redis;
    private final CircuitBreaker redisCircuitBreaker;
    private final ObjectMapper objectMapper;
    private final boolean cacheEnabled;
    private final long taskTtlMs;
    private final long listTtlMs;
    private final long nullTtlMs;

    private final Cache<String, TaskCacheEntry> taskL1;
    private final Cache<String, List<TaskDto>> listL1;

    private final AtomicLong l2Hits = new AtomicLong();
    private final AtomicLong l2Misses = new AtomicLong();
    private final AtomicLong nullHits = new AtomicLong();
    private final AtomicLong stampedeWaits = new AtomicLong();
    private final AtomicLong redisFallbacks = new AtomicLong();

    private enum LockOutcome { ACQUIRED, HELD_BY_OTHER, REDIS_UNAVAILABLE }

    public TaskCacheService(
            StringRedisTemplate redis,
            CircuitBreaker redisCircuitBreaker,
            ObjectMapper objectMapper,
            @Value("${app.cache.enabled:true}") boolean cacheEnabled,
            @Value("${app.cache.l1-max-size:10000}") long l1MaxSize,
            @Value("${app.cache.l1-ttl-ms:3000}") long l1TtlMs,
            @Value("${app.cache.l2-task-ttl-ms:600000}") long taskTtlMs,
            @Value("${app.cache.l2-list-ttl-ms:300000}") long listTtlMs,
            @Value("${app.cache.null-ttl-ms:45000}") long nullTtlMs) {
        this.redis = redis;
        this.redisCircuitBreaker = redisCircuitBreaker;
        this.objectMapper = objectMapper.copy().setSerializationInclusion(JsonInclude.Include.NON_NULL);
        this.cacheEnabled = cacheEnabled;
        this.taskTtlMs = taskTtlMs;
        this.listTtlMs = listTtlMs;
        this.nullTtlMs = nullTtlMs;

        this.taskL1 = Caffeine.newBuilder()
                .maximumSize(l1MaxSize)
                .expireAfterWrite(Duration.ofMillis(l1TtlMs))
                .recordStats()
                .build();

        this.listL1 = Caffeine.newBuilder()
                .maximumSize(l1MaxSize)
                .expireAfterWrite(Duration.ofMillis(l1TtlMs))
                .recordStats()
                .build();
    }

    public TaskDto getOrLoadTask(long id, Supplier<TaskDto> dbLoader) {
        if (!cacheEnabled) {
            return dbLoader.get();
        }
        String key = taskKey(id);
        TaskCacheEntry entry = taskL1.get(key, k -> loadTaskFromL2OrDb(id, k, dbLoader));
        if (entry == null || entry.notFound()) {
            throw new TaskNotFoundException(id);
        }
        return entry.task();
    }

    public List<TaskDto> getOrLoadFirstPageList(
            long userId,
            Short statusCode,
            Instant from,
            Instant to,
            int limit,
            Supplier<List<TaskDto>> dbLoader) {
        if (!cacheEnabled) {
            return dbLoader.get();
        }
        String key = listKey(userId, statusCode, from, to, limit);
        return listL1.get(key, k -> loadListFromL2OrDb(userId, k, dbLoader));
    }

    public void evictOnMutation(Long taskId, long userId) {
        if (!cacheEnabled) {
            return;
        }
        if (taskId != null) {
            String tKey = taskKey(taskId);
            taskL1.invalidate(tKey);
            executeRedisProtected(() -> {
                redis.delete(tKey);
                redis.convertAndSend(CacheConfig.INVALIDATION_CHANNEL, "T:" + tKey);
                return null;
            });
        }

        String userKeysSet = userKeysSetKey(userId);
        executeRedisProtected(() -> {
            Set<String> keys = redis.opsForSet().members(userKeysSet);
            if (keys != null && !keys.isEmpty()) {
                for (String k : keys) {
                    listL1.invalidate(k);
                    redis.convertAndSend(CacheConfig.INVALIDATION_CHANNEL, "L:" + k);
                }
                redis.delete(keys);
            }
            redis.delete(userKeysSet);
            redis.convertAndSend(CacheConfig.INVALIDATION_CHANNEL, "U:" + userId);
            return null;
        });

        String prefix = "user:" + userId + ":tasks:";
        listL1.asMap().keySet().removeIf(k -> k.startsWith(prefix));
    }

    public void onRemoteInvalidation(String payload) {
        if (payload == null) {
            return;
        }
        if (payload.startsWith("T:")) {
            taskL1.invalidate(payload.substring(2));
        } else if (payload.startsWith("L:")) {
            listL1.invalidate(payload.substring(2));
        } else if (payload.startsWith("U:")) {
            String prefix = "user:" + payload.substring(2) + ":tasks:";
            listL1.asMap().keySet().removeIf(k -> k.startsWith(prefix));
        }
    }

    public Map<String, Object> getStats() {
        CacheStats tStats = taskL1.stats();
        CacheStats lStats = listL1.stats();
        Map<String, Object> stats = new LinkedHashMap<>();
        stats.put("cacheEnabled", cacheEnabled);
        stats.put("redisCircuitBreakerState", redisCircuitBreaker.getState().name());
        stats.put("l1TaskSize", taskL1.estimatedSize());
        stats.put("l1TaskHitRate", round(tStats.hitRate()));
        stats.put("l1ListSize", listL1.estimatedSize());
        stats.put("l1ListHitRate", round(lStats.hitRate()));
        stats.put("l2Hits", l2Hits.get());
        stats.put("l2Misses", l2Misses.get());
        long totalL2 = l2Hits.get() + l2Misses.get();
        stats.put("l2HitRate", totalL2 == 0 ? 0.0 : round((double) l2Hits.get() / totalL2));
        stats.put("nullCacheHits", nullHits.get());
        stats.put("stampedeWaits", stampedeWaits.get());
        stats.put("redisFallbacks", redisFallbacks.get());
        return stats;
    }

    private TaskCacheEntry loadTaskFromL2OrDb(long id, String key, Supplier<TaskDto> dbLoader) {
        Optional<TaskCacheEntry> cached = readTaskFromRedis(key);
        if (cached.isPresent()) {
            return cached.get();
        }
        l2Misses.incrementAndGet();

        String lockKey = "lock:" + key;
        String token = UUID.randomUUID().toString();
        LockOutcome lockOutcome = tryAcquireLock(lockKey, token);
        if (lockOutcome == LockOutcome.HELD_BY_OTHER) {
            stampedeWaits.incrementAndGet();
            sleepQuietly(20);
            Optional<TaskCacheEntry> retried = readTaskFromRedis(key);
            if (retried.isPresent()) {
                return retried.get();
            }
        }

        try {
            TaskDto loaded = dbLoader.get();
            if (lockOutcome != LockOutcome.REDIS_UNAVAILABLE) {
                writeJsonToRedis(key, loaded, jitteredMillis(taskTtlMs));
            }
            return TaskCacheEntry.ofTask(loaded);
        } catch (TaskNotFoundException notFound) {
            if (lockOutcome != LockOutcome.REDIS_UNAVAILABLE) {
                writeRawToRedis(key, NULL_SENTINEL, jitteredMillis(nullTtlMs));
            }
            return TaskCacheEntry.notFoundEntry();
        } finally {
            if (lockOutcome == LockOutcome.ACQUIRED) {
                releaseLock(lockKey, token);
            }
        }
    }

    private List<TaskDto> loadListFromL2OrDb(long userId, String key, Supplier<List<TaskDto>> dbLoader) {
        Optional<List<TaskDto>> cached = readListFromRedis(key);
        if (cached.isPresent()) {
            return cached.get();
        }
        l2Misses.incrementAndGet();

        String lockKey = "lock:" + key;
        String token = UUID.randomUUID().toString();
        LockOutcome lockOutcome = tryAcquireLock(lockKey, token);
        if (lockOutcome == LockOutcome.HELD_BY_OTHER) {
            stampedeWaits.incrementAndGet();
            sleepQuietly(20);
            Optional<List<TaskDto>> retried = readListFromRedis(key);
            if (retried.isPresent()) {
                return retried.get();
            }
        }

        try {
            List<TaskDto> loaded = dbLoader.get();
            if (lockOutcome != LockOutcome.REDIS_UNAVAILABLE) {
                long ttl = jitteredMillis(listTtlMs);
                executeRedisProtected(() -> {
                    String json = objectMapper.writeValueAsString(loaded);
                    redis.opsForValue().set(key, json, Duration.ofMillis(ttl));
                    String userKeysSet = userKeysSetKey(userId);
                    redis.opsForSet().add(userKeysSet, key);
                    redis.expire(userKeysSet, Duration.ofMillis(ttl + 60_000));
                    return null;
                });
            }
            return loaded;
        } finally {
            if (lockOutcome == LockOutcome.ACQUIRED) {
                releaseLock(lockKey, token);
            }
        }
    }

    private Optional<TaskCacheEntry> readTaskFromRedis(String key) {
        String raw = executeRedisProtected(() -> redis.opsForValue().get(key));
        if (raw == null) {
            return Optional.empty();
        }
        if (NULL_SENTINEL.equals(raw)) {
            nullHits.incrementAndGet();
            l2Hits.incrementAndGet();
            return Optional.of(TaskCacheEntry.notFoundEntry());
        }
        try {
            TaskDto dto = objectMapper.readValue(raw, TaskDto.class);
            l2Hits.incrementAndGet();
            return Optional.of(TaskCacheEntry.ofTask(dto));
        } catch (Exception ex) {
            log.warn("Corrupted cache entry for {}: {}", key, ex.getMessage());
            return Optional.empty();
        }
    }

    private Optional<List<TaskDto>> readListFromRedis(String key) {
        String raw = executeRedisProtected(() -> redis.opsForValue().get(key));
        if (raw == null) {
            return Optional.empty();
        }
        try {
            List<TaskDto> list = objectMapper.readValue(raw, new TypeReference<>() {});
            l2Hits.incrementAndGet();
            return Optional.of(list);
        } catch (Exception ex) {
            log.warn("Corrupted list cache entry for {}: {}", key, ex.getMessage());
            return Optional.empty();
        }
    }

    private void writeJsonToRedis(String key, Object value, long ttlMs) {
        executeRedisProtected(() -> {
            redis.opsForValue().set(key, objectMapper.writeValueAsString(value), Duration.ofMillis(ttlMs));
            return null;
        });
    }

    private void writeRawToRedis(String key, String rawValue, long ttlMs) {
        executeRedisProtected(() -> {
            redis.opsForValue().set(key, rawValue, Duration.ofMillis(ttlMs));
            return null;
        });
    }

    private LockOutcome tryAcquireLock(String lockKey, String token) {
        Boolean acquired = executeRedisProtected(
                () -> redis.opsForValue().setIfAbsent(lockKey, token, Duration.ofMillis(1000))
        );
        if (acquired == null) {
            return LockOutcome.REDIS_UNAVAILABLE;
        }
        return acquired ? LockOutcome.ACQUIRED : LockOutcome.HELD_BY_OTHER;
    }

    private void releaseLock(String lockKey, String token) {
        executeRedisProtected(() -> {
            redis.execute(RELEASE_LOCK_SCRIPT, Collections.singletonList(lockKey), token);
            return null;
        });
    }

    private <T> T executeRedisProtected(RedisCallable<T> action) {
        try {
            return redisCircuitBreaker.executeCallable(action::call);
        } catch (CallNotPermittedException openEx) {
            redisFallbacks.incrementAndGet();
            return null;
        } catch (Exception ex) {
            redisFallbacks.incrementAndGet();
            log.debug("Redis call failed, falling back to PostgreSQL: {}", ex.getMessage());
            return null;
        }
    }

    private static long jitteredMillis(long baseMs) {
        double factor = 0.9 + 0.2 * ThreadLocalRandom.current().nextDouble();
        return Math.max(1000L, Math.round(baseMs * factor));
    }

    private static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    private static double round(double v) {
        return Math.round(v * 10000.0) / 10000.0;
    }

    static String taskKey(long id) {
        return "task:" + id;
    }

    static String listKey(long userId, Short statusCode, Instant from, Instant to, int limit) {
        return "user:" + userId + ":tasks:s:" + (statusCode == null ? "ALL" : statusCode)
                + ":f:" + (from == null ? "0" : from.getEpochSecond())
                + ":t:" + (to == null ? "0" : to.getEpochSecond())
                + ":l:" + limit;
    }

    private static String userKeysSetKey(long userId) {
        return "user:" + userId + ":cache_keys";
    }

    @FunctionalInterface
    private interface RedisCallable<T> {
        T call() throws Exception;
    }

    public record TaskCacheEntry(TaskDto task, boolean notFound) {
        static TaskCacheEntry ofTask(TaskDto task) {
            return new TaskCacheEntry(task, false);
        }

        static TaskCacheEntry notFoundEntry() {
            return new TaskCacheEntry(null, true);
        }
    }
}
