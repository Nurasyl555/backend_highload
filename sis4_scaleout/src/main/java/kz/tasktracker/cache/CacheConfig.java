package kz.tasktracker.cache;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.event.EventListener;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

@Configuration
public class CacheConfig {

    private static final Logger log = LoggerFactory.getLogger(CacheConfig.class);
    public static final String INVALIDATION_CHANNEL = "cache:invalidate";

    @Bean
    @ConditionalOnProperty(name = "app.cache.pubsub-enabled", havingValue = "true", matchIfMissing = true)
    public RedisMessageListenerContainer redisMessageListenerContainer(
            RedisConnectionFactory connectionFactory,
            TaskCacheService cacheService) {
        RedisMessageListenerContainer container = new RedisMessageListenerContainer() {
            @Override
            public boolean isAutoStartup() {
                // Never block or crash pod startup if Redis is temporarily unavailable
                return false;
            }
        };
        container.setConnectionFactory(connectionFactory);
        container.addMessageListener(
                (message, pattern) -> cacheService.onRemoteInvalidation(new String(message.getBody())),
                new ChannelTopic(INVALIDATION_CHANNEL)
        );
        return container;
    }

    @Bean
    @ConditionalOnProperty(name = "app.cache.pubsub-enabled", havingValue = "true", matchIfMissing = true)
    public PubSubStarter pubSubStarter(RedisMessageListenerContainer container) {
        return new PubSubStarter(container);
    }

    public static class PubSubStarter {
        private final RedisMessageListenerContainer container;

        public PubSubStarter(RedisMessageListenerContainer container) {
            this.container = container;
        }

        @EventListener(ApplicationReadyEvent.class)
        public void startAsync() {
            Thread.ofVirtual().name("redis-pubsub-starter").start(() -> {
                for (int attempt = 1; attempt <= 10; attempt++) {
                    try {
                        if (!container.isRunning()) {
                            container.start();
                        }
                        log.info("Redis Pub/Sub cache invalidation listener started");
                        return;
                    } catch (Exception ex) {
                        log.warn("Redis Pub/Sub listener start attempt {} failed (app continues with DB fallback): {}",
                                attempt, ex.getMessage());
                        try {
                            Thread.sleep(2000);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                    }
                }
            });
        }
    }
}
