package com.messenger.delivery_worker_service.service;

import io.lettuce.core.RedisConnectionException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.time.Duration;

@Service
@RequiredArgsConstructor
@Slf4j
public class RedisPublisherService {

    private final ReactiveRedisTemplate<String, String> redisTemplate;

    @Value("${redis.pubsub.config.command-timeout-ms:5000}")
    private long publishTimeoutMs;

    @Value("${delivery.redis.retry.maxAttempts:2}")
    private int retryCount;

    @Value("${delivery.redis.backoffMs:100}")
    private long backoffMs;

    public Mono<Long> publish(String channel, String message) {
        return redisTemplate.convertAndSend(channel, message)
                .retryWhen(
                        Retry.backoff(retryCount, Duration.ofMillis(backoffMs))
                                .filter(t -> t instanceof RedisConnectionException)
                )
                .timeout(Duration.ofMillis(publishTimeoutMs))
                .doOnSuccess(e -> log.debug("published: " + message))
                .onErrorResume(err -> {
                    log.debug("Failed to publish {} to Redis channel {}: {}", message, channel, err.toString());
                    return Mono.just(0L);
                });
    }
}
