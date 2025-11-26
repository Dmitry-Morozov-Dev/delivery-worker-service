package com.messenger.delivery_worker_service.service;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Set;

@Slf4j
@Service
@RequiredArgsConstructor
public class EdgeDiscoveryService {

    private final ReactiveRedisTemplate<String, String> cacheRedis;

    @Value("${delivery.discovery.cache.chat-edges.ttl-seconds:30}")
    private long chatEdgesTtlSeconds;

    @Value("${delivery.discovery.cache.chat-edges.max-size:100000}")
    private long chatEdgesMaxSize;

    @Value("${delivery.discovery.cache.user-edge.ttl-seconds:30}")
    private long userEdgeTtlSeconds;

    @Value("${delivery.discovery.cache.user-edge.max-size:1000000}")
    private long userEdgeMaxSize;

    private final Cache<String, Set<String>> chatEdgesCache = Caffeine.newBuilder()
            .expireAfterWrite(Duration.ofSeconds(chatEdgesTtlSeconds))
            .maximumSize(chatEdgesMaxSize)
            .recordStats()
            .build();

    private final Cache<String, String> userEdgeCache = Caffeine.newBuilder()
            .expireAfterWrite(Duration.ofSeconds(userEdgeTtlSeconds))
            .maximumSize(userEdgeMaxSize)
            .recordStats()
            .build();

    @CircuitBreaker(name = "redisOps", fallbackMethod = "fallbackEdges")
    public Flux<String> getActiveEdges(String chatId) {
        Set<String> cached = chatEdgesCache.getIfPresent(chatId);
        if (cached != null) {
            return Flux.fromIterable(cached);
        }

        return cacheRedis.opsForSet()
                .members("chat:" + chatId + ":edges")
                .collectList()
                .doOnNext(edges -> {
                    if (!edges.isEmpty()) {
                        chatEdgesCache.put(chatId, Set.copyOf(edges));
                    }
                })
                .flatMapMany(Flux::fromIterable);
    }

    private Flux<String> fallbackEdges(String chatId, Throwable t) {
        log.warn("Redis CB open for chat {}:", chatId, t);
        return Flux.empty();
    }

    @CircuitBreaker(name = "redisOps", fallbackMethod = "fallbackUserEdge")
    public Mono<String> getUserEdge(String userId) {
        String cached = userEdgeCache.getIfPresent(userId);
        if (cached != null) {
            return Mono.just(cached);
        }

        return cacheRedis.opsForValue()
                .get("user:" + userId + ":edge")
                .doOnNext(edgeId -> {
                    if (edgeId != null) {
                        userEdgeCache.put(userId, edgeId);
                    }
                });
    }

    private Mono<String> fallbackUserEdge(String userId, Throwable t) {
        log.warn("Redis CB open for user {}:", userId, t);
        return Mono.empty();
    }
}