package com.messenger.delivery_worker_service.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.messenger.delivery_worker_service.model.events.MessageEnvelope;
import com.messenger.delivery_worker_service.model.enums.EventType;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;

@Service
@RequiredArgsConstructor
@Slf4j
public class DeliveryService {

    private final RedisPublisherService redisPublisherService;
    private final EdgeDiscoveryService edgeDiscoveryService;
    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;

    @Value("${delivery.fanout.concurrency:64}")
    private int fanoutConcurrency;

    private Counter fanoutTotal;
    private Counter fanoutEdgesCounter;
    private Counter unicastCount;
    private Timer fanoutLatency;

    @PostConstruct
    void initMetrics() {
        fanoutTotal = Counter.builder("delivery.fanout.total")
                .description("Total messages fanned out to edges")
                .register(meterRegistry);

        fanoutEdgesCounter = Counter.builder("delivery.fanout.edges")
                .description("Number of edge instances that received the message")
                .register(meterRegistry);

        unicastCount = Counter.builder("delivery.unicast.edge")
                .register(meterRegistry);

        fanoutLatency = Timer.builder("delivery.fanout.latency")
                .publishPercentiles(0.5, 0.95, 0.99, 0.999)
                .publishPercentileHistogram()
                .register(meterRegistry);
    }

    public Mono<Void> delivery(MessageEnvelope envelope, String rawJson) {
        long start = System.nanoTime();

        EventType type = envelope.getType();

        if (type == EventType.DELIVERED || type == EventType.READ || type == EventType.PARTICIPATE) {
            return handleUnicastEvent(envelope, rawJson)
                    .doOnSuccess(v -> {
                        fanoutLatency.record(Duration.ofNanos(System.nanoTime() - start));
                        fanoutEdgesCounter.increment(1);
                        fanoutTotal.increment();
                        unicastCount.increment();
                    });
        }

        return handleMulticastEvent(envelope, rawJson)
                .doOnSuccess(edgesCount -> {
                    if (edgesCount > 0) {
                        fanoutLatency.record(Duration.ofNanos(System.nanoTime() - start));
                        fanoutTotal.increment();
                        fanoutEdgesCounter.increment(edgesCount);
                    }
                })
                .then();
    }

    private Mono<Long> handleMulticastEvent(MessageEnvelope envelope, String rawJson) {
        String chatId = envelope.getChatId();
        if (chatId == null) {
            return Mono.just(0L);
        }

        return edgeDiscoveryService.getActiveEdges(chatId)
                .collectList()
                .flatMapMany(edges -> {
                    if (edges.isEmpty()) {
                        return Flux.empty();
                    }
                    return Flux.fromIterable(edges)
                            .flatMap(edgeId -> publishToEdge(edgeId, rawJson), fanoutConcurrency);
                })
                .count()
                .onErrorResume(e -> {
                    log.warn("Multicast fanout failed for chat {}: {}", chatId, e.toString());
                    return Mono.just(0L);
                });
    }

    private Mono<Void> handleUnicastEvent(MessageEnvelope envelope, String rawJson) {
        String receiverId = envelope.getReceiverId();
        if (receiverId == null || receiverId.isBlank()) {
            log.warn("Unicast event {} without receiverId, skipping", envelope.getType());
            return Mono.empty();
        }

        return edgeDiscoveryService.getUserEdge(receiverId)
                .flatMap(edgeId -> {
                    if (edgeId == null) {
                        return Mono.empty();
                    }
                    return publishToEdge(edgeId, rawJson);
                })
                .onErrorResume(e -> {
                    log.debug("Failed to unicast {} to user {}: {}", envelope.getType(), receiverId, e.toString());
                    return Mono.empty();
                })
                .then();
    }

    private Mono<Long> publishToEdge(String edgeId, String json) {
        String channel = "edge:" + edgeId + ":messages:in";
        return redisPublisherService.publish(channel, json)
                .doOnSuccess(e -> log.debug("Successs"));
    }
}