package com.messenger.delivery_worker_service.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.messenger.delivery_worker_service.model.events.MessageEnvelope;
import com.messenger.delivery_worker_service.model.enums.EventType;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverOptions;
import reactor.kafka.receiver.ReceiverRecord;

import java.time.Duration;

@Service
@RequiredArgsConstructor
@Slf4j
public class MessageDeliveryWorker {

    private final ReceiverOptions<String, String> receiverOptions;
    private final EdgeDiscoveryService edgeDiscovery;
    private final DeliveryService deliveryService;
    private final KafkaProducerService kafkaProducer;
    private final KafkaReceiver<String,String> kafkaReceiver;
    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;

    @Value("${spring.kafka.topic.chat-persistence}") private String persistenceTopic;
    @Value("${spring.kafka.topic.notifications}") private String notificationsTopic;

    private Counter consumedCounter;
    private Counter fanoutCounter;
    private Counter persistenceSent;
    private Counter notificationSent;
    private Counter dlqCounter;
    private Timer latencyTimer;

    @PostConstruct
    public void initMetrics() {
        consumedCounter = meterRegistry.counter("delivery.messages.consumed");
        fanoutCounter = meterRegistry.counter("delivery.fanout.success");
        persistenceSent = meterRegistry.counter("delivery.persistence.sent");
        notificationSent = meterRegistry.counter("delivery.notifications.sent");
        dlqCounter = meterRegistry.counter("delivery.dlq.sent");

        latencyTimer = Timer.builder("delivery.latency")
                .tags(Tags.of("type", "fanout"))
                .register(meterRegistry);

        log.info("Metrics initialized");
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        kafkaReceiver
                .receive()
                .publishOn(Schedulers.parallel())
                .flatMap(this::process)
                .subscribe(
                        v -> {},
                        err -> log.error("Fatal error in delivery worker", err)
                );
    }

    private Mono<Void> process(ReceiverRecord<String, String> record) {
        consumedCounter.increment();
        long start = System.nanoTime();
        String envelopeJson = record.value();

        return parseEnvelope(envelopeJson)
                .flatMap(envelope ->
                        delivery(envelope, envelopeJson)
                                .then(sendToPersistence(envelope, envelopeJson))
                                .then(sendToNotifications(envelope, envelopeJson))
                )
                .then(Mono.defer(() -> record.receiverOffset().commit()))
                .doOnSuccess(v -> latencyTimer.record(Duration.ofNanos(System.nanoTime() - start)))
                .doOnError(e -> {
                    dlqCounter.increment();
                    log.warn("Will retry offset {}", record.receiverOffset());
                })
                .onErrorResume(e -> kafkaProducer.sendDlq(null, record.value() + " | " + e.getMessage()))
                .then();
    }

    private Mono<MessageEnvelope> parseEnvelope(String json) {
        return Mono.fromCallable(() -> objectMapper.readValue(json, MessageEnvelope.class))
                .onErrorMap(e -> new IllegalArgumentException("Invalid envelope", e));
    }

    private Mono<Void> delivery(MessageEnvelope envelope, String envelopeJson) {
        return deliveryService.delivery(envelope, envelopeJson)
                .then()
                .doOnSuccess(v -> {
                    fanoutCounter.increment();
                });
    }

    private Mono<Void> sendToPersistence(MessageEnvelope envelope, String envelopeJson) {
        if(envelope.getType() == EventType.ONLINE || envelope.getType() == EventType.TYPING || envelope.getType() == EventType.PARTICIPATE){
            return Mono.empty();
        }
        return kafkaProducer.send(persistenceTopic, null, envelopeJson)
                .doOnSuccess(v -> persistenceSent.increment());
    }

    private Mono<Void> sendToNotifications(MessageEnvelope envelope, String envelopeJson) {
        if(envelope.getType() != EventType.MESSAGE){
            return Mono.empty();
        }
        return kafkaProducer.send(notificationsTopic, null, envelopeJson)
                .doOnSuccess(v -> notificationSent.increment());
    }
}