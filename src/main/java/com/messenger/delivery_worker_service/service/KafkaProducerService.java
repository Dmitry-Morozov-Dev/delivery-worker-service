package com.messenger.delivery_worker_service.service;

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderRecord;
import reactor.util.retry.Retry;

import java.time.Duration;

@Service
@RequiredArgsConstructor
@Slf4j
public class KafkaProducerService {

    @Value("${spring.kafka.topic.dlq}") private String dlqTopic;
    private final KafkaSender<String, String> sender;

    @CircuitBreaker(name = "kafkaProducer")
    public Mono<Void> send(String topic, String key, String value) {
        return sender.send(Mono.just(SenderRecord.create(topic, null, null, key, value, null)))
                .retryWhen(Retry.backoff(3, Duration.ofMillis(500)))
                .then();
    }

    public Mono<Void> sendDlq(String key, String value) {
        return send(dlqTopic, key, value);
    }
}