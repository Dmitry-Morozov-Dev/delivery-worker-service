package com.messenger.delivery_worker_service.config;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.ComponentScan;

@SpringBootApplication
@ComponentScan(basePackages = "com.messenger.delivery_worker_service")
public class DeliveryWorkerServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(DeliveryWorkerServiceApplication.class, args);
    }
}