package com.lowes.mm2lagexporter;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Main Spring Boot application class for the MirrorMaker 2 Lag Exporter.
 * 
 * This application monitors Apache Kafka MirrorMaker 2 (MM2) replication lag by:
 * - Consuming log-end offsets from source Kafka clusters
 * - Consuming MM2 offset commits from target cluster connect-offset topics
 * - Calculating replication lag and exposing it via REST API and Prometheus metrics
 * 
 * The application uses asynchronous processing and scheduled tasks to continuously
 * monitor lag across multiple connectors and topics, providing real-time visibility
 * into MM2 replication health and performance.
 */
@SpringBootApplication
@EnableScheduling
@EnableAsync
public class MirrormakerLagExporter {

    /**
     * Main entry point for the MM2 Lag Exporter application.
     *
     * @param args command line arguments passed to the application
     */
    public static void main(String[] args) {
        SpringApplication.run(MirrormakerLagExporter.class, args);
    }

}
