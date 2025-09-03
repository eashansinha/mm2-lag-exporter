package com.lowes.mm2lagexporter.controller;

import com.lowes.mm2lagexporter.exception.MMLagExporterException;
import com.lowes.mm2lagexporter.model.ConsumerStatus;
import com.lowes.mm2lagexporter.model.MM2LagInfo;
import com.lowes.mm2lagexporter.service.LagExporterService;
import com.lowes.mm2lagexporter.service.SourceConsumerService;
import com.lowes.mm2lagexporter.service.TargetConsumerService;
import io.swagger.annotations.ApiOperation;
import org.apache.commons.lang3.StringUtils;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST controller that exposes endpoints for monitoring MirrorMaker 2 (MM2) replication lag
 * and managing internal Kafka consumer clients.
 * 
 * This controller provides the following operations:
 * 1. Retrieves mirroring lag information for all configured topics or a specific topic
 * 2. Monitors the status of source and target internal Kafka consumer clients
 * 3. Provides manual restart capabilities for failed consumer clients
 * 
 * The lag information includes log-end offsets from source clusters, current MM2 offsets
 * from target clusters, and calculated lag values for each topic partition.
 */
@RestController
public class MirrormakerLagController {

    private final LagExporterService lagExporterService;
    private final SourceConsumerService sourceConsumerService;
    private final TargetConsumerService targetConsumerService;

    /**
     * Constructs a new MirrormakerLagController with the required service dependencies.
     *
     * @param lagExporterService service for calculating and exposing MM2 lag metrics
     * @param sourceConsumerService service for managing source cluster consumer
     * @param targetConsumerService service for managing target cluster consumer
     */
    public MirrormakerLagController(LagExporterService lagExporterService,
                                    SourceConsumerService sourceConsumerService,
                                    TargetConsumerService targetConsumerService) {
        this.lagExporterService = lagExporterService;
        this.sourceConsumerService = sourceConsumerService;
        this.targetConsumerService = targetConsumerService;
    }

    /**
     * Retrieves MirrorMaker 2 lag information for all configured topics or a specific topic.
     * 
     * When no topic parameter is provided, returns lag information for all configured topics
     * across all connectors. When a topic name is specified, filters the results to show
     * only lag information for that specific topic.
     *
     * @param topic optional topic name to filter lag information for a specific topic
     * @return MM2LagInfo containing lag details with connector, cluster, and partition information
     * @throws MMLagExporterException if the specified topic does not exist in any mirroring direction
     */
    @GetMapping(value = "/lag", produces = MediaType.APPLICATION_JSON_VALUE)
    @ApiOperation(value = "Provides the mirroring lag information of all the configured topics", response = MM2LagInfo.class)
    public MM2LagInfo getLagInfo(String topic) throws MMLagExporterException {
        if (StringUtils.isNotBlank(topic)) {
            return lagExporterService.getTopicLagInfo(topic);
        }
        return lagExporterService.getCurrentLagInfo();
    }

    /**
     * Retrieves the current status of the source Kafka consumer client.
     * 
     * The source consumer is responsible for polling log-end offsets from the source
     * Kafka cluster to determine the latest available data for lag calculation.
     *
     * @return ConsumerStatus indicating whether the consumer is running, failed, or not started,
     *         along with error details if in failed state
     */
    @GetMapping(value = "/source-consumer/status", produces = MediaType.APPLICATION_JSON_VALUE)
    @ApiOperation(value = "Status of source consumer")
    public ConsumerStatus getSourceConsumerStatus() {
        return sourceConsumerService.getSourceConsumerStatus();
    }

    /**
     * Manually restarts the source Kafka consumer client if it is in a failed state.
     * 
     * This endpoint allows operators to recover from source consumer failures without
     * restarting the entire application. The restart only occurs if the consumer
     * status is currently FAILED.
     */
    @PostMapping(value = "/source-consumer/restart", produces = MediaType.APPLICATION_JSON_VALUE)
    @ApiOperation(value = "Restarts the source cluster consumer")
    public void restartSourceConsumer() {
        sourceConsumerService.restartSourceConsumer();
    }

    /**
     * Retrieves the current status of the target Kafka consumer client.
     * 
     * The target consumer is responsible for consuming MM2 offset commit messages
     * from the connect-offset topic in the target Kafka cluster.
     *
     * @return ConsumerStatus indicating whether the consumer is running, failed, or not started,
     *         along with error details if in failed state
     */
    @GetMapping(value = "/target-consumer/status", produces = MediaType.APPLICATION_JSON_VALUE)
    @ApiOperation(value = "Status of target consumer")
    public ConsumerStatus getTargetConsumerStatus() {
        return targetConsumerService.getTargetConsumerStatus();
    }

    /**
     * Manually restarts the target Kafka consumer client if it is in a failed state.
     * 
     * This endpoint allows operators to recover from target consumer failures without
     * restarting the entire application. The restart only occurs if the consumer
     * status is currently FAILED.
     */
    @PostMapping(value = "/target-consumer/restart", produces = MediaType.APPLICATION_JSON_VALUE)
    @ApiOperation(value = "Restarts the target cluster consumer")
    public void restartTargetConsumer() {
        targetConsumerService.restartTargetConsumer();
    }
}

