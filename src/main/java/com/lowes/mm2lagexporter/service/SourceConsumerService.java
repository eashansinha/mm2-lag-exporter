package com.lowes.mm2lagexporter.service;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.lowes.mm2lagexporter.config.ConnectorConfig;
import com.lowes.mm2lagexporter.model.*;
import com.lowes.mm2lagexporter.utils.Constants;
import com.lowes.mm2lagexporter.utils.Status;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Async;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Service responsible for managing the Kafka consumer that monitors source cluster topics.
 * 
 * This service creates and manages a dedicated Kafka consumer that continuously polls
 * log-end offsets from topics in the source cluster. These offsets represent the latest
 * available data and are used in lag calculations by comparing against MM2 current offsets.
 * 
 * Key responsibilities:
 * - Establish and maintain connection to source Kafka cluster
 * - Continuously poll log-end offsets for configured topics
 * - Update shared MM2LagInfo data structure with source offset information
 * - Handle consumer failures and provide restart capabilities
 * - Support automatic restart on failure if configured
 */
@Slf4j
@Service
public class SourceConsumerService {
    private final MM2LagInfo mM2LagInfo;
    private final ConnectorConfig connectorConfig;
    private final ConsumerStatus sourceConsumerStatus;
    private final Properties sourceConsumerProperties;
    private ConnectorInfo connectorInfo;
    private KafkaConsumer<String, String> sourceConsumer;

    /**
     * Constructs a new SourceConsumerService with required dependencies.
     *
     * @param mM2LagInfo shared data structure for storing lag information
     * @param connectorConfig configuration containing connector and topic mappings
     * @param sourceConsumerStatus status tracker for the source consumer
     * @param sourceConsumerProperties Kafka consumer configuration properties for source cluster
     * @param sourceConsumer pre-configured Kafka consumer instance for source cluster
     */
    public SourceConsumerService(MM2LagInfo mM2LagInfo,
                                 ConnectorConfig connectorConfig,
                                 ConsumerStatus sourceConsumerStatus,
                                 @Qualifier("sourceConsumerProperties") Properties sourceConsumerProperties,
                                 @Qualifier("sourceConsumer") KafkaConsumer<String, String> sourceConsumer) {
        this.mM2LagInfo = mM2LagInfo;
        this.connectorConfig = connectorConfig;
        this.sourceConsumerStatus = sourceConsumerStatus;
        this.sourceConsumerProperties = sourceConsumerProperties;
        this.sourceConsumer = sourceConsumer;
    }

    /**
     * Starts the source consumer to continuously poll log-end offsets from source cluster topics.
     * 
     * This method runs asynchronously and is triggered when the application is ready.
     * It establishes a continuous polling loop that:
     * 1. Iterates through all configured connectors and their topics
     * 2. Retrieves partition information for each topic
     * 3. Fetches log-end offsets using Kafka consumer endOffsets() API
     * 4. Updates the shared MM2LagInfo data structure with current offset values
     * 
     * The consumer will continue running until an exception occurs or the application shuts down.
     * On failure, the consumer status is updated and error details are captured for monitoring.
     */
    @EventListener(ApplicationReadyEvent.class)
    @Async("sourceTaskExecutor")
    public void runSourceConsumer() {
        log.info("mm2-lag-exporter::Starting New Source Kafka Consumer");
        Map<String, ConnectorInfo> connectorMap;
        List<String> topicsList;
        sourceConsumerStatus.setStatus(Status.RUNNING);
        sourceConsumerStatus.setTrace("");
        mM2LagInfo.setSourceClusterBrokerUrl(connectorConfig.getSourceBrokerUrl());
        mM2LagInfo.setSourceClusterAlias(connectorConfig.getSourceClusterAlias());
        try {
            while (true) {
                for (Map.Entry<String, List<String>> connectors : connectorConfig.getConnectors().entrySet()) {
                    String connector = connectors.getKey();
                    topicsList = connectors.getValue();
                    Preconditions.checkState(!Strings.isNullOrEmpty(topicsList.toString()), "Topic Name is Empty or Null");

                    if (mM2LagInfo.getConnector() == null) {
                        connectorMap = createConnectorMapFromSource(connector);
                        mM2LagInfo.setConnector(connectorMap);
                        connectorInfo = mM2LagInfo.getConnector().get(connector);
                    } else if (mM2LagInfo.getConnector().containsKey(connector)) {
                        connectorInfo = mM2LagInfo.getConnector().get(connector);
                    } else if (!mM2LagInfo.getConnector().containsKey(connector)) {
                        connectorInfo = new ConnectorInfo(connector, null);
                        mM2LagInfo.getConnector().put(connector, connectorInfo);
                    }
                    Iterator<String> topicIterator = topicsList.iterator();
                    while (topicIterator.hasNext()) {
                        String topicName = topicIterator.next();
                        processTopicDetail(topicName, topicIterator);
                    }
                }
            }
        } catch (Exception ex) {
            log.error("mm2-lag-exporter::Error in source consumer instance", ex);
            sourceConsumerStatus.setStatus(Status.FAILED);
            sourceConsumerStatus.setTrace(ExceptionUtils.getStackTrace(ex));
        } finally {
            log.info("mm2-lag-exporter::Closing source cluster consumer");
            sourceConsumer.close();
        }
    }

    /**
     * Processes log-end offset information for a specific topic in the source cluster.
     * 
     * This method performs the following operations:
     * 1. Verifies the topic exists in the source cluster
     * 2. Retrieves partition metadata for the topic
     * 3. Fetches log-end offsets for all partitions using Kafka consumer API
     * 4. Updates the connector's topic and partition information with current offsets
     * 5. Removes non-existent topics from the configuration
     * 
     * The log-end offset represents the offset of the next message that would be written
     * to the partition, indicating the latest available data in the source cluster.
     *
     * @param topicName the name of the topic to process
     * @param topicIterator iterator for removing non-existent topics from the configuration
     */
    private void processTopicDetail(String topicName, Iterator<String> topicIterator) {

        List<PartitionInfo> topicPartitionInfo = sourceConsumer.partitionsFor(topicName);
        if (topicPartitionInfo != null) {

            Collection<TopicPartition> topicPartitions =
                    topicPartitionInfo.stream()
                            .map(partitionInfo -> new TopicPartition(partitionInfo.topic(), partitionInfo.partition()))
                            .collect(Collectors.toList());

            sourceConsumer.endOffsets(topicPartitions).forEach((topic, offset) -> {
                        String topicValue = topic.topic();
                        int partitionValue = topic.partition();
                        long offsetValue = offset;

                        if (connectorInfo.getTopics() == null) {
                            connectorInfo.setTopics(createTopicInfoMap(topicValue, partitionValue, offsetValue));
                        } else if (connectorInfo.getTopics().containsKey(topicValue)) {

                            if (connectorInfo.getTopics().get(topicValue).getPartitions().containsKey(partitionValue)) {
                                connectorInfo.getTopics().get(topicValue).getPartitions().get(partitionValue).setLogEndOffset(offsetValue);
                                connectorInfo.getTopics().get(topicValue).getPartitions().get(partitionValue).setLogEndOffsetUpdatedAt(Timestamp.valueOf(LocalDateTime.now()));
                            } else {

                                PartitionOffsetInfo partitionOffsetInfo = createPartitionOffsetInfo(topicValue, partitionValue, offsetValue);
                                connectorInfo.getTopics().get(topicValue).getPartitions().put(partitionValue, partitionOffsetInfo);
                            }
                        } else {

                            connectorInfo.getTopics().put(topicValue, new TopicInfo(topicValue, createPartitionOffsetInfoMap(topicValue, partitionValue, offsetValue)));
                        }
                    }
            );
        } else {
            topicIterator.remove();
        }
    }

    /**
     * Creates a new connector map with an empty ConnectorInfo for the specified connector.
     *
     * @param connectorName the name of the MM2 connector
     * @return a new map containing the connector with empty topic information
     */
    private Map<String, ConnectorInfo> createConnectorMapFromSource(String connectorName) {
        Map<String, ConnectorInfo> connectorMapSource = new HashMap<>();
        connectorMapSource.put(connectorName, new ConnectorInfo(connectorName, null));
        return connectorMapSource;
    }

    /**
     * Creates a new topic map with partition offset information for a single topic.
     *
     * @param topicName the name of the topic
     * @param partition the partition number
     * @param offset the log-end offset value
     * @return a new map containing the topic with its partition information
     */
    private Map<String, TopicInfo> createTopicInfoMap(String topicName, int partition, long offset) {
        Map<String, TopicInfo> topicMap = new HashMap<>();
        Map<Integer, PartitionOffsetInfo> partitionInfo = createPartitionOffsetInfoMap(topicName, partition, offset);
        topicMap.put(topicName, new TopicInfo(topicName, partitionInfo));
        return topicMap;
    }

    /**
     * Creates a new partition map with offset information for a single partition.
     *
     * @param topicName the name of the topic
     * @param partition the partition number
     * @param offset the log-end offset value
     * @return a new map containing the partition with its offset information
     */
    private Map<Integer, PartitionOffsetInfo> createPartitionOffsetInfoMap(String topicName, int partition, long offset) {
        Map<Integer, PartitionOffsetInfo> partitionInfo = new HashMap<>();
        PartitionOffsetInfo partitionOffsetInfo = createPartitionOffsetInfo(topicName, partition, offset);
        partitionInfo.put(partition, partitionOffsetInfo);
        return partitionInfo;
    }

    /**
     * Creates a new PartitionOffsetInfo with log-end offset information from the source cluster.
     *
     * @param topicName the name of the topic
     * @param partition the partition number
     * @param offset the log-end offset value from the source cluster
     * @return a new PartitionOffsetInfo with the source offset data populated
     */
    private PartitionOffsetInfo createPartitionOffsetInfo(String topicName, int partition, long offset) {
        PartitionOffsetInfo partitionOffsetInfo = new PartitionOffsetInfo();
        partitionOffsetInfo.setTopicName(topicName);
        partitionOffsetInfo.setPartition(partition);
        partitionOffsetInfo.setLogEndOffset(offset);
        partitionOffsetInfo.setLogEndOffsetUpdatedAt(Timestamp.valueOf(LocalDateTime.now()));
        return partitionOffsetInfo;
    }

    /**
     * Retrieves the current status of the source consumer.
     * 
     * The status indicates whether the consumer is running normally, has failed,
     * or has not been started yet. If the consumer is in a failed state, the
     * status will include error details and stack trace information.
     *
     * @return ConsumerStatus containing the current state and any error information
     */
    public ConsumerStatus getSourceConsumerStatus() {
        return sourceConsumerStatus;
    }

    /**
     * Manually restarts the source consumer if it is in a failed state.
     * 
     * This method creates a new Kafka consumer instance with the original configuration
     * and restarts the consumer polling loop. The restart only occurs if the current
     * consumer status is FAILED, preventing unnecessary restarts of healthy consumers.
     */
    @Async("sourceTaskExecutor")
    public void restartSourceConsumer() {
        if (sourceConsumerStatus.getStatus() == Status.FAILED) {
            log.info("mm2-lag-exporter::Restarting Source consumer");
            sourceConsumer = new KafkaConsumer<>(sourceConsumerProperties);
            runSourceConsumer();
        }
    }

    /**
     * Scheduled method that automatically restarts failed source consumers if enabled.
     * 
     * This method runs at regular intervals (default: every 60 seconds) and checks if
     * the source consumer has failed. If auto-restart is enabled in the configuration
     * and the consumer status is FAILED, it will automatically attempt to restart
     * the consumer without manual intervention.
     * 
     * Auto-restart is disabled by default and can be enabled via the
     * 'auto.restart.onfailure.enabled' configuration property.
     */
    @Async("sourceTaskExecutor")
    @Scheduled(fixedRateString = Constants.CONSUMER_RESTART_FREQUENCY, initialDelayString = Constants.SCHEDULER_INITIAL_DELAY)
    public void schedulerConsumerRestartOnFailure() {
        if (sourceConsumerStatus.getStatus() == Status.FAILED && connectorConfig.isAutoRestartConsumerEnabled()) {
            log.info("mm2-lag-exporter::Restarting Failed Source consumer from scheduler");
            restartSourceConsumer();
        }
    }
}
