package com.lowes.mm2lagexporter.service;

import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lowes.mm2lagexporter.config.ConnectorConfig;
import com.lowes.mm2lagexporter.config.TargetConsumerConfig;
import com.lowes.mm2lagexporter.model.*;
import com.lowes.mm2lagexporter.utils.Constants;
import com.lowes.mm2lagexporter.utils.Status;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Async;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Service responsible for managing the Kafka consumer that monitors MM2 offset commits in the target cluster.
 * 
 * This service creates and manages a dedicated Kafka consumer that reads from the connect-offset
 * topic in the target cluster. This internal topic contains MM2 connector offset commit messages
 * that indicate the current replication progress for each topic partition.
 * 
 * Key responsibilities:
 * - Establish and maintain connection to target Kafka cluster
 * - Consume MM2 offset commit messages from the connect-offset topic
 * - Parse JSON-formatted offset messages to extract connector and offset information
 * - Update shared MM2LagInfo data structure with current MM2 offset values
 * - Handle consumer failures and provide restart capabilities
 * - Filter offset messages to only process configured connectors and topics
 */
@Slf4j
@Service
public class TargetConsumerService {
    private final ConnectorConfig connectorConfig;
    private final TargetConsumerConfig targetConsumerConfig;
    private final Properties targetConsumerProperties;
    private final ConsumerStatus targetConsumerStatus;
    private final MM2LagInfo mM2LagInfo;
    private ConnectorInfo connectorInfo;
    private KafkaConsumer<String, String> targetConsumer;
    private long offsetValue;
    private String topicValue;
    private Integer partitionValue;
    private String connectorValue;

    /**
     * Constructs a new TargetConsumerService with required dependencies.
     *
     * @param mM2LagInfo shared data structure for storing lag information
     * @param connectorConfig configuration containing connector and topic mappings
     * @param targetConsumerStatus status tracker for the target consumer
     * @param targetConsumerConfig configuration for target consumer including connect-offset topic name
     * @param targetConsumerProperties Kafka consumer configuration properties for target cluster
     * @param targetConsumer pre-configured Kafka consumer instance for target cluster
     */
    public TargetConsumerService(MM2LagInfo mM2LagInfo,
                                 ConnectorConfig connectorConfig,
                                 ConsumerStatus targetConsumerStatus,
                                 TargetConsumerConfig targetConsumerConfig,
                                 @Qualifier("targetConsumerProperties") Properties targetConsumerProperties,
                                 @Qualifier("targetConsumer") KafkaConsumer<String, String> targetConsumer) {
        this.mM2LagInfo = mM2LagInfo;
        this.connectorConfig = connectorConfig;
        this.targetConsumerStatus = targetConsumerStatus;
        this.targetConsumerConfig = targetConsumerConfig;
        this.targetConsumerProperties = targetConsumerProperties;
        this.targetConsumer = targetConsumer;
    }

    /**
     * Starts the target consumer to continuously read MM2 offset commits from the connect-offset topic.
     * 
     * This method runs asynchronously and is triggered when the application is ready.
     * It establishes a continuous polling loop that:
     * 1. Subscribes to the connect-offset topic in the target cluster
     * 2. Seeks to the beginning to capture all historical offset commits
     * 3. Continuously polls for new offset commit messages
     * 4. Parses JSON-formatted messages to extract connector and offset information
     * 5. Filters messages to only process configured connectors and topics
     * 6. Updates the shared MM2LagInfo data structure with current MM2 offset values
     * 
     * The consumer will continue running until an exception occurs or the application shuts down.
     * On failure, the consumer status is updated and error details are captured for monitoring.
     */
    @EventListener(ApplicationReadyEvent.class)
    @Async("targetTaskExecutor")
    public void runTargetConsumer() {
        log.info("mm2-lag-exporter::Starting New Target Kafka Consumer");
        targetConsumerStatus.setStatus(Status.RUNNING);
        targetConsumerStatus.setTrace("");

        ObjectMapper jsonConvertor = new ObjectMapper();
        List<String> connectorNameList = new ArrayList<>();
        String topicName = targetConsumerConfig.getConnectOffsetTopicName();

        for (Map.Entry<String, List<String>> connectors : connectorConfig.getConnectors().entrySet()) {
            String connector = connectors.getKey();
            connectorNameList.add(connector);
        }
        mM2LagInfo.setName(String.join(",", connectorNameList));
        mM2LagInfo.setTargetClusterBrokerUrl(connectorConfig.getTargetBrokerUrl());
        mM2LagInfo.setTargetClusterAlias(connectorConfig.getTargetClusterAlias());

        log.debug("mm2-lag-exporter::target consumer subscribed to connect offset topic: {}" + topicName);

        Collection<TopicPartition> topicPartitions =
                targetConsumer.partitionsFor(topicName)
                        .stream()
                        .map(partitions -> new TopicPartition(partitions.topic(), partitions.partition()))
                        .collect(Collectors.toList());

        targetConsumer.assign(topicPartitions);
        targetConsumer.seekToBeginning(targetConsumer.assignment());
        try {
            updateTopicLagDetails(jsonConvertor, connectorNameList);
        } catch (Exception ex) {
            log.error("mm2-lag-exporter::Error in target consumer instance", ex);
            targetConsumerStatus.setStatus(Status.FAILED);
            targetConsumerStatus.setTrace(ExceptionUtils.getStackTrace(ex));
        } finally {
            log.info("mm2-lag-exporter::Closing Target cluster consumer");
            targetConsumer.close();
        }
    }

    /**
     * Continuously polls and processes MM2 offset commit messages from the connect-offset topic.
     * 
     * This method implements the main processing loop that:
     * 1. Polls for new consumer records from the connect-offset topic
     * 2. Parses JSON-formatted message keys to extract connector and partition information
     * 3. Parses JSON-formatted message values to extract current offset information
     * 4. Filters messages to only process configured connectors
     * 5. Updates the shared MM2LagInfo data structure with current MM2 offsets
     * 
     * The connect-offset topic contains messages where:
     * - Key: JSON array with connector info and partition info
     * - Value: JSON object with the current committed offset
     * 
     * Only messages from configured connectors are processed to avoid unnecessary overhead.
     *
     * @param jsonConvertor ObjectMapper for parsing JSON messages
     * @param connectorNameList list of configured connector names to filter messages
     * @throws JsonProcessingException if JSON parsing fails for message content
     */
    private void updateTopicLagDetails(ObjectMapper jsonConvertor, List<String> connectorNameList) throws JsonProcessingException {
        String keyString;
        String valueString;
        Map<String, ConnectorInfo> connectorMap;
        ConsumerRecords<String, String> consumerRecords;
        while (true) {
            consumerRecords = targetConsumer.poll(Duration.ofMillis(Constants.POLL_TIMEOUT));
            for (ConsumerRecord<String, String> consumerRecord : consumerRecords) {
                try {
                    String connectorsTemp = jsonConvertor.treeToValue(jsonConvertor.readTree(consumerRecord.key()).get(0), MMConnectorInfo.class).getConnectorName();

                    if (connectorNameList.stream().anyMatch(connectorsTemp::equalsIgnoreCase)) {
                        keyString = consumerRecord.key();
                        valueString = consumerRecord.value();
                        MMConnectorInfo mmConnectorInfo = jsonConvertor.treeToValue(jsonConvertor.readTree(keyString).get(0), MMConnectorInfo.class);
                        MMPartitionInfo mmPartitionInfo = jsonConvertor.treeToValue(jsonConvertor.readTree(keyString).get(1), MMPartitionInfo.class);

                        connectorValue = mmConnectorInfo.getConnectorName();
                        topicValue = mmPartitionInfo.getTopic();
                        partitionValue = mmPartitionInfo.getPartition();
                        offsetValue = jsonConvertor.readValue(valueString, MMOffsetInfo.class).getOffset();

                        if (mM2LagInfo.getConnector() == null) {
                            connectorMap = createConnectorMapFromTarget(connectorValue);
                            mM2LagInfo.setConnector(connectorMap);
                            connectorInfo = mM2LagInfo.getConnector().get(connectorValue);
                        } else if (mM2LagInfo.getConnector().containsKey(connectorValue)) {
                            connectorInfo = mM2LagInfo.getConnector().get(connectorValue);
                        } else if (!mM2LagInfo.getConnector().containsKey(connectorValue)) {
                            connectorInfo = new ConnectorInfo(connectorValue, null);
                            mM2LagInfo.getConnector().put(connectorValue, connectorInfo);
                        }
                        filterAndUpdateLagDetails();
                    }
                } catch (JsonParseException jsonParseException) {
                    log.error("mm2-lag-exporter::Error in Parsing Json values {} Failed value {}", jsonParseException, consumerRecord.key());
                }
            }
        }
    }

    /**
     * Filters offset messages to only process configured topics and updates lag information.
     * 
     * This method ensures that only topics specified in the connector configuration
     * are processed for lag calculation. It updates the MM2 offset values in the
     * shared data structure, creating new topic and partition entries as needed.
     */
    private void filterAndUpdateLagDetails() {
        if (connectorConfig.getConnectors().get(connectorValue).contains(topicValue)) {
            if (connectorInfo.getTopics() == null) {
                connectorInfo.setTopics(createTopicInfo(topicValue, getPartitionOffsetInfoMap(topicValue, partitionValue, offsetValue)));
            } else if (connectorInfo.getTopics().containsKey(topicValue)) {
                if (connectorInfo.getTopics().get(topicValue).getPartitions().containsKey(partitionValue)) {
                    connectorInfo.getTopics().get(topicValue).getPartitions().get(partitionValue).setMmOffset(offsetValue);
                    connectorInfo.getTopics().get(topicValue).getPartitions().get(partitionValue).setMmOffsetUpdatedAt(Timestamp.valueOf(LocalDateTime.now()));
                } else {
                    PartitionOffsetInfo partitionOffsetInfo = getPartitionOffsetInfo(topicValue, partitionValue, offsetValue);
                    connectorInfo.getTopics().get(topicValue).getPartitions().put(partitionValue, partitionOffsetInfo);
                }
            } else {
                connectorInfo.getTopics().put(topicValue, new TopicInfo(topicValue, getPartitionOffsetInfoMap(topicValue, partitionValue, offsetValue)));
            }
        }
    }

    /**
     * Creates a new connector map with an empty ConnectorInfo for the specified connector.
     *
     * @param connectorName the name of the MM2 connector
     * @return a new map containing the connector with empty topic information
     */
    private Map<String, ConnectorInfo> createConnectorMapFromTarget(String connectorName) {
        Map<String, ConnectorInfo> connectorMapTarget = new HashMap<>();
        connectorMapTarget.put(connectorName, new ConnectorInfo(connectorName, null));
        return connectorMapTarget;
    }

    /**
     * Creates a new topic map with partition offset information for a single topic.
     *
     * @param topicName the name of the topic
     * @param partitionInfo map of partition numbers to their offset information
     * @return a new map containing the topic with its partition information
     */
    private Map<String, TopicInfo> createTopicInfo(String topicName, Map<Integer, PartitionOffsetInfo> partitionInfo) {
        Map<String, TopicInfo> topicMap = new HashMap<>();
        topicMap.put(topicName, new TopicInfo(topicName, partitionInfo));
        return topicMap;
    }

    /**
     * Creates a new partition map with MM2 offset information for a single partition.
     *
     * @param topicName the name of the topic
     * @param partition the partition number
     * @param offset the MM2 committed offset value
     * @return a new map containing the partition with its MM2 offset information
     */
    private Map<Integer, PartitionOffsetInfo> getPartitionOffsetInfoMap(String topicName, int partition, long offset) {
        Map<Integer, PartitionOffsetInfo> targetPartitionMap = new HashMap<>();
        PartitionOffsetInfo partitionInfo = getPartitionOffsetInfo(topicName, partition, offset);
        targetPartitionMap.put(partition, partitionInfo);
        return targetPartitionMap;
    }

    /**
     * Creates a new PartitionOffsetInfo with MM2 offset information from the target cluster.
     *
     * @param topicName the name of the topic
     * @param partition the partition number
     * @param offset the MM2 committed offset value from the connect-offset topic
     * @return a new PartitionOffsetInfo with the MM2 offset data populated
     */
    private PartitionOffsetInfo getPartitionOffsetInfo(String topicName, int partition, long offset) {
        PartitionOffsetInfo targetPartitionInfo = new PartitionOffsetInfo();
        targetPartitionInfo.setTopicName(topicName);
        targetPartitionInfo.setPartition(partition);
        targetPartitionInfo.setMmOffset(offset);
        targetPartitionInfo.setMmOffsetUpdatedAt(Timestamp.valueOf(LocalDateTime.now()));
        return targetPartitionInfo;
    }

    /**
     * Retrieves the current status of the target consumer.
     * 
     * The status indicates whether the consumer is running normally, has failed,
     * or has not been started yet. If the consumer is in a failed state, the
     * status will include error details and stack trace information.
     *
     * @return ConsumerStatus containing the current state and any error information
     */
    public ConsumerStatus getTargetConsumerStatus() {
        return targetConsumerStatus;
    }

    /**
     * Manually restarts the target consumer if it is in a failed state.
     * 
     * This method creates a new Kafka consumer instance with the original configuration
     * and restarts the consumer polling loop. The restart only occurs if the current
     * consumer status is FAILED, preventing unnecessary restarts of healthy consumers.
     */
    @Async("targetTaskExecutor")
    public void restartTargetConsumer() {
        if (targetConsumerStatus.getStatus() == Status.FAILED) {
            log.info("mm2-lag-exporter::Restarting Target consumer");
            targetConsumer = new KafkaConsumer<>(targetConsumerProperties);
            runTargetConsumer();
        }
    }

    /**
     * Scheduled method that automatically restarts failed target consumers if enabled.
     * 
     * This method runs at regular intervals (default: every 60 seconds) and checks if
     * the target consumer has failed. If auto-restart is enabled in the configuration
     * and the consumer status is FAILED, it will automatically attempt to restart
     * the consumer without manual intervention.
     * 
     * Auto-restart is disabled by default and can be enabled via the
     * 'auto.restart.onfailure.enabled' configuration property.
     */
    @Async("targetTaskExecutor")
    @Scheduled(fixedRateString = Constants.CONSUMER_RESTART_FREQUENCY, initialDelayString = Constants.SCHEDULER_INITIAL_DELAY)
    public void schedulerConsumerRestartOnFailure() {
        if (targetConsumerStatus.getStatus() == Status.FAILED && connectorConfig.isAutoRestartConsumerEnabled()) {
            log.info("mm2-lag-exporter::Restarting Failed target consumer from scheduler");
            restartTargetConsumer();
        }
    }
}
