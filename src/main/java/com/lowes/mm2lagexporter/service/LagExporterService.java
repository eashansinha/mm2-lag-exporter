package com.lowes.mm2lagexporter.service;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.lowes.mm2lagexporter.config.ConnectorConfig;
import com.lowes.mm2lagexporter.exception.MMLagExporterException;
import com.lowes.mm2lagexporter.model.ConnectorInfo;
import com.lowes.mm2lagexporter.model.MM2LagInfo;
import com.lowes.mm2lagexporter.model.TopicInfo;
import com.lowes.mm2lagexporter.utils.Constants;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.http.HttpStatus;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.util.CollectionUtils;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * Service responsible for calculating MirrorMaker 2 lag information and exposing Prometheus metrics.
 * 
 * This service acts as the central component for lag calculation by combining offset data
 * from both source and target consumers. It provides lag information to REST API endpoints
 * and continuously updates Prometheus metrics through scheduled operations.
 * 
 * Key responsibilities:
 * - Calculate lag by comparing source log-end offsets with MM2 current offsets
 * - Expose lag data through REST API endpoints
 * - Register and update Prometheus gauge metrics for monitoring
 * - Filter lag information by specific topics when requested
 */
@Service
public class LagExporterService {
    private final MM2LagInfo mM2LagInfo;
    private final ConnectorConfig connectorConfig;
    private final MeterRegistry meterRegistry;
    private final Map<String, AtomicLong> logEndOffset;
    private final Map<String, AtomicLong> mmOffset;

    /**
     * Constructs a new LagExporterService with required dependencies for lag calculation and metrics.
     *
     * @param mM2LagInfo shared data structure containing current lag information from consumers
     * @param connectorConfig configuration containing connector and topic mappings
     * @param meterRegistry Micrometer registry for registering Prometheus metrics
     */
    public LagExporterService(MM2LagInfo mM2LagInfo,
                              ConnectorConfig connectorConfig,
                              MeterRegistry meterRegistry) {
        this.mM2LagInfo = mM2LagInfo;
        this.connectorConfig = connectorConfig;
        this.meterRegistry = meterRegistry;
        logEndOffset = new HashMap<>();
        mmOffset = new HashMap<>();
    }

    /**
     * Retrieves the complete MirrorMaker 2 lag information for all configured connectors and topics.
     * 
     * This method returns the current state of lag data that has been populated by the
     * source and target consumer services. The data includes log-end offsets, MM2 current
     * offsets, calculated lag values, and cluster information.
     *
     * @return MM2LagInfo containing complete lag information for all connectors and topics
     */
    public MM2LagInfo getCurrentLagInfo() {
        return mM2LagInfo;
    }

    /**
     * Retrieves MirrorMaker 2 lag information filtered for a specific topic.
     * 
     * This method validates that the requested topic exists in the current lag data
     * and returns a filtered MM2LagInfo containing only the lag information for the
     * specified topic across all connectors that replicate it.
     *
     * @param topicName the name of the topic to retrieve lag information for
     * @return MM2LagInfo containing lag information filtered for the specified topic
     * @throws MMLagExporterException if the topic does not exist in any mirroring direction
     *                                or if no lag data is currently available
     */
    public MM2LagInfo getTopicLagInfo(String topicName) throws MMLagExporterException {

        // JVM cache is exist validation
        if (mM2LagInfo == null || mM2LagInfo.getConnector().size() == 0) {
            throw new MMLagExporterException(Constants.ERROR_MIRRORING_NOT_EXIST, HttpStatus.BAD_REQUEST);
        }

        // Validate / filter the topic exist and get topic directions details from mirroring directions
        Map<String, ConnectorInfo> connectorInfo = mM2LagInfo.getConnector().entrySet().stream()
                .filter(e -> !CollectionUtils.isEmpty(e.getValue().getTopics()) && e.getValue().getTopics().containsKey(topicName))
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

        if (CollectionUtils.isEmpty(connectorInfo)) {
            // Exception as topic not exit in mirroring direction
            throw new MMLagExporterException(Constants.ERROR_TOPIC_NOT_EXIST, HttpStatus.BAD_REQUEST);
        }

        // filter topic details for directions
        connectorInfo.entrySet().stream().forEach(cont -> {
            Map<String, TopicInfo> topicInfo = cont.getValue().getTopics().entrySet().stream()
                    .filter(e -> e.getValue() != null && e.getValue().getTopicName().equals(topicName))
                    .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
            cont.getValue().setTopics(topicInfo);
        });

        // Build response with direction and topic details
        MM2LagInfo topicLagInfo = new MM2LagInfo();
        topicLagInfo.setName(mM2LagInfo.getName());
        topicLagInfo.setSourceClusterAlias(mM2LagInfo.getSourceClusterAlias());
        topicLagInfo.setSourceClusterBrokerUrl(mM2LagInfo.getSourceClusterBrokerUrl());
        topicLagInfo.setTargetClusterAlias(mM2LagInfo.getTargetClusterAlias());
        topicLagInfo.setTargetClusterBrokerUrl(mM2LagInfo.getTargetClusterBrokerUrl());
        topicLagInfo.setConnector(connectorInfo);

        return topicLagInfo;
    }

    /**
     * Updates Prometheus metrics with the latest log-end offset and MM2 offset values.
     * 
     * This method iterates through all configured connectors and topics, registering
     * Prometheus gauge metrics if they don't exist, and updating them with current
     * offset values. Two metrics are maintained:
     * - mirrormaker_source_topics_logendoffset: Latest offset in source topics
     * - mirrormaker_currentoffset: Current MM2 committed offset
     * 
     * This method is called by the scheduler to ensure metrics are continuously updated.
     */
    private void getCurrentLagForMetrics() {
        List<String> topicsList;

        for (Map.Entry<String, List<String>> connectors : connectorConfig.getConnectors().entrySet()) {
            String connector = connectors.getKey();
            topicsList = connectors.getValue();

            // Validate the topic exist or not
            Preconditions.checkState(!Strings.isNullOrEmpty(topicsList.toString()), "Topic Name is Empty or Null");
            ConnectorInfo connectorInfo;
            if (mM2LagInfo.getConnector() != null) {
                connectorInfo = mM2LagInfo.getConnector().get(connector);
                if (connectorInfo != null) {
                    updateConnectorLagMetrics(connector, connectorInfo);
                }
            }
        }
    }

    /**
     * Updates Prometheus metrics for all topics within a specific connector.
     * 
     * @param connector the name of the MM2 connector
     * @param connectorInfo the connector information containing topic and partition data
     */
    private void updateConnectorLagMetrics(String connector, ConnectorInfo connectorInfo) {
        for (String topic : connectorInfo.getTopics().keySet()) {
            if (connectorInfo.getTopics().get(topic).getPartitions() != null) {
                updateTopicPartitionLagMetrics(connector, connectorInfo, topic);
            }
        }
    }

    /**
     * Updates Prometheus metrics for all partitions within a specific topic.
     * 
     * For each partition, this method:
     * 1. Creates a unique key for metric identification
     * 2. Registers Prometheus gauge metrics if they don't exist (one-time setup)
     * 3. Updates the metric values with current offset data
     * 
     * Two metrics are maintained per partition:
     * - Log-end offset from source cluster (latest available data)
     * - MM2 current offset from target cluster (last replicated position)
     *
     * @param connector the name of the MM2 connector
     * @param connectorInfo the connector information containing partition data
     * @param topic the topic name being processed
     */
    private void updateTopicPartitionLagMetrics(String connector, ConnectorInfo connectorInfo, String topic) {
        String keyString;
        Set<Integer> partitions = connectorInfo.getTopics().get(topic).getPartitions().keySet();
        for (Integer partition : partitions) {
            keyString = String.format("[connector-%s,topic-%s,partition-%s]", connector, topic, partition);
            if (!logEndOffset.containsKey(keyString)) {
                logEndOffset.put(keyString, new AtomicLong(0));

                Gauge.builder(Constants.LOGENDOFFSET_METRICS_NAME, logEndOffset.get(keyString), Number::doubleValue)
                        .tag(Constants.CONNECTOR, connectorInfo.getConnectorName())
                        .tag(Constants.SOURCE_CLUSTER, mM2LagInfo.getSourceClusterAlias())
                        .tag(Constants.TARGET_CLUSTER, mM2LagInfo.getTargetClusterAlias())
                        .tag(Constants.TOPIC, topic)
                        .tag(Constants.PARTITION, String.valueOf(partition))
                        .description(Constants.LOGENDOFFSET_METRICS_DOC)
                        .register(meterRegistry);

                mmOffset.put(keyString, new AtomicLong(0));

                Gauge.builder(Constants.MMOFFSET_METRICS_NAME, mmOffset.get(keyString), Number::doubleValue)
                        .tag(Constants.CONNECTOR, connectorInfo.getConnectorName())
                        .tag(Constants.SOURCE_CLUSTER, mM2LagInfo.getSourceClusterAlias())
                        .tag(Constants.TARGET_CLUSTER, mM2LagInfo.getTargetClusterAlias())
                        .tag(Constants.TOPIC, topic)
                        .tag(Constants.PARTITION, String.valueOf(partition))
                        .description(Constants.MMOFFSET_METRICS_DOC)
                        .register(meterRegistry);
            }
            logEndOffset.get(keyString).set(connectorInfo.getTopics().get(topic).getPartitions().get(partition).getLogEndOffset());
            mmOffset.get(keyString).set(connectorInfo.getTopics().get(topic).getPartitions().get(partition).getMmOffset());
        }
    }

    /**
     * Scheduled method that updates Prometheus metrics with current lag information.
     * 
     * This method runs at fixed intervals (default: every 1 second) with an initial
     * delay (default: 20 seconds) to allow consumer services to populate initial data.
     * It ensures that Prometheus metrics are continuously updated with the latest
     * offset values for monitoring and alerting purposes.
     */
    @Scheduled(fixedRateString = Constants.SCHEDULER_FREQUENCY, initialDelayString = Constants.SCHEDULER_INITIAL_DELAY)
    public void getLagForMetrics() {
        getCurrentLagForMetrics();
    }
}
