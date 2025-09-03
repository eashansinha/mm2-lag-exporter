package com.lowes.mm2lagexporter.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;

import java.util.List;
import java.util.Map;

/**
 * Configuration class for MM2 connector and cluster connectivity settings.
 * 
 * This class loads configuration properties that define:
 * - Which MM2 connectors and topics to monitor for lag calculation
 * - Source and target Kafka cluster connection details
 * - Consumer behavior settings such as auto-restart capabilities
 * 
 * The connector mappings define which topics each MM2 connector is responsible
 * for replicating, enabling the lag exporter to filter and organize lag data
 * by connector and topic combinations.
 */
@Getter
@Setter
@Configuration
public class ConnectorConfig {

    @Value("#{${connectors}}")
    private Map<String, List<String>> connectors;

    @Value("${source.cluster.bootstrap.servers}")
    private String sourceBrokerUrl;

    @Value("${source.cluster.alias}")
    private String sourceClusterAlias;

    @Value("${target.cluster.bootstrap.servers}")
    private String targetBrokerUrl;

    @Value("${target.cluster.alias}")
    private String targetClusterAlias;

    @Value("${auto.restart.onfailure.enabled:false}")
    private boolean autoRestartConsumerEnabled;

}
