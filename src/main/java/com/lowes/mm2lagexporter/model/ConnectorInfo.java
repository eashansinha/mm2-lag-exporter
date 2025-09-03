package com.lowes.mm2lagexporter.model;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.util.Map;

/**
 * Data model representing lag information for a specific MirrorMaker 2 connector.
 * 
 * This class contains the connector name and a map of all topics that the connector
 * is configured to replicate, along with their partition-level lag details.
 * Each connector can replicate multiple topics, and each topic contains multiple
 * partitions with individual offset and lag information.
 */
@NoArgsConstructor
@AllArgsConstructor
@Getter
@Setter
public class ConnectorInfo {
    private String connectorName;
    private Map<String, TopicInfo> topics;
}
