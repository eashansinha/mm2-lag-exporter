package com.lowes.mm2lagexporter.model;


import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * Root data model containing complete MirrorMaker 2 lag information for all connectors and topics.
 * 
 * This class serves as the primary data structure returned by REST API endpoints and
 * shared between consumer services. It contains cluster information, connector details,
 * and hierarchical lag data organized by connector, topic, and partition.
 * 
 * The structure represents:
 * - Cluster connectivity information (source and target broker URLs and aliases)
 * - Map of connectors, each containing topics and their partition-level lag details
 * - Complete lag calculation results including offsets and calculated lag values
 */
@NoArgsConstructor
@AllArgsConstructor
@Getter
@Setter
@Component
public class MM2LagInfo {
    private String name;
    private String sourceClusterBrokerUrl;
    private String targetClusterBrokerUrl;
    private String sourceClusterAlias;
    private String targetClusterAlias;
    private Map<String, ConnectorInfo> connector;
}
