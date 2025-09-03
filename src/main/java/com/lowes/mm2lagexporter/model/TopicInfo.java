package com.lowes.mm2lagexporter.model;


import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.util.Map;

/**
 * Data model representing lag information for a specific topic within a connector.
 * 
 * This class contains the topic name and a map of all partitions for the topic,
 * with each partition containing detailed offset and lag information. Topics are
 * divided into partitions for parallel processing, and each partition maintains
 * independent offset tracking and lag calculation.
 */
@NoArgsConstructor
@AllArgsConstructor
@Getter
@Setter
public class TopicInfo {
    private String topicName;
    private Map<Integer, PartitionOffsetInfo> partitions;
}
