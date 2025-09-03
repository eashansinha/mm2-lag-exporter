package com.lowes.mm2lagexporter.model;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.sql.Timestamp;


/**
 * Data model representing offset information and calculated lag for a single topic partition.
 * 
 * This class tracks both the source cluster log-end offset and the MM2 current offset
 * for a partition, automatically calculating the replication lag when either offset
 * is updated. The lag represents the number of messages that MM2 is behind the source.
 * 
 * Key fields:
 * - logEndOffset: Latest offset available in the source cluster partition
 * - mmOffset: Current offset committed by MM2 for this partition
 * - lag: Calculated difference (logEndOffset - mmOffset) representing replication lag
 */
@NoArgsConstructor
@AllArgsConstructor
@Getter
@Setter
public class PartitionOffsetInfo {
    private String topicName;
    private int partition;
    private long logEndOffset;
    private Timestamp logEndOffsetUpdatedAt;
    private long mmOffset;
    private Timestamp mmOffsetUpdatedAt;
    private long lag;

    /**
     * Sets the log-end offset from the source cluster and recalculates lag.
     * 
     * The log-end offset represents the offset of the next message that would be
     * written to the partition in the source cluster, indicating the latest available data.
     * When this value is updated, the lag is automatically recalculated as the difference
     * between the source log-end offset and the current MM2 offset.
     *
     * @param logEndOffset the latest offset available in the source cluster partition
     */
    public void setLogEndOffset(long logEndOffset) {
        this.logEndOffset = logEndOffset;
        if (this.logEndOffset - this.mmOffset >= 0) {
            this.lag = this.logEndOffset - this.mmOffset;
        }
    }

    /**
     * Sets the MM2 committed offset and recalculates lag.
     * 
     * The MM2 offset represents the last offset that MM2 has successfully committed
     * for this partition. This value is incremented by 1 because MM2 stores the offset
     * of the last consumed message, but lag calculation requires the offset of the next
     * message to be consumed (consistent with Kafka's consumer lag calculation).
     * 
     * When this value is updated, the lag is automatically recalculated as the difference
     * between the source log-end offset and the adjusted MM2 offset.
     *
     * @param mmOffset the last offset committed by MM2 for this partition
     */
    public void setMmOffset(long mmOffset) {
        this.mmOffset = mmOffset + 1;
        if (this.logEndOffset - this.mmOffset >= 0) {
            this.lag = this.logEndOffset - this.mmOffset;
        }
    }
}
