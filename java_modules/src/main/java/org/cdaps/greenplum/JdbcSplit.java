package org.cdaps.greenplum;

import org.apache.flink.api.connector.source.SourceSplit;
import java.sql.Timestamp;

public class JdbcSplit implements SourceSplit {
    private final String splitId;
    private Timestamp offsetTimestamp;
    private long offsetId;
    private final int readerId;

    public JdbcSplit(String splitId, Timestamp offsetTimestamp, long offsetId, int readerId) {
        this.splitId = splitId;
        this.offsetTimestamp = offsetTimestamp;
        this.offsetId = offsetId;
        this.readerId = readerId;
    }

    @Override
    public String splitId() {
        return splitId;
    }

    public Timestamp getOffsetTimestamp() {
        return offsetTimestamp;
    }

    public long getOffsetId() {
        return offsetId;
    }

    public void setOffset(Timestamp offsetTimestamp, long offsetId) {
        this.offsetTimestamp = offsetTimestamp;
        this.offsetId = offsetId;
    }

    public int getReaderId() {
        return readerId;
    }
}
