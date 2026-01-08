package org.cdaps.greenplum;

import org.apache.flink.core.io.SimpleVersionedSerializer;
import java.io.IOException;
import java.sql.Timestamp;
import java.text.SimpleDateFormat;

public class JdbcSplitSerializer implements SimpleVersionedSerializer<JdbcSplit> {
    private static final SimpleDateFormat FORMAT = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS");

    @Override
    public int getVersion() {
        return 2;
    }

    @Override
    public byte[] serialize(JdbcSplit split) throws IOException {
        String s = split.splitId() + "|" + FORMAT.format(split.getOffsetTimestamp()) + "|" +
                split.getOffsetId() + "|" + split.getReaderId();
        return s.getBytes();
    }

    @Override
    public JdbcSplit deserialize(int version, byte[] bytes) throws IOException {
        String s = new String(bytes);
        String[] p = s.split("\\|");
        try {
            Timestamp ts = new Timestamp(FORMAT.parse(p[1]).getTime());
            long offsetId = Long.parseLong(p[2]);
            int readerId = Integer.parseInt(p[3]);
            return new JdbcSplit(p[0], ts, offsetId, readerId);
        } catch (Exception e) {
            throw new IOException("Failed to deserialize JdbcSplit: " + s, e);
        }
    }
}
