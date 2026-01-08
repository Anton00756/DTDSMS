package org.cdaps.greenplum;

import org.apache.flink.core.io.SimpleVersionedSerializer;
import java.io.IOException;

public class JdbcEnumeratorStateSerializer implements SimpleVersionedSerializer<JdbcEnumeratorState> {

    @Override
    public int getVersion(){ return 1; }

    @Override
    public byte[] serialize(JdbcEnumeratorState state) throws IOException { return new byte[0]; }

    @Override
    public JdbcEnumeratorState deserialize(int version, byte[] serialized) throws IOException {
        return new JdbcEnumeratorState();
    }
}
