package org.cdaps.greenplum;

import org.apache.flink.api.connector.source.*;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.types.Row;

public class JdbcSource implements Source<Row, JdbcSplit, JdbcEnumeratorState> {
    private JdbcSourceConfig config;

    public JdbcSource(JdbcSourceConfig config){
        this.config = config;
    }

    @Override
    public Boundedness getBoundedness(){ return Boundedness.CONTINUOUS_UNBOUNDED; }

    @Override
    public SourceReader<Row, JdbcSplit> createReader(SourceReaderContext context){
        return new JdbcSourceReader(context, config);
    }

    @Override
    public SplitEnumerator<JdbcSplit, JdbcEnumeratorState> createEnumerator(SplitEnumeratorContext<JdbcSplit> context){
        return new JdbcSplitEnumerator(context, config);
    }

    @Override
    public SplitEnumerator<JdbcSplit, JdbcEnumeratorState> restoreEnumerator(SplitEnumeratorContext<JdbcSplit> context, JdbcEnumeratorState state){
        return new JdbcSplitEnumerator(context, config);
    }

    @Override
    public SimpleVersionedSerializer<JdbcSplit> getSplitSerializer(){
        return new JdbcSplitSerializer();
    }

    @Override
    public SimpleVersionedSerializer<JdbcEnumeratorState> getEnumeratorCheckpointSerializer(){
        return new JdbcEnumeratorStateSerializer();
    }
}
