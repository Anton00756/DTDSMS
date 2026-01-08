package org.cdaps.greenplum;

import org.apache.flink.api.connector.source.*;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class JdbcSplitEnumerator implements SplitEnumerator<JdbcSplit, JdbcEnumeratorState> {

    private SplitEnumeratorContext<JdbcSplit> context;
    private JdbcSourceConfig config;

    public JdbcSplitEnumerator(SplitEnumeratorContext<JdbcSplit> context, JdbcSourceConfig config){
        this.context = context;
        this.config = config;
    }

    @Override
    public void start(){}

    @Override
    public void handleSplitRequest(int subtaskId, String hostname){ }

    @Override
    public void addReader(int subtaskId){
        Timestamp initialOffsetTs = Timestamp.valueOf("1970-01-01 00:00:00");
        long initialOffsetId = 0L;
        JdbcSplit split = new JdbcSplit("split-" + subtaskId, initialOffsetTs, initialOffsetId, subtaskId);
        Map<Integer, List<JdbcSplit>> assignment = new HashMap<>();
        assignment.put(subtaskId, List.of(split));
        context.assignSplits(new SplitsAssignment<>(assignment));
    }

    @Override
    public void addSplitsBack(List<JdbcSplit> splits, int subtaskId){
        Map<Integer, List<JdbcSplit>> assignment = new HashMap<>();
        for (JdbcSplit split : splits) {
            assignment.computeIfAbsent(split.getReaderId(), k -> new ArrayList<>()).add(split);
        }
        context.assignSplits(new SplitsAssignment<>(assignment));
    }

    @Override
    public JdbcEnumeratorState snapshotState(long checkpointId){ return new JdbcEnumeratorState(); }

    @Override
    public void close(){ }
}
