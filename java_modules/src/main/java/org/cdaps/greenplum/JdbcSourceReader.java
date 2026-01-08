package org.cdaps.greenplum;

import org.apache.flink.api.connector.source.*;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.types.Row;

import java.sql.*;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;

public class JdbcSourceReader implements SourceReader<Row, JdbcSplit> {

    private SourceReaderContext context;
    private JdbcSourceConfig config;
    private JdbcSplit split;
    private Connection connection;

    public JdbcSourceReader(SourceReaderContext context, JdbcSourceConfig config){
        this.context = context;
        this.config = config;
    }

    @Override
    public void start(){
        try{
            connection = DriverManager.getConnection(config.jdbcUrl, config.user, config.password);
        } catch(Exception e){
            throw new RuntimeException(e);
        }
    }

    @Override
    public InputStatus pollNext(ReaderOutput<Row> output) throws Exception {
        if (split == null) {
            return InputStatus.NOTHING_AVAILABLE;
        }

        List<String> selectColumns = new ArrayList<>(Arrays.asList(config.columns));
        if (!selectColumns.contains(config.offsetColumn)) {
            selectColumns.add(config.offsetColumn);
        }
        if (!selectColumns.contains(config.idColumn)) {
            selectColumns.add(config.idColumn);
        }
        String columnList = String.join(",", selectColumns);
        String sql = "SELECT " + columnList +
                " FROM " + config.table +
                " WHERE (" + config.offsetColumn + ", " + config.idColumn + ") > (?, ?)" +
                " AND " + config.idColumn + " % ? = ?" +
                " ORDER BY " + config.offsetColumn + ", " + config.idColumn +
                " LIMIT 1000";

        PreparedStatement ps = connection.prepareStatement(sql);
        ps.setTimestamp(1, split.getOffsetTimestamp());
        ps.setLong(2, split.getOffsetId());
        ps.setInt(3, context.currentParallelism());
        ps.setInt(4, split.getReaderId());

        ResultSet rs = ps.executeQuery();

        Timestamp lastOffsetTs = split.getOffsetTimestamp();
        long lastOffsetId = split.getOffsetId();

        boolean hasRows = false;

        while (rs.next()) {
            hasRows = true;
            Row row = new Row(config.columns.length);
            for (int i = 0; i < config.columns.length; i++) {
                row.setField(i, rs.getObject(config.columns[i]));
            }
            output.collect(row);
            lastOffsetTs = rs.getTimestamp(config.offsetColumn);
            lastOffsetId = rs.getLong(config.idColumn);
        }
        split.setOffset(lastOffsetTs, lastOffsetId);

        rs.close();
        ps.close();

        return hasRows ? InputStatus.MORE_AVAILABLE : InputStatus.NOTHING_AVAILABLE;
    }

    @Override
    public List<JdbcSplit> snapshotState(long checkpointId){
        List<JdbcSplit> list = new ArrayList<>();
        list.add(split);
        return list;
    }

    @Override
    public void addSplits(List<JdbcSplit> splits){
        split = splits.get(0);
    }

    @Override
    public void notifyNoMoreSplits(){ }

    @Override
    public void close() throws Exception{
        if(connection != null){
            connection.close();
        }
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
        return CompletableFuture.completedFuture(null);
    }
}
