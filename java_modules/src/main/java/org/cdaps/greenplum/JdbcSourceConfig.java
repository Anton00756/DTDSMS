package org.cdaps.greenplum;

import java.io.Serializable;
import java.util.Arrays;

public class JdbcSourceConfig implements Serializable {

    public String jdbcUrl;
    public String user;
    public String password;
    public String table;
    public String[] columns;
    public String idColumn;
    public String offsetColumn;

    public JdbcSourceConfig(String jdbcUrl, String user, String password, String table, String[] columns,
                            String idColumn, String offsetColumn){
        this.jdbcUrl = jdbcUrl;
        this.user = user;
        this.password = password;
        this.table = table;
        this.columns = columns;
        this.idColumn = idColumn;
        this.offsetColumn = offsetColumn;
    }
}