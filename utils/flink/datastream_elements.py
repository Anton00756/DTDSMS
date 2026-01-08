from pyflink.common import Encoder
from pyflink.datastream.connectors import Source
from pyflink.datastream.connectors.file_system import BucketAssigner
from pyflink.java_gateway import get_gateway


class JsonEncoder(Encoder):
    def __init__(self, charset_name: str = 'UTF-8'):
        super().__init__(get_gateway().jvm.org.cdaps.JsonEncoder(charset_name))


class KeyBucketAssigner(BucketAssigner):
    def __init__(self, key: str):
        super().__init__(get_gateway().jvm.org.cdaps.KeyBucketAssigner(key))


class GreenplumSource(Source):
    def __init__(
        self, jdbc_url: str, user: str, password: str, table: str, columns: list, id_column: str, offset_column: str
    ):
        gateway = get_gateway()
        j_columns = gateway.new_array(gateway.jvm.String, len(columns))
        for i, col in enumerate(columns):
            j_columns[i] = col
        super().__init__(
            gateway.jvm.org.cdaps.greenplum.JdbcSource(
                gateway.jvm.org.cdaps.greenplum.JdbcSourceConfig(
                    jdbc_url, user, password, table, j_columns, id_column, offset_column
                )
            )
        )
