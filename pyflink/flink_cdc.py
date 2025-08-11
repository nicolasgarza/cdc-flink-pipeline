import os
from dotenv import load_dotenv
from pyflink.table import EnvironmentSettings, TableEnvironment


class PythonCDC:

    def __init__(self) -> None:
        load_dotenv('../.env')

        self.t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
        self.t_env.get_config().set("parallelism.default", "1")

    def execute(self) -> None:
        my_source_ddl = f"""
            create table orders (
                order_id BIGINT,
                user_id INT NOT NULL,
                amount DECIMAL(15, 2) NOT NULL,
                currency VARCHAR(32) NOT NULL,
                country VARCHAR(100),
                status VARCHAR(100) NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                op_ts TIMESTAMP_LTZ(3) METADATA FROM 'op_ts' VIRTUAL,
                op_type STRING METADATA FROM 'op_type' VIRTUAL,
            ) with (
                'connector' = 'postgres-cdc',
                'hostname' = '{os.environ.get("HOST_MACHINE")}',
                'port' = '{os.environ.get("DB_PORT")}',
                'username' = '{os.environ.get("DB_USERNAME")}',
                'password' = '{os.environ.get("DB_PASSWORD")}',
                'database-name' = '{os.environ.get("DB_DATABASE")}',
                'schema-name' = 'public',
                'table-name' = 'orders',
                'slot.name' = 'flink',
                'decoding.plugin.name' = 'wal2json',
                'scan.incremental.snapshot.enabled' = 'true',
                'changelog-mode' = 'upsert'
            )
        """

        my_sink_ddl = f"""
            create table orders (
                order_id BIGINT NOT NULL,
                user_id BIGINT NOT NULL,
                amount DECIMAL(15, 2) NOT NULL,
                currency VARCHAR(100) NOT NULL,
                country VARCHAR(100),
                op_ts TIMESTAMP_LTZ(3),
                op_type STRING,
                event_date STRING as DATE_FORMAT(op_ts, 'yyyy-MM-dd'),
                created_at TIMESTAMP,
                PRIMARY KEY (order_id, op_ts) NOT ENFORCED,
            )
            PARTITIONED BY (event_date)
            with (
                'connector' = 'hudi',
                'path' = '{os.environ.get("HUDI_OUTPUT_PATH")}',
                'hoodie.datasource.write.table.name' = 'orders_sink',
                'table.type' = 'COPY_ON_WRITE',
                'hoodie.datasource.write.partitionpath.field' = 'event_date',
                'hoodie.datasource.write.recordkey.field' = 'order_id,op_ts',
                'hoodie.keygen.type' = 'COMPLEX',
                'hoodie.table.precombine.field' = 'op_ts',
                'write.operation' = 'upsert',
                'hoodie.insert.shuffle.parallelism' = '4',
                'hoodie.upsert.shuffle.parallelism' = '4',
                'hoodie.parquet.max.file.size' = '134217728',
            )
        """
