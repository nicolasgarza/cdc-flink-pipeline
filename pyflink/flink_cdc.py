import os
from dotenv import load_dotenv
from pyflink.table import EnvironmentSettings, TableEnvironment


class PythonCDC:

    def __init__(self) -> None:
        load_dotenv('../.env')

        t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
        t_env.get_config().set("parallelism.default", "1")

    def execute(self) -> None:
        my_source_ddl = f"""
            create table orders (
                order_id SERIAL PRIMARY KEY,
                user_id INT NOT NULL,
                amount DECIMAL(15, 2) NOT NULL,
                currency VARCHAR(100) NOT NULL,
                country VARCHAR(100) ,
                status VARCHAR(100) NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            ) with (
                'connector' = 'postgres-cdc'
                'hostname' = '{os.environ.get("HOST_MACHINE")}',
                'port' = '{os.environ.get("PROD_EXTERNAL_PORT")}',
                'username' = '{os.environ.get("PROD_USERNAME")}',
                'password' = '{os.environ.get("PROD_PASSWORD")}',
                'database-name' = '{os.environ.get("PROD_DATABASE")}',
                'schema-name' = 'public'
                'table-name' = 'orders',
                'slot.name' = 'flink',
                'decoding.plugin.name' = 'wal2json',
                'scan.incremental.snapshot.enabled' = 'true',
                'changelog-mode' = 'upsert'
            )
        """

        my_sink_ddl = f"""

        """
