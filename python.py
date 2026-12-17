"""Incrementally stream SQL rows to Azure Storage as Parquet files."""

import re
from pyspark.sql import SparkSession
from pyspark.sql.functions import max as spark_max


def widget(name: str, default: str) -> str:
    dbutils.widgets.text(name, default)
    return dbutils.widgets.get(name)


def secret(scope: str, key: str) -> str:
    return dbutils.secrets.get(scope=scope, key=key)


def jdbc_url() -> str:
    return (
        "jdbc:sqlserver://{server}:1433;database={database}"
        ";encrypt=true;trustServerCertificate=false"
        ";hostNameInCertificate=*.database.windows.net"
    ).format(
        server=widget("SQL_SERVER", ""),
        database=widget("SQL_DATABASE", ""),
    )


def safe_identifier(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_.]*", value):
        raise ValueError("Invalid SQL table or cursor column name")
    return value


def read_offset(path: str) -> int:
    try:
        text = dbutils.fs.head(path, 100).strip()
        return int(text) if text else 0
    except Exception:
        return 0


def write_offset(path: str, value: int) -> None:
    dbutils.fs.put(path, str(value), overwrite=True)


def jdbc_options(table: str, offset: int) -> dict:
    scope = widget("SECRET_SCOPE", "")
    return {
        "url": jdbc_url(),
        "dbtable": "(SELECT * FROM {} WHERE {} > {}) "
        "AS streamed_rows".format(table, cursor_column, offset),
        "user": secret(scope, widget("SQL_USER_SECRET", "sql-user")),
        "password": secret(scope, widget("SQL_PASSWORD_SECRET", "sql-password")),
        "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
        "fetchsize": "5000",
    }


def process_batch(spark_df, _batch_id: int) -> None:
    rows = spark_df.count()
    if rows == 0:
        return

    new_offset = spark_df.agg(spark_max(cursor_column)).first()[0]
    spark_df.write.format("parquet").mode("append").save(output_path)
    write_offset(offset_path, int(new_offset))
    print("Wrote {} rows; offset={}".format(rows, new_offset))


spark = SparkSession.builder.appName("SQL-to-Parquet-Streaming").getOrCreate()
table = safe_identifier(widget("SQL_TABLE", "dbo.Events"))
cursor_column = safe_identifier(widget("CURSOR_COLUMN", "Id"))
output_path = widget("PARQUET_OUTPUT", "abfss://container@account.dfs.core.windows.net/data")
offset_path = widget("OFFSET_PATH", "dbfs:/streams/sql-events-offset.txt")

trigger_seconds = int(widget("POLL_SECONDS", "5"))
initial_offset = read_offset(offset_path)

tick = spark.readStream.format("rate").option("rowsPerSecond", 1).load()
tick.writeStream \
    .foreachBatch(lambda df, batch_id: process_batch(
        spark.read.format("jdbc").options(
            **jdbc_options(table, read_offset(offset_path))
        ).load(), batch_id
    )) \
    .option("checkpointLocation", widget(
        "CHECKPOINT_PATH",
        "abfss://container@account.dfs.core.windows.net/checkpoints/sql-events",
    )) \
    .trigger(processingTime="{} seconds".format(trigger_seconds)) \
    .start() \
    .awaitTermination()