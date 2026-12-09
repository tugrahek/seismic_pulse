"""SparkSession shared by live and bounded runs. Driver memory and JVM options are set by the launcher script
(spark-submit), because they cannot be changed after the driver JVM has started."""
from pyspark.sql import SparkSession


def build_spark(app_name: str, extra_conf: dict = None) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.sql.avro.compression.codec", "deflate")  # fastavro (course scorer) reads deflate without extra packages
        .config("spark.sql.catalogImplementation", "in-memory")  # Hive declares the tables; Spark never talks to the metastore
        .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
        .config("spark.hadoop.dfs.replication", "1")  # one DataNode; the client default of 3 leaves every block under-replicated
        .config("spark.sql.streaming.numRecentProgressUpdates", "1000")
        .config("spark.ui.enabled", "false")
        .config("spark.local.dir", "/tmp/spark-local")
    )
    for k, v in (extra_conf or {}).items():  # last, so that a job can override the defaults above
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
