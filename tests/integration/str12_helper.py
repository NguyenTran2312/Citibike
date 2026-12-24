"""spark-submit helper for tests/integration/test_spark_recovery.py.

    str12_helper.py stats <bronze_table> <silver_table>   -> STR12_RESULT {...}
    str12_helper.py batches <checkpoint_dir>               -> STR12_RESULT {"offsets": [...], "commits": [...]}
    str12_helper.py rm <path>                              -> STR12_RESULT {"deleted": bool}
    str12_helper.py expire <table>                         -> expire all but the current snapshot
    str12_helper.py compact <table>                        -> rewrite every data file (new snapshot, same rows)
    str12_helper.py snapshot-ids <table>                   -> {"current": id, "ids": [every snapshot id]}
    str12_helper.py drop <table> [<table> ...]             -> DROP TABLE ... PURGE
"""
import json
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def emit(result) -> None:
    print("STR12_RESULT " + json.dumps(result, sort_keys=True, default=str), flush=True)


def snapshots(spark: SparkSession, table: str) -> int:
    # The REST catalog fixture rejects <table>.snapshots, so ask Iceberg directly.
    return spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
        spark._jsparkSession, table).history().size()


def table_stats(spark: SparkSession, table: str, bronze: bool):
    if not spark.catalog.tableExists(table):
        return None
    df = spark.table(table)
    result = {"rows": df.count(), "snapshots": snapshots(spark, table)}
    if bronze:
        result["per_partition"] = {
            str(r.kafka_partition): r.n
            for r in df.groupBy("kafka_partition").agg(F.count(F.lit(1)).alias("n")).collect()}
        # Same message identity as the Bronze sink and the DQ check.
        result["duplicate_offsets"] = (df.groupBy("kafka_topic", "kafka_partition", "kafka_offset",
                                                  "kafka_timestamp")
                                       .count().filter("count > 1").count())
    else:
        result["distinct_keys"] = df.select("station_id", "poll_id").distinct().count()
    return result


def list_batches(spark: SparkSession, directory: str, sub: str):
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(f"{directory.rstrip('/')}/{sub}")
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(path):
        return []
    names = [status.getPath().getName() for status in fs.listStatus(path)]
    return sorted(int(n) for n in names if n.isdigit())


def checkpoint_capture(spark, directory):
    """Retain query identity and actual checkpoint-managed source offsets/commits."""
    jvm = spark._jvm

    def read(relative):
        path = jvm.org.apache.hadoop.fs.Path(f"{directory.rstrip('/')}/{relative}")
        fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
        if not fs.exists(path):
            return None
        scanner = jvm.java.util.Scanner(fs.open(path), "UTF-8").useDelimiter("\\A")
        try:
            return scanner.next() if scanner.hasNext() else ""
        finally:
            scanner.close()

    result = {"path": directory, "metadata": read("metadata")}
    for sub in ("offsets", "commits"):
        batches = list_batches(spark, directory, sub)
        result[sub] = batches
        result[f"last_{sub}"] = read(f"{sub}/{batches[-1]}") if batches else None
        result[sub + "_entries"] = {str(batch): read(f"{sub}/{batch}") for batch in batches}
    return result


def capture(spark, request):
    result = {"tables": {}, "checkpoints": {}}
    for table in request.get("tables", []):
        if not spark.catalog.tableExists(table):
            result["tables"][table] = None
            continue
        iceberg = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
            spark._jsparkSession, table)
        result["tables"][table] = {
            "current_snapshot_id": iceberg.currentSnapshot().snapshotId() if iceberg.currentSnapshot() else None,
            "rows": [r.asDict(recursive=True) for r in spark.table(table).collect()],
            "snapshots": [{"id": s.snapshotId(), "parent": s.parentId(),
                           "timestamp_ms": s.timestampMillis(), "operation": s.operation()}
                          for s in iceberg.snapshots()],
        }
    for directory in request.get("checkpoints", []):
        result["checkpoints"][directory] = checkpoint_capture(spark, directory)
    return result


def main() -> None:
    action, *args = sys.argv[1:]
    spark = SparkSession.builder.appName(f"str12-{action}").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    if action == "capture":
        emit(capture(spark, json.loads(args[0])))
    elif action == "checkpoint":
        emit(checkpoint_capture(spark, args[0]))
    elif action == "stats":
        emit({"bronze": table_stats(spark, args[0], bronze=True),
              "silver": table_stats(spark, args[1], bronze=False)})
    elif action == "batches":
        emit({"offsets": list_batches(spark, args[0], "offsets"),
              "commits": list_batches(spark, args[0], "commits")})
    elif action == "rm":
        path = spark._jvm.org.apache.hadoop.fs.Path(args[0])
        emit({"deleted": path.getFileSystem(spark._jsc.hadoopConfiguration()).delete(path, True)})
    elif action == "expire":
        catalog, name = args[0].split(".", 1)
        # CALL takes literals only; the timestamp is read in the same session time zone.
        cutoff = spark.sql("SELECT date_format(current_timestamp() + INTERVAL 1 MINUTE, "
                           "'yyyy-MM-dd HH:mm:ss')").first()[0]
        row = spark.sql(f"CALL {catalog}.system.expire_snapshots(table => '{name}', "
                        f"older_than => TIMESTAMP '{cutoff}', retain_last => 1)").first()
        emit({"deleted_manifest_lists": row["deleted_manifest_lists_count"],
              "snapshots": snapshots(spark, args[0])})
    elif action == "snapshot-ids":
        table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
            spark._jsparkSession, args[0])
        current = table.currentSnapshot()
        emit({"current": current.snapshotId() if current is not None else None,
              "ids": sorted(s.snapshotId() for s in table.snapshots())})
    elif action == "compact":
        catalog, name = args[0].split(".", 1)
        row = spark.sql(f"CALL {catalog}.system.rewrite_data_files(table => '{name}', "
                        "options => map('rewrite-all', 'true'))").first()
        emit({"rewritten": row["rewritten_data_files_count"],
              "snapshots": snapshots(spark, args[0])})
    elif action == "drop":
        for table in args:
            spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    else:
        raise SystemExit(f"unknown action {action}")


if __name__ == "__main__":
    main()
