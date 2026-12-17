"""Databricks batch/stream processing. Spark is supplied by the runtime."""

from __future__ import annotations

import json
import logging

from factorypulse.cdc import ledger_row, ledger_sql, parse_change
from factorypulse.events import normalize_event


def identifiers(catalog: str, schema: str) -> str:
    import re

    for part in (catalog, schema):
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", part):
            raise ValueError("catalog and schema must be simple SQL identifiers")
    return f"`{catalog}`.`{schema}`"


def bronze_batch(spark, input_path: str, namespace: str):
    """Use content hashes for replayable file records; retain malformed JSON."""
    from pyspark.sql import functions as F

    rows = (
        spark.read.text(input_path)
        .select(
            F.col("value").alias("raw_value"), F.col("_metadata.file_path").alias("source_file")
        )
        .withColumn("record_id", F.sha2(F.concat_ws("|", "source_file", "raw_value"), 256))
        .withColumn("ingested_at", F.current_timestamp())
    )
    name = f"{namespace}.bronze_raw"
    rows.write.format("delta").mode("overwrite").saveAsTable(name)
    return name


def bronze_stream(
    spark,
    bootstrap: str,
    subscribe: str,
    checkpoint: str,
    namespace: str,
    *,
    security: dict,
    available_now: bool = False,
):
    """Kafka source requires supported compute, connector and network access."""
    from pyspark.sql import functions as F

    if not all(x.strip() for x in (bootstrap, subscribe, checkpoint)):
        raise ValueError("Kafka bootstrap, topic pattern and checkpoint are required")
    if security.get("kafka.security.protocol") not in ("SASL_SSL", "PLAINTEXT"):
        raise ValueError("Explicit Kafka security settings required")
    frame = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .options(**security)
        .option("failOnDataLoss", "true")
        .option("subscribePattern", subscribe)
        .option("startingOffsets", "earliest")
        .load()
        .select(
            F.col("key").cast("string").alias("raw_key"),
            F.col("value").cast("string").alias("raw_value"),
            "topic",
            "partition",
            "offset",
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .withColumn("ingested_at", F.current_timestamp())
    )
    writer = (
        frame.writeStream.format("delta")
        .option("checkpointLocation", checkpoint)
        .outputMode("append")
    )
    return configure_stream_trigger(writer, available_now).toTable(f"{namespace}.bronze_kafka")


def configure_stream_trigger(writer, available_now: bool):
    """Use a bounded incremental trigger for serverless jobs when requested."""
    return writer.trigger(availableNow=True) if available_now else writer


def silver_batch(spark, namespace: str):
    """Validate file events. Output is rebuilt deterministically on each batch run."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    schema = T.StructType(
        [
            T.StructField("error", T.StringType()),
            T.StructField("canonical", T.StringType()),
            T.StructField("event_id", T.StringType()),
            T.StructField("event_type", T.StringType()),
            T.StructField("event_timestamp", T.StringType()),
            T.StructField("payload", T.StringType()),
        ]
    )

    @F.udf(schema)
    def parse(raw):
        try:
            event = normalize_event(json.loads(raw))
            return (
                None,
                json.dumps(event, sort_keys=True, separators=(",", ":")),
                event["event_id"],
                event["event_type"],
                event["event_timestamp"],
                json.dumps(event["payload"], sort_keys=True, separators=(",", ":")),
            )
        except (ValueError, TypeError) as exc:
            return (str(exc), None, None, None, None, None)

    parsed = spark.table(f"{namespace}.bronze_raw").withColumn("parsed", parse("raw_value"))
    conflicts = (
        parsed.filter("parsed.error IS NULL")
        .groupBy("parsed.event_id")
        .agg(F.countDistinct("parsed.canonical").alias("variants"))
        .filter("variants > 1")
        .select(F.col("event_id").alias("conflict_id"))
    )
    parsed = parsed.join(conflicts, parsed.parsed.event_id == conflicts.conflict_id, "left")
    invalid = parsed.filter("parsed.error IS NOT NULL OR conflict_id IS NOT NULL")
    (
        invalid.select(
            "record_id",
            "raw_value",
            F.coalesce("parsed.error", F.lit("conflicting event_id")).alias("error"),
        )
        .write.format("delta")
        .mode("overwrite")
        .saveAsTable(f"{namespace}.silver_quarantine")
    )
    valid = (
        parsed.filter("parsed.error IS NULL AND conflict_id IS NULL")
        .select("parsed.*")
        .drop("error", "canonical")
        .dropDuplicates(["event_id"])
        .withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
    )
    valid.write.format("delta").mode("overwrite").saveAsTable(f"{namespace}.silver_events")


def gold_batch(spark, namespace: str, streaming: bool = False):
    """Rebuild daily, machine, shift and order event aggregates."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    source = "silver_stream_events" if streaming else "silver_events"
    suffix = "_stream" if streaming else ""
    events = spark.table(f"{namespace}.{source}")
    metrics = (
        events.groupBy(F.to_date("event_timestamp").alias("event_date"))
        .agg(
            F.sum(
                F.when(
                    F.col("event_type") == "production_completed",
                    F.get_json_object("payload", "$.quantity").cast("long"),
                ).otherwise(0)
            ).alias("units_completed"),
            F.sum(F.when(F.col("event_type") == "quality_recorded", 1).otherwise(0)).alias(
                "quality_checks"
            ),
            F.sum(
                F.when(
                    (F.col("event_type") == "quality_recorded")
                    & (F.get_json_object("payload", "$.passed") == "false"),
                    1,
                ).otherwise(0)
            ).alias("quality_failures"),
        )
        .withColumn(
            "quality_failure_rate",
            F.when(
                F.col("quality_checks") > 0, F.col("quality_failures") / F.col("quality_checks")
            ),
        )
    )
    metrics.write.format("delta").mode("overwrite").saveAsTable(f"{namespace}.gold_daily{suffix}")
    completed = events.filter(F.col("event_type") == "production_completed").select(
        F.to_date("event_timestamp").alias("event_date"),
        F.get_json_object("payload", "$.machine_id").cast("long").alias("machine_id"),
        F.get_json_object("payload", "$.shift_id").cast("long").alias("shift_id"),
        F.get_json_object("payload", "$.quantity").cast("long").alias("quantity"),
    )
    (
        completed.groupBy("event_date", "machine_id")
        .agg(F.sum("quantity").alias("units_completed"))
        .write.format("delta")
        .mode("overwrite")
        .saveAsTable(f"{namespace}.gold_machine_daily{suffix}")
    )
    (
        completed.groupBy("event_date", "shift_id")
        .agg(F.sum("quantity").alias("units_completed"))
        .write.format("delta")
        .mode("overwrite")
        .saveAsTable(f"{namespace}.gold_shift_daily{suffix}")
    )
    order_events = events.filter(
        F.col("event_type").isin("order_created", "production_completed", "order_cancelled")
    ).select(
        F.to_date("event_timestamp").alias("event_date"),
        "event_type",
        F.get_json_object("payload", "$.order_id").cast("long").alias("order_id"),
    )
    (
        order_events.groupBy("event_date")
        .agg(
            F.countDistinct(
                F.when(F.col("event_type") == "order_created", F.col("order_id"))
            ).alias("orders_created"),
            F.countDistinct(
                F.when(F.col("event_type") == "production_completed", F.col("order_id"))
            ).alias("orders_with_completion_events"),
            F.countDistinct(
                F.when(F.col("event_type") == "order_cancelled", F.col("order_id"))
            ).alias("orders_cancelled"),
        )
        .write.format("delta")
        .mode("overwrite")
        .saveAsTable(f"{namespace}.gold_order_events_daily{suffix}")
    )
    lifecycle = events.filter(
        F.col("event_type").isin(
            "order_created", "production_started", "production_completed", "order_cancelled"
        )
    ).select(
        F.get_json_object("payload", "$.order_id").cast("long").alias("order_id"),
        "event_type",
        "event_timestamp",
    )
    ambiguous_orders = (
        lifecycle.groupBy("order_id", "event_timestamp")
        .count()
        .filter("count > 1")
        .select("order_id")
        .distinct()
    )
    order_window = Window.partitionBy("order_id").orderBy(F.col("event_timestamp").desc())
    latest = (
        lifecycle.join(ambiguous_orders, "order_id", "left_anti")
        .withColumn("rank", F.row_number().over(order_window))
        .filter("rank = 1")
        .withColumn(
            "status",
            F.when(F.col("event_type") == "order_created", "planned")
            .when(F.col("event_type") == "production_started", "running")
            .when(F.col("event_type") == "production_completed", "completed")
            .otherwise("cancelled"),
        )
        .select("order_id", "status", "event_timestamp")
    )
    (
        latest.write.format("delta")
        .mode("overwrite")
        .saveAsTable(f"{namespace}.gold_order_state_events{suffix}")
    )
    (
        latest.groupBy("status")
        .count()
        .write.format("delta")
        .mode("overwrite")
        .saveAsTable(f"{namespace}.gold_order_counts{suffix}")
    )
    status = events.filter(
        F.col("event_type").isin("machine_started", "machine_stopped", "machine_failure")
    ).select(
        F.get_json_object("payload", "$.machine_id").cast("long").alias("machine_id"),
        "event_type",
        "event_timestamp",
    )
    # Equal timestamps do not establish status order. Exclude affected machines entirely.
    ambiguous = (
        status.groupBy("machine_id", "event_timestamp")
        .count()
        .filter("count > 1")
        .select("machine_id")
        .distinct()
    )
    ordered = status.join(ambiguous, "machine_id", "left_anti")
    window = Window.partitionBy("machine_id").orderBy("event_timestamp")
    intervals = (
        ordered.withColumn("next_type", F.lead("event_type").over(window))
        .withColumn("ended_at", F.lead("event_timestamp").over(window))
        .filter(
            F.col("event_type").isin("machine_stopped", "machine_failure")
            & (F.col("next_type") == "machine_started")
        )
        .select(
            "machine_id",
            F.col("event_timestamp").alias("started_at"),
            "ended_at",
            (F.col("ended_at").cast("long") - F.col("event_timestamp").cast("long")).alias(
                "downtime_seconds"
            ),
        )
    )
    (
        intervals.write.format("delta")
        .mode("overwrite")
        .saveAsTable(f"{namespace}.gold_downtime_intervals{suffix}")
    )


def validate_bronze(spark, namespace: str):
    if spark.table(f"{namespace}.bronze_raw").limit(1).count() == 0:
        raise ValueError("Bronze input is empty")


def validate_silver(spark, namespace: str):
    if spark.table(f"{namespace}.silver_quarantine").limit(1).count():
        raise ValueError("Silver quarantine contains rejected records")
    if spark.table(f"{namespace}.silver_events").limit(1).count() == 0:
        raise ValueError("Silver has no valid events")


def parse_cdc_json(raw: str):
    return parse_change(json.loads(raw))


def merge_cdc_batch(batch, batch_id: int, namespace: str):
    """Commit all versions together. Retries after a successful insert are no-ops."""
    from uuid import uuid4

    from pyspark.sql import functions as F

    spark = batch.sparkSession
    history = f"{namespace}.silver_order_history"
    current = f"{namespace}.silver_orders_cdc"
    incoming = "fp_incoming_" + uuid4().hex
    conflicts, insert, latest = ledger_sql(history, incoming)
    if spark.catalog.tableExists(current) and not spark.catalog.tableExists(history):
        raise ValueError(
            "Missing CDC history or legacy state. Rebuild from Bronze in a fresh schema."
        )
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {history}
        (order_id BIGINT, version STRING, deleted BOOLEAN, image STRING,
         op STRING, before_image STRING) USING DELTA""")
    # An existing v1 physical table must never be silently replaced or ignored.
    if not spark.catalog.tableExists(current):
        spark.sql(f"CREATE VIEW {current} AS {latest}")
    elif spark.catalog.getTable(current).tableType != "VIEW":
        raise ValueError("Legacy CDC table detected. Rebuild in a fresh schema from Bronze.")

    kafka = "raw_key" in batch.columns

    @F.udf(
        "order_id long, version string, deleted boolean, image string, op string, before_image string, error string"
    )
    def decode(raw, key):
        try:
            return (*ledger_row(raw, key, kafka=kafka), None)
        except (ValueError, TypeError, KeyError) as exc:
            return (None,) * 6 + (str(exc),)

    parsed = (
        batch.filter(F.col("raw_value").isNotNull())
        .select(decode("raw_value", F.col("raw_key") if kafka else F.lit(None)).alias("c"))
        .select("c.*")
    )
    try:
        if parsed.filter("error IS NOT NULL").limit(1).count():
            raise ValueError(f"CDC batch {batch_id} contains invalid records")
        parsed.drop("error").distinct().createOrReplaceTempView(incoming)
        if spark.sql(conflicts).take(1):
            raise ValueError(f"CDC batch {batch_id} conflicts with source history")
        spark.sql(insert)
    finally:
        spark.catalog.dropTempView(incoming)


def cdc_stream(spark, namespace: str, checkpoint: str, *, available_now: bool = False):
    """Process the Bronze Kafka table; run only one writer per target."""
    writer = (
        spark.readStream.table(f"{namespace}.bronze_kafka")
        .filter("topic = 'factorypulse.FactoryPulse.dbo.ProductionOrders'")
        .writeStream.foreachBatch(
            lambda batch, batch_id: merge_cdc_batch(batch, batch_id, namespace)
        )
        .option("checkpointLocation", checkpoint)
    )
    return configure_stream_trigger(writer, available_now).start()


def merge_event_batch(batch, batch_id: int, namespace: str):
    """Merge factory events by ID; fail on bad records or changed duplicate IDs."""
    batch.sparkSession.conf.set("spark.sql.session.timeZone", "UTC")
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    schema = T.StructType(
        [
            T.StructField("event_id", T.StringType()),
            T.StructField("event_type", T.StringType()),
            T.StructField("event_timestamp", T.StringType()),
            T.StructField("payload", T.StringType()),
            T.StructField("canonical", T.StringType()),
            T.StructField("error", T.StringType()),
        ]
    )

    @F.udf(schema)
    def decode(raw):
        try:
            event = normalize_event(json.loads(raw))
            return (
                event["event_id"],
                event["event_type"],
                event["event_timestamp"],
                json.dumps(event["payload"], sort_keys=True, separators=(",", ":")),
                json.dumps(event, sort_keys=True, separators=(",", ":")),
                None,
            )
        except (ValueError, TypeError, KeyError) as exc:
            return (None, None, None, None, None, str(exc))

    parsed = batch.select(decode("raw_value").alias("e")).select("e.*")
    if parsed.filter(F.col("error").isNotNull()).limit(1).count():
        raise ValueError(f"event batch {batch_id} contains invalid records")
    if (
        parsed.groupBy("event_id")
        .agg(F.countDistinct("canonical").alias("variants"))
        .filter("variants > 1")
        .limit(1)
        .count()
    ):
        raise ValueError(f"event batch {batch_id} contains conflicting event IDs")
    changes = (
        parsed.drop("error")
        .dropDuplicates(["event_id"])
        .withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
    )
    table = f"{namespace}.silver_stream_events"
    batch.sparkSession.sql(
        f"CREATE TABLE IF NOT EXISTS {table} "
        "(event_id STRING, event_type STRING, event_timestamp TIMESTAMP, "
        "payload STRING, canonical STRING) USING DELTA"
    )
    target = DeltaTable.forName(batch.sparkSession, table)
    if (
        changes.alias("s")
        .join(target.toDF().alias("t"), "event_id")
        .filter(F.col("s.canonical") != F.col("t.canonical"))
        .limit(1)
        .count()
    ):
        raise ValueError(f"event batch {batch_id} conflicts with committed state")
    (
        target.alias("t")
        .merge(changes.alias("s"), "t.event_id = s.event_id")
        .whenNotMatchedInsertAll()
        .execute()
    )


def process_event_batch(batch, batch_id, namespace, refresh_gold=False):
    """Retry the refresh even when every input ID was already committed."""
    if batch.isEmpty():
        return
    merge_event_batch(batch, batch_id, namespace)
    if refresh_gold:
        gold_batch(batch.sparkSession, namespace, streaming=True)


def event_stream(
    spark, namespace: str, checkpoint: str, *, refresh_gold=False, available_now=False, run_key=None
):
    events = spark.readStream.table(f"{namespace}.bronze_kafka").filter("topic = 'factory.events'")
    if run_key is not None:
        events = events.filter(events.raw_key == run_key)
    writer = events.writeStream.foreachBatch(
        lambda batch, batch_id: process_event_batch(batch, batch_id, namespace, refresh_gold)
    ).option("checkpointLocation", checkpoint)
    return configure_stream_trigger(writer, available_now).start()


def monitor(query):
    """Log aggregate progress only. Propagate query failures to the notebook job."""
    logger = logging.getLogger("factorypulse.stream")
    logger.setLevel(logging.INFO)
    previous = None
    while True:
        finished = query.awaitTermination(30)
        progress = query.lastProgress
        if not progress and finished:
            return
        if not progress:
            logger.info("Waiting for the first streaming batch")
            continue
        batch_id = progress["batchId"]
        if previous != batch_id:
            logger.info(
                "batch=%s rows=%s processed_per_sec=%s duration_ms=%s",
                batch_id,
                progress["numInputRows"],
                progress["processedRowsPerSecond"],
                progress.get("durationMs", {}).get("triggerExecution"),
            )
            previous = batch_id
        if finished:
            return
