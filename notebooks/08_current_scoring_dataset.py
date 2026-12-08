# Databricks notebook source
# MAGIC %md
# MAGIC # Current scoring input staging (PR3)
# MAGIC Prepare observable inputs only. No fit, transform with a model, predictions or future labels.
# MAGIC Run only after a separately authorized deployment and comparison against a pinned Silver version.

# COMMAND ----------

# MAGIC %run ./08_common_feature_preparation

# COMMAND ----------

from datetime import datetime, timezone
import json
import uuid

spark.conf.set("spark.sql.session.timeZone", "Europe/Rome")
SOURCE_TABLE = "rome_transport.silver.realtime_enriched_observations"
OUTPUT_TABLE = "rome_transport.features.next_stop_delay_scoring"
SOURCE_VERSION = None  # Pin a retained Silver version to reproduce a preparation.
REQUESTED_FEED_TIMESTAMP = None  # Optional explicit epoch; never later than preparation time.
ALLOW_STAGING_OVERWRITE = False  # Explicit operator gate; repository-first PR3 does not create runtime tables.
try:
    ALLOW_STAGING_OVERWRITE = dbutils.widgets.get("allow_staging_overwrite").lower() == "true"
except Exception:
    pass
prepared_at = datetime.now(timezone.utc)
batch_id = str(uuid.uuid4())
if SOURCE_VERSION is None:
    SOURCE_VERSION = int(spark.sql(f"DESCRIBE HISTORY {SOURCE_TABLE} LIMIT 1").select("version").first()[0])
source = spark.read.option("versionAsOf", SOURCE_VERSION).table(SOURCE_TABLE)
cutoff = int(prepared_at.timestamp())
eligible = source.filter(F.col("feed_timestamp") <= cutoff)
latest_feed = eligible.agg(F.max("feed_timestamp").alias("feed")).first()["feed"]
if latest_feed is None:
    raise ValueError("No Silver observations available at preparation time")
selected_feed = REQUESTED_FEED_TIMESTAMP if REQUESTED_FEED_TIMESTAMP is not None else latest_feed
if selected_feed > cutoff:
    raise ValueError("Requested feed timestamp is after preparation time")
scoring = prepare_scoring_dataset(source, SOURCE_VERSION, selected_feed, prepared_at, batch_id)
row_count = scoring.count()
if not row_count:
    raise ValueError("No eligible next-stop observations; existing staging output preserved")
print({"source_silver_version": SOURCE_VERSION, "selected_feed_timestamp": selected_feed,
       "feed_age_seconds": cutoff - selected_feed, "rows": row_count,
       "feature_contract_hash": verify_feature_contract(), "batch_id": batch_id})
scoring.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC One feed snapshot replaces staging after validation and explicit opt-in. This is not prediction history.
# MAGIC Silver may be stale; feed_age_seconds is reported without inventing a freshness SLA or refreshing upstream.

# COMMAND ----------

if not ALLOW_STAGING_OVERWRITE:
    raise RuntimeError("Preparation validated; staging write disabled until separately authorized rollout")
(scoring.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(OUTPUT_TABLE))
saved = spark.table(OUTPUT_TABLE)
validate_scoring_rows(saved)
if saved.count() != row_count:
    raise ValueError("Scoring staging read-back row count mismatch")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist admission contract (RMI #93). Published as a task value of this job run only after the
# MAGIC original validations above passed, and only if the Delta version of this write holds exactly the
# MAGIC selected feed, batch and row count; later commits are accepted only if all are OPTIMIZE
# MAGIC (automatic compaction). Isolated: a failure here prints a fixed diagnostic, publishes nothing
# MAGIC and does not fail this task, so Gold still refreshes; task 14 then fails closed.
# MAGIC An `{"status": "unpublished"}` marker is written first and replaced by the contract only after
# MAGIC every check, so a failed attempt never leaves an earlier contract readable by task 14.

# COMMAND ----------

PERSIST_SOURCE_KEY = "persist_source_v1"


def build_persist_source_contract(selected_feed_timestamp, scoring_batch_id, source_silver_version,
                                  output_table_version, rows, prepared_at_epoch):
    """Fixed-schema, value-checked contract describing the snapshot that the backend will read."""
    for name, value in (("selected_feed_timestamp", selected_feed_timestamp),
                        ("source_silver_version", source_silver_version),
                        ("output_table_version", output_table_version), ("rows", rows),
                        ("prepared_at_epoch", prepared_at_epoch)):
        if type(value) is not int or value < 0:
            raise ValueError(f"Invalid persist source contract field: {name}")
    if rows == 0:
        raise ValueError("Invalid persist source contract field: rows")
    if selected_feed_timestamp > prepared_at_epoch:
        raise ValueError("Selected feed is after preparation time")
    if str(uuid.UUID(str(scoring_batch_id))) != str(scoring_batch_id):
        raise ValueError("Invalid persist source contract field: scoring_batch_id")
    return {"schema_version": 1, "selected_feed_timestamp": selected_feed_timestamp,
            "scoring_batch_id": str(scoring_batch_id), "source_silver_version": source_silver_version,
            "output_table_version": output_table_version, "rows": rows,
            "prepared_at_epoch": prepared_at_epoch}


PERSIST_SOURCE_STAGES = ("marker", "history", "version_coherence", "contract",
                         "post_validation_history", "publish")
# Written first in every attempt, so a failed attempt leaves this marker (task 14 refuses it) instead
# of a contract from an earlier attempt of the same run. Repair semantics of task values are not
# documented by Databricks; if this write itself fails, that residual risk is not removed.
UNPUBLISHED_MARKER = {"status": "unpublished"}
# The overwrite of this notebook is recorded by Delta as this operation (observed 2026-12-08).
WRITE_OPERATION = "CREATE OR REPLACE TABLE AS SELECT"
# Automatic compaction may commit OPTIMIZE right after the write (one or two per cycle observed).
# OPTIMIZE only rewrites files and preserves the logical content; anything else fails closed.
CONTENT_PRESERVING_OPERATIONS = frozenset({"OPTIMIZE"})
MAX_COMMITS_AFTER_WRITE = 10  # bounded window: one history read per check, no retries


def written_version_from_history(rows, max_commits_after_write=MAX_COMMITS_AFTER_WRITE):
    """Return the version of the last write, given DESCRIBE HISTORY rows (newest first).

    Every commit after it must be content-preserving (OPTIMIZE). Raises ValueError on gaps, an
    incomplete window, unknown or data-changing operations, or a write of an unexpected kind."""
    if not isinstance(rows, (list, tuple)) or not rows:
        raise ValueError("Empty history")
    versions = []
    for row in rows:
        version, operation = row.get("version"), row.get("operation")
        if type(version) is not int or version < 0 or not isinstance(operation, str):
            raise ValueError("Invalid history row")
        versions.append(version)
    if versions != list(range(versions[0], versions[0] - len(versions), -1)):
        raise ValueError("History is not contiguous")
    for position, row in enumerate(rows):
        if row["operation"] in CONTENT_PRESERVING_OPERATIONS:
            continue
        if row["operation"] != WRITE_OPERATION:
            raise ValueError("Unexpected operation after the last write")
        if position > max_commits_after_write:
            raise ValueError("Too many commits after the write")
        return row["version"]
    raise ValueError("Write not found in the bounded history window")


def publish_persist_source(read_history, stats_at_version, set_task_value, *, selected_feed_timestamp,
                           scoring_batch_id, source_silver_version, row_count, prepared_at_epoch):
    """Publish the contract after the validated write. Never raises: a failure only means no contract,
    so this staging refresh and Gold continue while task 14 fails closed (no metadata, no dispatch)."""
    stage = "marker"
    try:
        set_task_value(json.dumps(UNPUBLISHED_MARKER, sort_keys=True))
    except Exception as error:  # stop: nothing else is published in this attempt
        return {"persist_source_published": False, "stage": stage,
                "error_type": type(error).__name__, "marker_written": False}
    stage = "history"
    try:
        version = written_version_from_history(read_history())
        stage = "version_coherence"
        stats = stats_at_version(version)
        if (stats["min_feed"] != selected_feed_timestamp or stats["max_feed"] != selected_feed_timestamp
                or stats["batches"] != 1 or stats["batch"] != scoring_batch_id
                or stats["rows"] != row_count):
            raise ValueError("Output table version does not hold the selected feed and batch")
        stage = "contract"
        contract = build_persist_source_contract(selected_feed_timestamp, scoring_batch_id,
                                                 source_silver_version, version, row_count,
                                                 prepared_at_epoch)
        stage = "post_validation_history"
        # One bounded re-read: the same write must still be the last one, followed only by OPTIMIZE.
        if written_version_from_history(read_history()) != version:
            raise ValueError("Output table was written again after the validated write")
        stage = "publish"
        set_task_value(json.dumps(contract, sort_keys=True))
        return {"persist_source_published": True, "contract": contract}
    except Exception as error:  # fixed stage + class name only; never the message or values
        return {"persist_source_published": False, "stage": stage,
                "error_type": type(error).__name__, "marker_written": True}


def _output_history():
    rows = (spark.sql(f"DESCRIBE HISTORY {OUTPUT_TABLE} LIMIT {MAX_COMMITS_AFTER_WRITE + 1}")
            .select("version", "operation").collect())
    return [{"version": int(row["version"]), "operation": row["operation"]} for row in rows]


def _output_stats(version):
    row = (spark.read.option("versionAsOf", version).table(OUTPUT_TABLE)
           .agg(F.min("feed_timestamp").alias("min_feed"), F.max("feed_timestamp").alias("max_feed"),
                F.countDistinct("feature_preparation_batch_id").alias("batches"),
                F.max("feature_preparation_batch_id").alias("batch"), F.count(F.lit(1)).alias("rows"))
           .first())
    return row.asDict()


persist_source_result = publish_persist_source(
    _output_history, _output_stats,
    lambda value: dbutils.jobs.taskValues.set(key=PERSIST_SOURCE_KEY, value=value),
    selected_feed_timestamp=int(selected_feed), scoring_batch_id=batch_id,
    source_silver_version=SOURCE_VERSION, row_count=row_count,
    prepared_at_epoch=int(prepared_at.timestamp()))
print(json.dumps(persist_source_result, sort_keys=True))
