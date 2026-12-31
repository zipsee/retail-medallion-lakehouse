"""Bronze loader: stream raw retail feeds into Bronze Delta tables.

One small, honest job: for each configured :class:`BronzeTable`, start an
Auto Loader (``cloudFiles``) Structured Streaming read over the landing
zone, stamp every row with ingestion metadata, and append it to the
Bronze Delta table. The stream runs with ``trigger(availableNow=True)`` —
each invocation drains whatever has arrived and stops — so a scheduled
run behaves like a batch load while staying incremental via Auto Loader
checkpoints.

Before a stream starts, the loader peeks at the landing zone's columns
and runs the table's drift policy through
:func:`lakehouse.bronze.resolve_schema_drift`. A ``fail`` table stops
before any row is written; ``evolve`` and ``rescue`` are left to Auto
Loader's schema-evolution mode (see :func:`lakehouse.bronze.autoloader_options`).

Only the functions that touch a Spark session import PySpark, and they
import it lazily, so this module — and its tests — run without a cluster.
"""

from __future__ import annotations

from lakehouse.bronze import (
    BronzeTable,
    DriftResolution,
    autoloader_options,
    resolve_schema_drift,
)

INGEST_TS_COLUMN = "_ingest_ts"
SOURCE_FILE_COLUMN = "_source_file"


def ingestion_columns() -> tuple[str, str]:
    """Metadata columns stamped on every Bronze row."""
    return (INGEST_TS_COLUMN, SOURCE_FILE_COLUMN)


def write_options(table: BronzeTable) -> dict[str, str]:
    """Delta ``writeStream`` options for a Bronze table."""
    return {
        "format": "delta",
        "outputMode": "append",
        "checkpointLocation": table.checkpoint_location,
    }


def validate_tables(tables: list[BronzeTable]) -> None:
    """Reject a Bronze table list that would collide at runtime.

    Two tables must not share a name, a Delta path, or a checkpoint
    location — a shared checkpoint would make two streams resume each
    other's offsets.
    """
    seen_names: set[str] = set()
    seen_paths: set[str] = set()
    seen_checkpoints: set[str] = set()
    for table in tables:
        if table.name in seen_names:
            raise ValueError(f"duplicate Bronze table name {table.name!r}")
        if table.table_path in seen_paths:
            raise ValueError(f"duplicate Bronze table path {table.table_path!r}")
        if table.checkpoint_location in seen_checkpoints:
            raise ValueError(f"duplicate checkpoint location {table.checkpoint_location!r}")
        seen_names.add(table.name)
        seen_paths.add(table.table_path)
        seen_checkpoints.add(table.checkpoint_location)


def check_drift_before_load(
    table: BronzeTable, incoming_columns: list[str] | tuple[str, ...]
) -> DriftResolution:
    """Apply the table's drift policy to the columns in the landing zone.

    Returns what the unseen columns become (added, or rescued). Raises
    under the ``fail`` policy, so the caller can stop before the stream
    starts and no row is written.
    """
    return resolve_schema_drift(table.expected_columns, incoming_columns, table.drift_policy)


def peek_source_columns(spark, table: BronzeTable) -> list[str]:
    """Columns present in the landing zone, read as a one-off batch peek."""
    return list(
        spark.read.format(table.source_format)
        .option("header", "true")
        .load(table.source_path)
        .columns
    )


def stream_bronze_table(spark, table: BronzeTable, *, available_now: bool = True):
    """Start the Auto Loader stream for one Bronze table.

    Returns the running :class:`StreamingQuery`. With ``available_now``
    (the default) the stream drains all arrived files and stops; pass
    ``available_now=False`` for a continuously running stream.
    """
    from pyspark.sql import functions as F

    reader = (
        spark.readStream.format("cloudFiles")
        .options(**autoloader_options(table))
        .load(table.source_path)
    )
    df = reader.withColumn(INGEST_TS_COLUMN, F.current_timestamp()).withColumn(
        SOURCE_FILE_COLUMN, F.input_file_name()
    )
    options = write_options(table)
    writer = (
        df.writeStream.format(options["format"])
        .outputMode(options["outputMode"])
        .option("checkpointLocation", options["checkpointLocation"])
    )
    if available_now:
        writer = writer.trigger(availableNow=True)
    return writer.start(table.table_path)


def load_bronze_tables(spark, tables: list[BronzeTable]) -> list:
    """Run the Bronze load for every table: drift check, then stream.

    Each stream runs with ``availableNow`` and is awaited, so this returns
    only once every table's arrived files have landed. Raises before
    starting a table whose drift policy is ``fail`` and whose landing zone
    has unseen columns.
    """
    validate_tables(tables)
    queries = []
    for table in tables:
        check_drift_before_load(table, peek_source_columns(spark, table))
        query = stream_bronze_table(spark, table)
        query.awaitTermination()
        queries.append(query)
    return queries
