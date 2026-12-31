"""Tests for the Bronze loader (src/lakehouse/loader.py).

The loader's Spark functions import PySpark lazily, so everything tested
here runs without a cluster: option building, table validation and the
drift check that runs before a stream starts.
"""

import pytest

from lakehouse.bronze import BronzeTable
from lakehouse.loader import (
    INGEST_TS_COLUMN,
    SOURCE_FILE_COLUMN,
    check_drift_before_load,
    ingestion_columns,
    validate_tables,
    write_options,
)


def _table(name="orders", **overrides):
    defaults = {
        "source_format": "csv",
        "source_path": "/landing/orders",
        "table_path": "/lake/bronze/orders",
        "checkpoint_location": "/lake/_checkpoints/bronze/orders",
        "schema_location": "/lake/_schemas/bronze/orders",
        "expected_columns": ("order_id", "order_date", "amount"),
    }
    defaults.update(overrides)
    return BronzeTable(name=name, **defaults)


def test_ingestion_columns_are_stable_names():
    assert ingestion_columns() == (INGEST_TS_COLUMN, SOURCE_FILE_COLUMN)
    assert INGEST_TS_COLUMN == "_ingest_ts"
    assert SOURCE_FILE_COLUMN == "_source_file"


def test_write_options_point_at_delta_with_checkpoint():
    table = _table()
    assert write_options(table) == {
        "format": "delta",
        "outputMode": "append",
        "checkpointLocation": "/lake/_checkpoints/bronze/orders",
    }


def test_validate_tables_accepts_distinct_tables():
    validate_tables(
        [
            _table(),
            _table(
                "products",
                source_path="/landing/products",
                table_path="/lake/bronze/products",
                checkpoint_location="/lake/_checkpoints/bronze/products",
                schema_location="/lake/_schemas/bronze/products",
            ),
        ]
    )


def test_validate_tables_rejects_duplicate_name():
    with pytest.raises(ValueError, match="duplicate Bronze table name"):
        validate_tables([_table(), _table(source_path="/landing/other")])


def test_validate_tables_rejects_duplicate_table_path():
    with pytest.raises(ValueError, match="duplicate Bronze table path"):
        validate_tables([_table(), _table("other")])


def test_validate_tables_rejects_duplicate_checkpoint():
    with pytest.raises(ValueError, match="duplicate checkpoint location"):
        validate_tables([_table(), _table("other", table_path="/lake/bronze/other")])


def test_check_drift_before_load_evolve_returns_added_columns():
    table = _table(drift_policy="evolve")
    resolution = check_drift_before_load(table, ["order_id", "order_date", "amount", "channel"])
    assert resolution.added_columns == ("channel",)
    assert resolution.rescued_columns == ()


def test_check_drift_before_load_rescue_returns_rescued_columns():
    table = _table(drift_policy="rescue")
    resolution = check_drift_before_load(table, ["order_id", "order_date", "amount", "channel"])
    assert resolution.rescued_columns == ("channel",)
    assert resolution.added_columns == ()


def test_check_drift_before_load_fail_raises_before_any_stream_starts():
    table = _table(drift_policy="fail")
    with pytest.raises(ValueError, match="schema drift"):
        check_drift_before_load(table, ["order_id", "order_date", "amount", "channel"])


def test_check_drift_before_load_passes_when_nothing_is_new():
    table = _table(drift_policy="fail")
    resolution = check_drift_before_load(table, ["order_id", "order_date", "amount"])
    assert resolution.added_columns == ()
    assert resolution.rescued_columns == ()
