"""Tests for the Bronze config layer (pure Python, no Spark needed)."""

import pytest

from lakehouse.bronze import (
    RESCUE_COLUMN,
    BronzeTable,
    DriftResolution,
    autoloader_options,
    bronze_table_path,
    resolve_schema_drift,
)


def _orders_table(**overrides):
    defaults = {
        "name": "orders",
        "source_format": "csv",
        "source_path": "s3://retail-landing/orders/",
        "table_path": "s3://retail-lakehouse/bronze/orders",
        "checkpoint_location": "s3://retail-lakehouse/_checkpoints/bronze/orders",
        "schema_location": "s3://retail-lakehouse/_schemas/bronze/orders",
        "expected_columns": ("order_id", "store_id", "order_date", "total"),
    }
    defaults.update(overrides)
    return BronzeTable(**defaults)


def test_bronze_table_path_strips_trailing_slash():
    assert bronze_table_path("s3://retail-lakehouse/", "orders") == (
        "s3://retail-lakehouse/bronze/orders"
    )


def test_autoloader_options_csv_defaults():
    options = autoloader_options(_orders_table())
    assert options["cloudFiles.format"] == "csv"
    assert options["cloudFiles.schemaLocation"] == "s3://retail-lakehouse/_schemas/bronze/orders"
    assert options["cloudFiles.inferColumnTypes"] == "true"
    assert options["cloudFiles.schemaEvolutionMode"] == "addNewColumns"
    assert options["header"] == "true"
    assert "cloudFiles.rescueDataColumn" not in options


def test_autoloader_options_rescue_policy_sets_rescue_column():
    options = autoloader_options(_orders_table(drift_policy="rescue"))
    assert options["cloudFiles.schemaEvolutionMode"] == "rescue"
    assert options["cloudFiles.rescueDataColumn"] == RESCUE_COLUMN


def test_autoloader_options_fail_policy():
    options = autoloader_options(_orders_table(drift_policy="fail"))
    assert options["cloudFiles.schemaEvolutionMode"] == "failOnNewColumns"


def test_autoloader_options_json_has_no_header_option():
    options = autoloader_options(_orders_table(source_format="json"))
    assert "header" not in options


def test_unknown_drift_policy_rejected_at_construction():
    with pytest.raises(ValueError, match="unknown drift policy"):
        _orders_table(drift_policy="ignore")


def test_no_drift_is_a_noop():
    assert resolve_schema_drift(("a", "b"), ("a", "b")) == DriftResolution()


def test_drift_evolve_adds_new_columns():
    resolution = resolve_schema_drift(("a", "b"), ("a", "b", "c", "d"))
    assert resolution == DriftResolution(added_columns=("c", "d"))
    assert resolution.rescued_columns == ()


def test_drift_rescue_captures_new_columns():
    resolution = resolve_schema_drift(("a", "b"), ("a", "b", "c"), policy="rescue")
    assert resolution == DriftResolution(rescued_columns=("c",))
    assert resolution.added_columns == ()


def test_drift_fail_raises():
    with pytest.raises(ValueError, match="schema drift"):
        resolve_schema_drift(("a", "b"), ("a", "b", "c"), policy="fail")


def test_drift_unknown_policy_raises():
    with pytest.raises(ValueError, match="unknown drift policy"):
        resolve_schema_drift(("a",), ("a", "b"), policy="ignore")


def test_drift_dedupes_repeated_new_columns():
    resolution = resolve_schema_drift(("a",), ("a", "b", "b"))
    assert resolution.added_columns == ("b",)
