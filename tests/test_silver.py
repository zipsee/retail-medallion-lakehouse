"""Tests for the Silver layer (src/lakehouse/silver.py).

The pure helpers run without a cluster. ``clean_frame`` touches Spark
and is covered by CI, like the Bronze loader's stream functions.
"""

import pytest

from lakehouse.silver import (
    SilverTable,
    clean_column_name,
    silver_table_path,
    standardise_columns,
    validate_silver_table,
)


def _table(name="orders", **overrides):
    defaults = {
        "bronze_path": "/lake/bronze/orders",
        "table_path": "/lake/silver/orders",
        "dedupe_keys": ("order_id",),
        "required_columns": ("order_id", "order_date", "amount"),
    }
    defaults.update(overrides)
    return SilverTable(name=name, **defaults)


def test_silver_table_path():
    assert silver_table_path("/lake", "orders") == "/lake/silver/orders"
    assert silver_table_path("/lake/", "orders") == "/lake/silver/orders"


def test_clean_column_name_lowercases_and_joins_words():
    assert clean_column_name("Order ID") == "order_id"
    assert clean_column_name("order-date") == "order_date"
    assert clean_column_name("  Amount  ") == "amount"
    assert clean_column_name("ORDER__DATE") == "order_date"


def test_standardise_columns_maps_each_column():
    assert standardise_columns(["Order ID", "order_date", "Amount"]) == {
        "Order ID": "order_id",
        "order_date": "order_date",
        "Amount": "amount",
    }


def test_standardise_columns_rejects_a_collision():
    with pytest.raises(ValueError, match="both standardise"):
        standardise_columns(["Order ID", "order_id"])


def test_silver_table_rejects_no_dedupe_keys():
    with pytest.raises(ValueError, match="at least one dedupe key"):
        _table(dedupe_keys=())


def test_silver_table_rejects_dedupe_key_outside_required_columns():
    with pytest.raises(ValueError, match="not required columns"):
        _table(dedupe_keys=("order_id", "channel"))


def test_silver_table_rejects_silver_path_equal_to_bronze_path():
    with pytest.raises(ValueError, match="must differ from its Bronze path"):
        _table(table_path="/lake/bronze/orders")


def test_validate_silver_table_accepts_a_good_table():
    validate_silver_table(_table())
