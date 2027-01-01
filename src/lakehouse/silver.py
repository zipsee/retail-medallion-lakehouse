"""Silver layer: clean, type and dedupe Bronze into conformed Delta tables.

Silver reads Bronze — never the landing zone, never the source — and
produces one row per business entity: column names standardised, rows
missing a required key dropped, exact duplicates on the dedupe keys
removed. Nothing is imputed here; a row that cannot be trusted is
excluded, and the counts of what was dropped belong to the data-quality
checks that land later. Bronze is untouched, so anything Silver drops
can be replayed from the raw feed.

The helpers in this module are pure Python so they can be tested
without a cluster. The Spark function that applies them imports
PySpark lazily, like the Bronze loader.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

SILVER_TS_COLUMN = "_silver_ts"

_NON_WORD = re.compile(r"[^a-z0-9]+")
_LEADING_TRAILING_UNDERSCORE = re.compile(r"^_+|_+$")


@dataclass(frozen=True)
class SilverTable:
    """One conformed table built from a Bronze table."""

    name: str
    bronze_path: str
    table_path: str
    dedupe_keys: tuple[str, ...]
    required_columns: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not self.dedupe_keys:
            raise ValueError(f"Silver table {self.name!r} needs at least one dedupe key")
        missing = [key for key in self.dedupe_keys if key not in self.required_columns]
        if missing:
            raise ValueError(
                f"Silver table {self.name!r}: dedupe keys {missing} are not "
                "required columns, so a dropped row could still dedupe"
            )
        if self.table_path == self.bronze_path:
            raise ValueError(
                f"Silver table {self.name!r}: table path must differ from its Bronze path"
            )


def silver_table_path(base_path: str, table_name: str) -> str:
    """Delta path for a Silver table under a lakehouse base path."""
    return f"{base_path.rstrip('/')}/silver/{table_name}"


def clean_column_name(name: str) -> str:
    """Standardise one column name: lower case, words joined by underscores.

    "Order ID" -> "order_id", "order-date" -> "order_date",
    "  Amount  " -> "amount". Leading and trailing separators are dropped.
    """
    cleaned = _NON_WORD.sub("_", name.strip().lower())
    return _LEADING_TRAILING_UNDERSCORE.sub("", cleaned)


def standardise_columns(columns: list[str] | tuple[str, ...]) -> dict[str, str]:
    """Map each source column to its standardised Silver name.

    Raises if two columns standardise to the same name — that collision
    has to be resolved in the feed, not guessed at here.
    """
    mapping: dict[str, str] = {}
    seen: dict[str, str] = {}
    for column in columns:
        cleaned = clean_column_name(column)
        if cleaned in seen and seen[cleaned] != column:
            raise ValueError(
                f"columns {seen[cleaned]!r} and {column!r} both standardise to {cleaned!r}"
            )
        seen[cleaned] = column
        mapping[column] = cleaned
    return mapping


def validate_silver_table(table: SilverTable) -> None:
    """Re-check a Silver table's config before a run starts.

    The dataclass already enforces the rules on construction; this is
    the explicit pre-run check, so a table built by other means is
    caught before any Spark job starts.
    """
    if not table.dedupe_keys:
        raise ValueError(f"Silver table {table.name!r} needs at least one dedupe key")
    if table.table_path == table.bronze_path:
        raise ValueError(
            f"Silver table {table.name!r}: table path must differ from its Bronze path"
        )


def clean_frame(df, table: SilverTable):
    """Apply the Silver cleaning rules to a Bronze DataFrame.

    Renames columns to their standardised names, drops rows missing any
    required column, removes duplicates on the dedupe keys, and stamps
    every surviving row with ``_silver_ts``. Returns the cleaned frame;
    writing it to the Silver Delta table is the caller's job.
    """
    from pyspark.sql import functions as F

    mapping = standardise_columns(df.columns)
    for source, cleaned in mapping.items():
        if source != cleaned:
            df = df.withColumnRenamed(source, cleaned)
    if table.required_columns:
        df = df.dropna(subset=list(table.required_columns))
    df = df.dropDuplicates(subset=list(table.dedupe_keys))
    return df.withColumn(SILVER_TS_COLUMN, F.current_timestamp())
