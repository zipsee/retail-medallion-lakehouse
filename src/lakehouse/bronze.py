"""Bronze layer: raw retail feeds landed as Delta tables.

Bronze is append-only. Files arrive in the landing zone and are picked up
by an Auto Loader-style incremental stream; nothing is cleaned here — that
is Silver's job. What this module owns is the *configuration* of that load:
which options Auto Loader runs with, where checkpoints and schemas live,
and what happens when the source schema drifts.

The Spark code that consumes these helpers lands with the Bronze loader.
These helpers are pure Python so they can be tested without a cluster.
"""

from __future__ import annotations

from dataclasses import dataclass

RESCUE_COLUMN = "_rescued_data"

DRIFT_POLICIES = ("evolve", "rescue", "fail")


@dataclass(frozen=True)
class BronzeTable:
    """One raw feed and where it lands in the Bronze layer."""

    name: str
    source_format: str  # e.g. "csv", "json"
    source_path: str
    table_path: str
    checkpoint_location: str
    schema_location: str
    expected_columns: tuple[str, ...] = ()
    partition_cols: tuple[str, ...] = ()
    drift_policy: str = "evolve"
    rescue_column: str = RESCUE_COLUMN

    def __post_init__(self) -> None:
        if self.drift_policy not in DRIFT_POLICIES:
            raise ValueError(
                f"unknown drift policy {self.drift_policy!r} for table "
                f"{self.name!r}; expected one of {DRIFT_POLICIES}"
            )


@dataclass(frozen=True)
class DriftResolution:
    """What a drifted feed's unseen columns become."""

    added_columns: tuple[str, ...] = ()
    rescued_columns: tuple[str, ...] = ()


def bronze_table_path(base_path: str, table_name: str) -> str:
    """Delta path for a Bronze table under a lakehouse base path."""
    return f"{base_path.rstrip('/')}/bronze/{table_name}"


def autoloader_options(
    table: BronzeTable, *, infer_column_types: bool = True, header: bool = True
) -> dict[str, str]:
    """Auto Loader (cloudFiles) options for a Bronze table.

    The schema-evolution mode follows the table's drift policy: ``evolve``
    adds new columns to the table, ``rescue`` captures them in the rescue
    column, and ``fail`` stops the stream on any unseen column.
    """
    evolution_mode = {
        "evolve": "addNewColumns",
        "rescue": "rescue",
        "fail": "failOnNewColumns",
    }[table.drift_policy]
    options = {
        "cloudFiles.format": table.source_format,
        "cloudFiles.schemaLocation": table.schema_location,
        "cloudFiles.inferColumnTypes": "true" if infer_column_types else "false",
        "cloudFiles.schemaEvolutionMode": evolution_mode,
    }
    if table.drift_policy == "rescue":
        options["cloudFiles.rescueDataColumn"] = table.rescue_column
    if table.source_format == "csv":
        options["header"] = "true" if header else "false"
    return options


def resolve_schema_drift(
    expected_columns: tuple[str, ...] | list[str],
    incoming_columns: tuple[str, ...] | list[str],
    policy: str = "evolve",
) -> DriftResolution:
    """Decide what to do with columns in a feed that the table has not seen.

    Policies:

    - ``"evolve"``: new columns are added to the table (Delta schema
      evolution).
    - ``"rescue"``: new columns are captured in the rescue column and the
      table is unchanged.
    - ``"fail"``: any unseen column raises, stopping the load.
    """
    if policy not in DRIFT_POLICIES:
        raise ValueError(f"unknown drift policy {policy!r}; expected one of {DRIFT_POLICIES}")
    seen = set(expected_columns)
    new = tuple(dict.fromkeys(c for c in incoming_columns if c not in seen))
    if not new:
        return DriftResolution()
    if policy == "evolve":
        return DriftResolution(added_columns=new)
    if policy == "rescue":
        return DriftResolution(rescued_columns=new)
    raise ValueError(f"schema drift, unseen columns {list(new)}; policy is 'fail'")
