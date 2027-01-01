# retail-medallion-lakehouse

A Bronze / Silver / Gold lakehouse in PySpark and Delta Lake, built the way I
built the retail analytics lakehouse at Infosys — same layering, same
incremental load, same schema-drift handling — but on synthetic retail data,
so the whole thing can run anywhere without touching a real client's data.

The source system is a small online retailer: orders, order lines, products
and stores. The point of the repo is not the data, it is the plumbing:
landing raw files without losing anything, promoting them through cleaned
and conformed layers, and knowing exactly what to do when the source schema
changes underneath you.

## Architecture

```mermaid
flowchart LR
    SRC["Retail feeds<br/>(orders, products, stores)"] -->|Auto Loader-style<br/>incremental stream| BRZ[("Bronze<br/>raw Delta, append-only")]
    BRZ -->|clean, type, dedupe| SLV[("Silver<br/>conformed Delta")]
    SLV -->|aggregate| GLD[("Gold<br/>business-ready aggregates")]
```

More detail in [docs/architecture.md](docs/architecture.md) once the Silver
layer lands.

## How it maps to the Adidas lakehouse

The lakehouse I built at Infosys for Adidas retail analytics (Sep 2025 –
Sep 2026, Databricks, PySpark, Delta Lake) used this same shape:

| This repo | That lakehouse |
| --- | --- |
| Bronze: raw retail feeds, append-only Delta | Bronze: raw retail feeds landed by Auto Loader, nothing cleaned |
| Bronze `resolve_schema_drift`, per-table policy | Schema drift handled per feed — evolve, rescue or fail decided up front, not discovered in production |
| Silver: cleaned, typed, deduped | Silver: cleaned and conformed, one row per business entity |
| Gold (next): business aggregates | Gold: reporting-ready aggregates for dashboards |

The stack, the layering and the drift handling are the same. The data, the
table names and the numbers are synthetic — nothing here is Adidas data.

## Design decisions

**Bronze is append-only and never cleans.** A raw file lands exactly as it
arrived, plus ingestion metadata. If a feed is wrong, Silver excludes it;
Bronze keeps the evidence. Replaying a day means re-reading Bronze, not
re-asking the source.

**Schema drift is a per-table decision, made up front.** Each Bronze table
declares a policy — `evolve`, `rescue` or `fail` — and `resolve_schema_drift`
in `src/lakehouse/bronze.py` enforces it. A feed that quietly gains a
column should never silently change what Silver sees.

**Checkpoints and schemas live apart from the data.** Auto Loader's
checkpoint and schema locations are separate paths per table, so resetting a
stream never wipes the table and evolving a schema never replays history.

**The config layer is pure Python.** The helpers in `src/lakehouse/bronze.py`
build Auto Loader options and resolve drift without importing PySpark, so
they are unit-tested here without a cluster. The Spark code that consumes
them lands with the Bronze loader.

**Silver cleans, never deletes.** Silver reads Bronze, never the source. Column names are standardised, rows missing a required key are dropped, and duplicates on the dedupe keys are removed — one row per business entity. Nothing is imputed: a row that cannot be trusted is excluded, and the counts of what was dropped belong to the data-quality checks that land later. Bronze keeps the evidence, so anything Silver drops can be replayed.

**The loader drains and stops.** Each Bronze stream runs with `trigger(availableNow=True)`,so a scheduled run behaves like a batch load while staying incremental through Auto Loader checkpoints. A `fail`-policy table is checked before its stream starts — the loader peeks at the landing zone's columns and refuses to start if any are unseen, so no row is written before the failure.
## Layout

```
src/lakehouse/
    bronze.py     # Bronze table config, Auto Loader options, drift policy
    loader.py     # Bronze loader: Auto Loader stream, ingestion metadata
    silver.py     # Silver cleaning: standardise, drop null keys, dedupe
tests/
    test_bronze.py
    test_loader.py
    test_silver.py
```

## How to run

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt && pip install -e .
pytest -q
```

## Roadmap

- Day 4 (30 Dec): Bronze config — Auto Loader options, schema-drift policy.
- Day 5 (31 Dec): Bronze loader — Auto Loader stream per table, ingestion metadata (`_ingest_ts`, `_source_file`), fail-fast drift check before a stream starts, duplicate name/path/checkpoint validation.
- Day 6 (today): Silver cleaning — column standardisation, required-key null drops, dedupe on business keys, `_silver_ts` stamp; pure-Python helpers tested without a cluster, Spark apply covered by CI.
- Next: Gold aggregates, then data-quality checks.
