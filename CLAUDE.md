# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

One Spark Structured Streaming application that runs **N streaming queries** (Kafka source → processors → Kafka sink), driven entirely by `config/pipelines.yaml`. Adding/removing/modifying a pipeline is a YAML edit — no app restart. The Python codebase is intentionally small (~4 files under `src/`).

## Commands

```bash
# Full local stack (Kafka KRaft + Spark master/worker + pipeline app)
docker compose up -d
docker compose logs -f pipeline-app

# Produce sample messages to raw.* topics (requires the `test` profile)
docker compose --profile test up test-producer

# Kafka UI at http://localhost:8080 ; Spark UI at http://localhost:8081

# Run tests (requires pyspark + pyyaml + pytest on host; pytest.ini sets pythonpath=.)
pytest -v
pytest -v tests/test_processors.py::TestFilterProcessor::test_filter_rows   # single test

# Run the app directly (outside Docker)
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
    src/main.py --config config/pipelines.yaml
```

### Test layering
The three test files have distinct dependencies — know which you're running:
- `test_config_loader.py` — pure Python, no Spark, no JVM.
- `test_pipeline_manager.py` — mocks `SparkSession` and `StreamingQuery`; patches `_start_pipeline` so reconciliation logic is tested without Spark at all.
- `test_processors.py` — spins up a **real** session-scoped `SparkSession` in `local[2]` mode (needs Java/pyspark on host). It imports `src.processors.builtin` explicitly to trigger `@ProcessorRegistry.register` — copy that import into any new processor test file.

## Architecture — the big picture

The system is a **reconciliation loop**, not a static DAG. Three collaborators:

1. **`src/config_loader.py`** — parses `pipelines.yaml` into typed dataclasses (`AppConfig` / `PipelineConfig`). Each `PipelineConfig` carries a 16-char **`fingerprint`** (sha256 of the sort-keyed YAML dict for that pipeline). The fingerprint is the *sole* change-detection signal used downstream.

2. **`src/pipeline_manager.py`** — `PipelineManager.apply_config()` is the reconciler. It diffs desired pipelines (YAML, enabled=true) vs. currently running queries tracked in `self._active: {name → (query, fingerprint)}`:
   - name in desired but not active → **start**
   - name in active but not desired → **stop**
   - name in both but fingerprint changed → **restart** (stop then start)

   `_start_pipeline` wires the Spark job: `readStream(kafka) → preserve key/topic/timestamp → apply processors in sequence → to_json(struct(*non-metadata cols)) → writeStream(kafka)`. Each pipeline gets its own checkpoint dir at `{checkpoint_base_dir}/{pipeline_name}` — **never share checkpoints across pipelines**.

3. **`src/main.py`** — owns the SparkSession and runs the polling loop: every `config_poll_interval` seconds it MD5s the YAML file; on change, reloads and calls `apply_config`. Handles SIGTERM/SIGINT for graceful shutdown.

### Processors (`src/processors/`)

Processors are `DataFrame → DataFrame` transformations. They compose trivially because Spark streaming DataFrames are lazy.

- `base.py` — `Processor` ABC: `__init__(config: dict)` + `process(df) -> df`.
- `registry.py` — `ProcessorRegistry` with `@register("yaml_type_name")` decorator.
- `builtin.py` — ships `parse_json`, `add_fields`, `filter`, `sql_transform`, `drop_columns`, `rename_columns`, `dedup`, `lookup`.

**Critical contract for processors that transform the Kafka value:** after `_start_pipeline` reads from Kafka, it preserves `kafka_key`, `kafka_topic`, `kafka_timestamp` as columns alongside `value`. `parse_json` explicitly re-selects those three metadata columns plus `parsed.*`. Any new processor that reshapes the schema must preserve (or intentionally drop) these metadata columns — `_start_pipeline` treats every other column as part of the output JSON.

Registration is import-time side-effectful: `main.py` does `import src.processors.builtin  # noqa` so the decorators fire. A new processor file must be imported somewhere on the startup path, or its `@ProcessorRegistry.register(...)` never runs and YAML using it will raise `Unknown processor type`.

### Why the fingerprint matters

Editing anything inside a pipeline's YAML block (processors, source opts, sink topic) changes its fingerprint → manager restarts *only that query*, leaving other pipelines running. Editing `global:` keys only takes effect for newly-started queries; existing queries keep the Kafka bootstrap / checkpoint dir they started with. If you change `kafka_bootstrap_servers` globally, expect to restart the app.

## Conventions worth knowing

- No `src/processors/__init__.py` auto-imports `builtin` — it's imported from `main.py`. Tests that need the builtin processors registered must import `src.processors.builtin` themselves.
- `pytest.ini` sets `pythonpath = .` so imports use the `src.` prefix everywhere (matching production). Don't change to relative imports.
- `output_mode`, `starting_offsets`, `max_offsets_per_trigger`, `trigger_interval` all come from YAML; defaults live in `config_loader.py` dataclasses and `_start_pipeline`'s `p.options.get(...)`.
- The README has a Vietnamese-language "Scaling Considerations" section describing the sharding-by-topic-prefix strategy for running this app across many instances — relevant if a user asks about 1000+ topic scenarios.
