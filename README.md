# Dynamic Spark Pipeline

**1 Spark app, N streaming queries, driven by YAML config.**

Giải quyết bài toán: 1000 Kafka topics → không cần 1000 Spark apps. Chỉ cần 1 app + 1 file YAML.

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     Spark Application (JVM)                     │
│                                                                 │
│  ┌──────────────┐   ┌──────────────┐       ┌──────────────┐   │
│  │  Query #1    │   │  Query #2    │  ...  │  Query #N    │   │
│  │ raw.user ──► │   │ raw.pay ───► │       │ raw.xxx ───► │   │
│  │  enrich      │   │  sql_xform   │       │  filter      │   │
│  │  filter      │   │  add_fields  │       │  lookup      │   │
│  │ ──► enriched │   │ ──► enriched │       │ ──► enriched │   │
│  └──────────────┘   └──────────────┘       └──────────────┘   │
│                                                                 │
│  Config Watcher (polls YAML every 30s)                         │
│  → detect changes → start/stop/restart queries                  │
└─────────────────────────────────────────────────────────────────┘
         ▲                                          │
         │ read from                    write to     │
    ┌────┴────┐                      ┌──────┴──────┐
    │  Kafka  │                      │    Kafka     │
    │ source  │                      │    sink      │
    │ topics  │                      │   topics     │
    └─────────┘                      └─────────────┘
```

## Quick Start

```bash
# Start Kafka + Spark
docker compose up -d

# Wait for Kafka to be healthy
docker compose logs -f kafka

# Start the pipeline app
docker compose up pipeline-app

# (Optional) Produce test messages
docker compose --profile test up test-producer
```

## Config-Driven Workflow

Chỉ cần edit `config/pipelines.yaml` → app tự detect và apply:

```yaml
pipelines:
  - name: my-new-pipeline        # ← Thêm entry mới
    enabled: true
    source:
      topic: raw.my.topic
    processors:
      - type: parse_json
        config:
          schema: "id STRING, value DOUBLE"
      - type: filter
        config:
          condition: "value > 100"
    sink:
      topic: enriched.my.topic
```

**Không cần restart app.** File watcher sẽ:
- Phát hiện config thay đổi (poll mỗi 30s)
- So sánh fingerprint từng pipeline
- Start pipelines mới, stop pipelines bị xoá, restart pipelines bị sửa

## Available Processors

| Type | Description | Config |
|------|-------------|--------|
| `parse_json` | Parse Kafka value bytes → columns | `schema: "col1 TYPE, col2 TYPE"` |
| `add_fields` | Add computed columns | `fields: {name: "sql_expr"}` |
| `filter` | Row-level filter | `condition: "sql_where_clause"` |
| `sql_transform` | Arbitrary SQL | `query: "SELECT ... FROM __input__"` |
| `drop_columns` | Remove columns | `columns: [col1, col2]` |
| `rename_columns` | Rename columns | `mapping: {old: new}` |
| `dedup` | Deduplicate in micro-batch | `keys: [col1, col2]` |
| `lookup` | Broadcast join with static data | `source: csv\|parquet\|jdbc` |

## Adding a Custom Processor

```python
# src/processors/builtin.py (or a new file)
from src.processors.registry import ProcessorRegistry
from src.processors.base import Processor

@ProcessorRegistry.register("my_processor")
class MyProcessor(Processor):
    def process(self, df):
        # your logic here
        return df
```

Then use it in YAML:
```yaml
processors:
  - type: my_processor
    config:
      key: value
```

## Scaling Considerations

| Concern | Solution |
|---------|----------|
| 1 app cho 1000 topics quá nặng? | Deploy N instances, mỗi instance handle 1 partition của config (sharding by topic prefix) |
| Checkpoint conflict? | Mỗi pipeline có checkpoint dir riêng: `{base}/{pipeline_name}` |
| Processor cần state? | Dùng Spark's stateful operations (mapGroupsWithState) trong custom processor |
| Hot reload không đủ nhanh? | Giảm `config_poll_interval` hoặc dùng file watcher (watchdog) |

## Running Tests

```bash
pip install pyspark pyyaml pytest
pytest -v
```