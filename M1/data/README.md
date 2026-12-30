# Data pack (not included)

The pipeline reads a synthetic data pack from `M1/data/raw/`. It belongs to the course, so it is not published here.
Every company, agent and event in it is invented.

| File | Content |
|---|---|
| `agent_activity.parquet` | agent sessions, prompt turns and tool calls |
| `network_flows.csv` | network flows opened by agents |
| `sandbox_audit.log` | sandbox allow/deny decisions |
| `siem_alerts.json` | security alerts |
| `stream_events.json` | events replayed through Kafka |
| `sandbox_policies.json` | versioned sandbox policies |
| `agents.csv`, `tenants.csv`, `tools.csv`, `model_pricing.csv` | reference tables |
| `incident_labels.csv` | held-out labels, used only to score detection |

Column definitions are in [`../docs/data_dictionary.md`](../docs/data_dictionary.md).
