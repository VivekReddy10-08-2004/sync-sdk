# Sync SDK examples

Run these from the repository root with Python 3.12+ and `uv`.

| Example | Command | What to check |
| --- | --- | --- |
| [SQLite task sync](pluggable_tasks.py) | `uv run --locked --extra sqlite python examples/pluggable_tasks.py` | Both sides show the task title. The server output also shows a private field. |
| [Tenant gateway](tenant_gateway.py) | `uv run --locked --extra gateway python examples/tenant_gateway.py` | Each tenant syncs its own record, despite sharing a record ID. |

Use the [YAML example files](configuration/) with the [configuration guide](../docs/configuration.md).
Import the [Grafana dashboard](observability/) through the [observability guide](../docs/observability.md#connect-to-grafana).
