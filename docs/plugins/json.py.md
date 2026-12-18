# json.py

The [JSON plugin](../../src/gulp/plugins/json.py) ingests JSON records from a
file. It flattens nested keys before applying the selected mapping. For
example, map `device.name` for the nested input `{"device":{"name":"sensor1"}}`.

## Parameters

Set these fields in `plugin_params.custom_parameters`.

| Parameter | Values |
| --- | --- |
| `mode` | `line` (default) reads one JSON object per line. `list` reads a top-level array of objects. `dict` reads the object or array values of a top-level dictionary. |
| `keys` | In dictionary mode, optionally select top-level keys, for example `["events"]`. |

Use `default_encoding` in the selected mapping to change the UTF-8 default.
Map a source field to `@timestamp`. Specify `timestamp_format` on that
field if necessary. See the [complete file mapping](../plugins_and_mapping.md#mapping-file-example)
and [Hindsight mapping](../../src/gulp/mapping_files/hindsight_jsonl.json).

## Example usage

Save this record as one line in `audit.jsonl`.

```json
{"time":"2026-01-01T00:00:00Z","device":{"name":"sensor1"},"action":"open"}
```

Use `plugin_name="json"` and the following `params` with the
[SDK file upload](../plugins_and_mapping.md#ingestion-plugins).

```json
{
  "plugin_params": {
    "custom_parameters": {"mode": "line"},
    "mapping_parameters": {
      "mappings": {
        "audit": {
          "fields": {
            "time": {"ecs": "@timestamp"},
            "device.name": {"ecs": "host.name"},
            "action": {"ecs": "event.action"}
          }
        }
      }
    }
  }
}
```

The indexed document should have `host.name` equal to `sensor1` and
`event.action` equal to `open`. For additional processing after conversion,
use a [stacked plugin](../plugins_and_mapping.md#stacked-plugins).
