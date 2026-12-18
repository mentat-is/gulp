# regex.py

The [regex plugin](../../src/gulp/plugins/regex.py) applies Python's
`re.match` semantics to each input line. Matching starts at the beginning
of the line. The parser logs a warning and skips lines that do not match.
It passes named capture groups to the mapping engine and preserves the
original line in `event.original`.

## Parameters

Set these fields in `plugin_params.custom_parameters`.

| Parameter | Meaning |
| --- | --- |
| `regex` | Supply a pattern containing the lowercase named group `(?P<timestamp>...)`. |
| `flags` | Integer Python regular expression flags. The default is `0`. Use `2` for case-insensitive matching. |
| `timestamp_format` | Optional `datetime.strptime` format for the captured timestamp. Omit for a supported timestamp such as ISO 8601. |

The plugin consumes `timestamp` directly. Map the remaining named captures
using `plugin_params.mapping_parameters`. Set `default_encoding` on the
selected mapping to change the UTF-8 default.

## Example usage

Save this line in `audit.log`.

```text
2026-01-01T00:00:00Z WARN Disk nearly full
```

Use `plugin_name="regex"` and the following `params` with the
[SDK file upload](../plugins_and_mapping.md#ingestion-plugins).
The backslashes are escaped for JSON.

```json
{
  "plugin_params": {
    "custom_parameters": {
      "regex": "(?P<timestamp>\\S+) (?P<level>\\w+) (?P<text>.*)"
    },
    "mapping_parameters": {
      "mappings": {
        "audit": {
          "fields": {
            "level": {"ecs": "log.level"},
            "text": {"ecs": "message"}
          }
        }
      }
    }
  }
}
```

Verify that `log.level` is `WARN` and `message` is `Disk nearly full`.
For a [stacked parser](../plugins_and_mapping.md#stacked-plugins) that uses
this plugin, see [TeamViewer](../../src/gulp/plugins/teamviewer_regex_stacked.py).
