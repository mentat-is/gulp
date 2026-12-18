# csv.py

The [CSV plugin](../../src/gulp/plugins/csv.py) reads column names from
the header row, removes a leading byte order mark from keys and passes
nonempty values to the mapping engine. Map the timestamp column to
`@timestamp` and use the exact column names in your mapping.

## Parameters

Set these fields in `plugin_params.custom_parameters`.

| Parameter | Meaning |
| --- | --- |
| `delimiter` | One field separator character. The default is a comma. Set it explicitly for tab-separated files, even when selecting a dialect. |
| `dialect` | Python CSV dialect, default `excel`. Other registered dialects include `excel-tab` and `unix`. |
| `field_size_limit` | Maximum field size accepted by the reader. The default is 2,097,152. |

Set `default_encoding` on the selected mapping to change the UTF-8 default.
Use [file storage](../plugins_and_mapping.md#file-storage) if you need to
retrieve the original file. The parser reconstructs event text from the row.

## Example usage

Save these two lines in `audit.csv`.

```csv
time,host,action
2026-01-01T00:00:00Z,sensor1,open
```

Use `plugin_name="csv"` and the following `params` with the
[SDK file upload](../plugins_and_mapping.md#ingestion-plugins).

```json
{
  "plugin_params": {
    "custom_parameters": {"delimiter": ","},
    "mapping_parameters": {
      "mappings": {
        "audit": {
          "fields": {
            "time": {"ecs": "@timestamp"},
            "host": {"ecs": "host.name"},
            "action": {"ecs": "event.action"}
          }
        }
      }
    }
  }
}
```

Verify that the indexed document has `host.name` equal to `sensor1`
and `event.action` equal to `open`.

## Available mappings

See the [packaged mappings](../../src/gulp/mapping_files/), including
[MFTECmd](../../src/gulp/mapping_files/mftecmd_csv.json),
[Autopsy USB devices](../../src/gulp/mapping_files/autopsy_usbdevices.json),
[JLECmd](../../src/gulp/mapping_files/jlecmd_csv.json),
[LECmd](../../src/gulp/mapping_files/lecmd_csv.json),
[PECmd](../../src/gulp/mapping_files/pecmd_csv.json) and
[SrumECmd](../../src/gulp/mapping_files/srumecmd.json).
Use the [stacked CSV example](../../src/gulp/plugins/example/stacked_example.py)
when the converted row needs additional processing.
