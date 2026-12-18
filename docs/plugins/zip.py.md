# zip.py

The [ZIP plugin](../../src/gulp/plugins/zip.py) creates one `zip_entry` event
per archive member, including directories. It reads the archive's metadata
and treats the ZIP modification time as UTC. Fields include `file.name`,
`file.size`, `file.is_dir` and `hash.crc32`. The plugin stores a description
of the entry in `event.original`.

## Parameters

Set these fields in `plugin_params.custom_parameters`.

| Parameter | Meaning |
| --- | --- |
| `calculate_hash` | Defaults to `false`. When enabled, read nonempty files in blocks and add `hash.sha1`. |
| `password` | Optional password for reading encrypted entries during hashing. Support depends on Python's `zipfile` implementation. |

## Example usage

Use `plugin_name="zip"` with the [SDK upload helper](../plugins_and_mapping.md#ingestion-plugins)
and these parameters to index entry metadata and SHA-1 hashes.

```json
{
  "plugin_params": {
    "custom_parameters": {"calculate_hash": true}
  }
}
```

Leave `plugin_params.compressed` disabled when you want to examine the ZIP
itself. To retain the original archive, enable
[`plugin_params.store_file`](../plugins_and_mapping.md#file-storage).
For custom processing, a [stacked plugin](../plugins_and_mapping.md#stacked-plugins)
receives the converted entry dictionary. Archive member contents are not
included in that dictionary.
