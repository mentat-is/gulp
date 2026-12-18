# win_pe.py

## Overview

The [win_pe plugin](../../src/gulp/plugins/win_pe.py) provides functionality to analyze and extract metadata from Windows PE (Portable Executable) files. It parses PE file structures and converts the extracted information into `GulpDocument` objects for further processing.

> **NOTE**: The plugin extracts the timestamp from the PE file header's TimeDateStamp field.

## PE Format Brief

Portable Executable (PE) is the file format used for executables, object code, DLLs, and other files in Windows.
In this plugin:

- PE file structure is analyzed (headers, sections, imports/exports)
- File type is detected (EXE, DLL, driver)
- Optional entropy checks are performed to detect and flag suspicious patterns
- Timestamps are extracted from the PE header

## Standalone Mode

When used in standalone mode, the win_pe plugin processes PE files directly, extracting their metadata and structure into `GulpDocument` objects.

### Parameters

Use `plugin_name="win_pe"` with the [SDK file upload](../plugins_and_mapping.md#ingestion-plugins).
The following JSON shows the supported custom parameters and their defaults.

```json
{
  "plugin_params": {
    "custom_parameters": {
      "include_relocations": false,
      "entropy_checks": true,
      "keep_warnings": false
    }
  }
}
```

- Enable `include_relocations` for base relocation details.
- Use `entropy_checks` for packing and suspicious-content indicators.
- Enable `keep_warnings` to retain parser warnings.

## GulpDocument

Each valid PE file produces one event. The plugin takes the timestamp from
the PE header and serializes the parser dump into `event.original`.
Enable [file storage](../plugins_and_mapping.md#file-storage) to retain
the original binary. A [stacked plugin](../plugins_and_mapping.md#stacked-plugins)
can further process the generated document dictionary.
