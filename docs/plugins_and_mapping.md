# Plugins

Choose the smallest extension point that handles your data. A [mapping](#mapping-101)
can rename or convert fields in an existing parser. Write a Python plugin for new
parsing, enrichment, external queries or API routes. Use a [UI plugin](#ui-plugins)
for React controls. A UI component and its matching Python plugin are deployed
separately.

- [Install and discover plugins](#loading-plugins)
- [Choose a plugin type](#plugin-types)
- [Build and test a custom raw plugin](#build-a-custom-raw-plugin)
- [Plugin lifecycle and concurrency](#architecture)
- [File ingestion](#ingestion-plugins), [cancellation](#canceling-an-import),
  [callbacks](#chunk-ingestion-callbacks) and [file storage](#file-storage)
- [Enrichment](#enrichment-plugins), [external queries](#external-plugins)
  and [extensions](#extension-plugins)
- [Stacked plugins](#stacked-plugins)
- [Mapping selection](#select-a-mapping), [merging](#advanced-mapping)
  and [a complete mapping file](#mapping-file-example)

## Loading plugins

Use the working directory of the **backend process**. It defaults to
`~/.config/gulp` for the account running gULP. For Docker, use the directory
mounted into that container. The following tree shows the installation paths.

```text
$GULP_WORKING_DIR/
  plugins/
    acme_raw.py
    enrich_acme.py
    query_acme.py
    extension/
      acme_routes.py
    ui/
      Acme.json
      Acme/<build_hash>/plugin.js
  mapping_files/
    acme.json
```

Install trusted plugins and their Python dependencies on every backend instance
that can serve or execute the request. Use the same Python environment as
gULP. A plugin runs with the permissions of that process. Keep credentials
out of UI assets and public metadata. Restart the backend processes normally
after installing or replacing Python code so cached modules, workers and
extension routes agree. Keep the existing working directory, database and
`.first_run_done` marker intact. No database reset is part of installation.

### Load order

- Use lowercase module names and pass the filename stem, such as `acme_raw`,
  to the API. The [loader](../src/gulp/plugin.py) checks the working directory
  before the packaged [plugins](../src/gulp/plugins/). Extension lookup uses
  the `extension/` subdirectory of each root.
- Within one directory a bare name prefers `.pyc` over `.py`. An explicit suffix
  selects that file. Move superseded files out of the search paths. Use
  bytecode built for the backend's Python version.
- `plugin_disabled` matches case-insensitive substrings of the resolved module
  stem, including when the loader receives an absolute path. The default
  configuration disables names containing `example`.
- Check `GET /plugin_list` after authentication. Look for the expected
  `filename`, `type`, `custom_parameters` and `data`. Listing imports modules
  and constructs instances with `run_post_init=False`. Check the server logs
  for missing dependencies, invalid metadata and disabled names if a plugin
  is absent. Test the actual entrypoint as well.

## Plugin types

| Python type | Main entrypoint | Reference |
| --- | --- | --- |
| `GulpPluginType.INGESTION` | `ingest_file` or `ingest_raw` | [Windows EVTX](../src/gulp/plugins/win_evtx.py), [raw](../src/gulp/plugins/raw.py) |
| `GulpPluginType.ENRICHMENT` | `enrich_documents`, `enrich_single_document` | [WHOIS](../src/gulp/plugins/enrich_whois.py) |
| `GulpPluginType.EXTERNAL` | `query_external` | [Elasticsearch/OpenSearch](../src/gulp/plugins/query_elasticsearch.py), [Graylog](plugins/query_graylog.md) |
| `GulpPluginType.EXTENSION` | `post_init` | [AI assistant](../src/gulp/plugins/extension/ai_assistant.py), [Graylog connection](../src/gulp/plugins/extension/graylog_connection.py) |

### Ingestion

For common formats, try the [CSV](plugins/csv.py.md), [JSON](plugins/json.py.md),
[regex](plugins/regex.py.md) or [SQLite](../src/gulp/plugins/sqlite.py) parser
with a mapping first. A [stacked plugin](#stacked-plugins) can reuse a parser
and add processing to its results.

### External

Use an [external query plugin](#external-plugins) for a searchable service.
Use a [bridge](integration.md) to push records from another application.

### Extension

An [extension](#extension-plugins) registers routes or subscribes to events at
startup. Install it under `plugins/extension/`.

### Enrichment

An [enrichment plugin](#enrichment-plugins) augments existing indexed documents.

### UI plugins

Build [local source plugins](webui/plugins.md#creating-a-custom-ui-plugin) into
your UI or install [compiled packages](ui_plugin_runtime.md) under `plugins/ui`.
The backend serves runtime assets anonymously. It does not execute the JavaScript.

## Build a custom raw plugin

This example accepts JSON records with a severity prefix in `event.original`.
It extracts the level and message and keeps the original text. It inherits the
raw plugin's packet decoder, mapping support, counters and cancellation handling.
Save the following module as `plugins/acme_raw.py` in a **test** backend's
working directory.

```python
from typing import Any, override

from gulp.api.opensearch.structs import GulpDocument
from gulp.plugins.raw import Plugin as RawPlugin


class Plugin(RawPlugin):
    """Split a severity prefix from raw log messages."""

    @override
    def display_name(self) -> str:
        """Return the label shown in the plugin list."""
        return "ACME raw logs"

    @override
    async def _record_to_gulp_document(
        self, record: dict, record_idx: int, **kwargs: Any
    ) -> GulpDocument:
        """Extract optional LEVEL|message fields before standard raw mapping."""
        original = record.get("event.original")
        if isinstance(original, str):
            level, separator, message = original.partition("|")
            if separator and level.strip():
                record = {
                    **record,
                    "log.level": level.strip().lower(),
                    "message": message.strip(),
                }
        return await super()._record_to_gulp_document(record, record_idx, **kwargs)
```

Start the test backend with this file installed. Run the following script with
the [Python SDK](https://github.com/mentat-is/gulp-sdk) and set `GULP_BASE_URL`,
`GULP_TEST_USER` and `GULP_TEST_PASSWORD` for that backend. The account needs
permission to create operations and ingest and query events. The script creates
a uniquely named operation and leaves it available for inspection.

```python
import asyncio
import os
from uuid import uuid4

from gulp_sdk import GulpClient


async def check_plugin() -> None:
    """Verify discovery, ingestion and indexed fields in a new operation."""
    async with GulpClient(os.environ["GULP_BASE_URL"]) as client:
        await client.auth.login(os.environ["GULP_TEST_USER"], os.environ["GULP_TEST_PASSWORD"])
        plugins = await client.plugins.list()
        assert any(p["filename"] == "acme_raw.py" for p in plugins)
        op = await client.operations.create("acme_" + uuid4().hex[:12])
        print(op.id)
        await client.ensure_websocket()
        result = await client.ingest.raw(
            operation_id=op.id,
            plugin_name="acme_raw",
            data=[{
                "@timestamp": "2026-01-01T00:00:00Z",
                "gulp.context_id": "sensor1",
                "gulp.source_id": "audit",
                "event.original": "WARN|Disk nearly full",
                "event.sequence": 1,
            }],
            params={"last": True},
            wait=True,
        )
        assert result.status == "done"
        page = await client.queries.query_raw_paginate(
            op.id, {"query": {"match_all": {}}}, {"limit": 10, "offset": 0}
        )
        assert page["total_hits"] == 1
        doc = page["docs"][0]
        assert doc["log.level"] == "warn"
        assert doc["message"] == "Disk nearly full"
        assert doc["event.original"] == "WARN|Disk nearly full"


asyncio.run(check_plugin())
```

For another wire format, implement `ingest_raw` on `GulpPluginBase` and call
`await super().ingest_raw(...)` with the original `chunk`, `last`, filter and
parameters. Decode each packet and pass each record to `await self.process_record(...)`.
The [raw protocol](integration.md#completing-raw-requests) distinguishes HTTP
packet acknowledgement from final request completion.

# Architecture

Each Python module exposes a class named `Plugin` derived from
[GulpPluginBase](../src/gulp/plugin.py). Its two abstract methods are
`display_name()` and `type()`. Implement or inherit the entrypoints for your
type. Plugins that call `process_record` also need a record converter.
An extension that only registers routes requires no record converter.

## Plugin internals

- The inherited constructor accepts `path`, `module_name`, `pickled=False` and
  keyword arguments. Keep construction free of registrations and network calls.
  Put runtime setup in `post_init`.
- Optional metadata methods include `desc()`, `version()`, `tags()`, `regex()`,
  `data()`, `custom_parameters()` and `depends_on()`. The loader checks that
  named plugin dependencies exist. Install Python package dependencies separately.
- Declare custom fields with [GulpPluginCustomParameter](../src/gulp/structs.py)
  and pass values in `plugin_params.custom_parameters`. Base initialization
  checks for missing required keys and fills defaults. Validate allowed values
  and combinations in the plugin. Read them from
  `self._plugin_params.custom_parameters` after calling the base entrypoint.
- Use `await GulpPluginBase.load(...)` for a plugin you load yourself and
  `await plugin.unload()` in a `finally` block. gULP owns the lifetime of the
  instance it passed the request to.

### Multiprocessing and concurrency

Queued ingestion and external query work runs in workers. Previews can run in
the API process. Keep request state on the instance and use the provided
`AsyncSession` only within its owning task. Open a separate session for
independent background work.

- Use `GulpServer.spawn_bg_task(coro, name=task_name)` for a coroutine in
  the current process. A duplicate active name prevents a second task from
  starting. The process tracks these tasks and awaits cancellation at shutdown.
- Offload blocking reads to `GulpProcess.get_instance().thread_pool` with
  `asyncio.get_running_loop().run_in_executor(...)`. See the
  [JSON parser](../src/gulp/plugins/json.py).
- Only the main process can call
  `await GulpServer.get_instance().spawn_worker_task(func, *args, wait=True)`.
  Pass a serializable async callable and arguments. Keep sessions and open
  connections in their owning process.

### Ingestion plugins

Follow [win_evtx.py](../src/gulp/plugins/win_evtx.py) for the full file
signature and [raw.py](../src/gulp/plugins/raw.py) for a byte stream.

1. Choose defaults with `self._ensure_plugin_params(...)` when needed. Call
   the matching base entrypoint once. It initializes the request, custom
   parameters and mappings.
2. Parse the source. Call `await self.process_record(record, record_idx, flt=flt)`
   for each record. Stop when it returns `False`, including at the preview limit.
   Let request and source cancellation exceptions propagate.
3. The engine calls `_record_to_gulp_document` inside `process_record`. Map
   fields using `await self._process_key(key, value, fields, **kwargs)` and
   merge the returned fields. Return a [GulpDocument](../src/gulp/api/opensearch/structs.py),
   a document dictionary, a list of documents or `None` to skip a record.
   Preserve the source text and a stable event sequence.
4. The engine buffers documents or collects them for preview. Leave the final
   flush, statistics and completion messages to the caller in the
   [ingestion API](../src/gulp/api/server/ingest.py). A file preview has no
   persisted request statistics.

To try the file examples, save the sample input and the accompanying JSON
parameters in separate files. The following helper takes an authenticated
SDK client, a test operation ID, a plugin name and those two paths. Call it
inside an async function, for example
`await upload(client, op.id, "csv", "audit.csv", "params.json")`.

```python
import json
from pathlib import Path

from gulp_sdk import GulpClient


async def upload(
    client: GulpClient, operation_id: str, plugin: str, path: str, params_path: str
) -> None:
    """Upload a file with the SDK parameters from a JSON file."""
    await client.ensure_websocket()
    result = await client.ingest.file(
        operation_id=operation_id,
        plugin_name=plugin,
        file_path=path,
        params=json.loads(Path(params_path).read_text(encoding="utf-8")),
        wait=True,
    )
    assert result.status == "done"
```

#### canceling an import

`PATCH /request_cancel` acknowledges cancellation before a worker necessarily
stops. The shared ingestion path checks the current PostgreSQL status once per
nonempty batch, after pre-ingest listeners and before submitting the bulk to
OpenSearch. The check reads the status column directly because a worker may
retain a request object across commits. It adds no per-record database calls.

On cancellation, unsent documents are discarded, including any partial final
batch. A bulk already in flight can finish. Accepted documents remain indexed
and contribute to `records_ingested` once. The normal stats update also detects
cancellation during a bulk, so the worker can stop without another lookup.
For a running single-source file import, wait for `source_processed` to reach
one before comparing final counters and indexed documents. The cancellation
response and `time_finished` alone can precede this update.

#### Chunk ingestion callbacks

A request-local `GulpPluginParameters._chunk_ingestion_callback` is an internal
Python callback. It cannot be set in REST JSON. The worker awaits it with the
session and accepted documents, plus `index`, `req_id`, `ws_id`, `user_id` and
`operation_id` as keywords. This also applies to the upper layers of a stack.

For a global listener, see [example_chunk_callbacks.py](../src/gulp/plugins/example/example_chunk_callbacks.py).
Subscribe in the main process. gULP snapshots listener presence when each
source initializes. It avoids constructing events with no matching listener.
Document delivery over the notification WebSocket is independent of subscriptions.

- `GulpCoreEvent.CHUNK_PRE_INGEST` runs before the bulk write. The worker
  waits up to 30 seconds. A listener receives `event.data` with the chunk,
  index, IDs, plugin and optional filter. Return `None` to preserve it or
  return a replacement dictionary with a `chunk` list of document dictionaries.
- `GulpCoreEvent.CHUNK_POST_INGEST` reports accepted documents after the
  WebSocket delivery step and request-local callbacks. The worker publishes
  the event without waiting for listener results.

#### File storage

Set `plugin_params.store_file` to `true` for file ingestion when investigators
need the original binary. A plugin that always stores files can call
`plugin_params = self._ensure_plugin_params(plugin_params)` and set
`plugin_params.store_file = True` before calling `super().ingest_file`.
The engine starts an S3-compatible upload during initialization and waits
for the task before unloading the plugin. Documents refer to the stored
object through `gulp.storage_id`, even when the mapping changes their context
or source. Preview and raw ingestion skip this upload.

### Enrichment plugins

The base class implements both `enrich_documents` and the singular
`enrich_single_document`. Override the entrypoints when you need extra
validation, filtering or initialization. Delegate shared processing to the
corresponding base methods.

Implement `_enrich_documents_chunk` to process the list of document dictionaries.
Respect requested fields and the operation scope. Pass the enriched list and
the original callback arguments to `await super()._enrich_documents_chunk(...)`
so upper plugins can process the result. See the [small enrichment example](../src/gulp/plugins/example/enrich_example.py)
and [WHOIS](../src/gulp/plugins/enrich_whois.py) for a complete implementation.

### External plugins

Implement `query_external` and call `await super().query_external(...)` first.
The base method initializes the plugin, including mappings and preview state.
Open the remote client, translate the query if necessary, page through results
and call `await self.process_record(...)` for each record. Stop on `False`.
Close the remote client on success, failure and cancellation. Avoid treating
a failed page as a successful end of results.

| Mode | Plugin return value | Client result |
| --- | --- | --- |
| Preview | `(total_hits, self.preview_chunk())` | HTTP response with preview documents |
| Import | `(processed_count, total_hits)` | Pending request followed by progress and final statistics |

See [query_elasticsearch.py](../src/gulp/plugins/query_elasticsearch.py) for
the basic interface and [query_graylog.py](../src/gulp/plugins/query_graylog.py)
for server-managed credentials, page boundaries and cancellation checks.
A plugin may expose `{"query_options_mode": "total_limit"}` from `data()`
to opt into the [total limit editor](ui_plugin_runtime.md#external-query-parameter-panels).
The plugin implements the limit when fetching results.

#### Call external plugins

Use `POST /query_external`. Pass `operation_id`, `ws_id` and the `plugin` name
as query parameters. The JSON body contains the source-specific `q`,
`plugin_params` and `q_options`. Set `q_options.preview_mode` for a preview.
Provide inputs in `plugin_params.custom_parameters` and mapping choices in
`plugin_params.mapping_parameters`. Follow the selected plugin's connection
model. See the [Graylog request](plugins/query_graylog.md#query-and-mapping)
and [Elasticsearch/OpenSearch request](plugins/query_elasticsearch.md).

### Extension plugins

Use `GulpPluginType.EXTENSION` and implement `async def post_init(self, **kwargs)`.
Guard route registration and subscriptions with `self.is_running_in_main_process()`.
Keep initialization safe when a worker reconstructs the plugin. Use the
[AI assistant](../src/gulp/plugins/extension/ai_assistant.py) as a reference.
The [Graylog connection extension](../src/gulp/plugins/extension/graylog_connection.py)
shows how to register a route, authenticate the caller, check operation access
and delegate a request to another plugin.

#### ADVANCED: registering and emitting events from extension plugins

Import `events`, `GulpCoreEvent`, `GulpEvent` and `GulpEventReply` from
[gulp.events](../src/gulp/events.py). In the main-process branch of
`post_init`, call `events.subscribe(self, [GulpCoreEvent.USER_LOGIN, "acme.changed"])`.
Implement `async def on_event(self, event: GulpEvent)`. Plugin unload
unsubscribes the listener automatically.

- Emit a notification with `await events.emit("acme.changed", data={"value": 1})`.
  Custom names are lowercase and namespaced. Main and worker processes can
  emit events. Listeners execute in the main process.
- Add `wait=True` to obtain a `GulpEventResult`. The default timeout is
  30 seconds. Listeners run in order. A dictionary replaces the data for
  the next listener. A `GulpEventReply(result=..., stop=True)` also stops
  the chain. Waited broadcasts are unsupported.
- Redis Pub/Sub provides at-most-once delivery. Notifications have no durable
  retry queue. See the [custom event example](../src/gulp/plugins/example/example_custom_internal_event.py).

## Stacked plugins

Reuse a parser or enrichment implementation with
`await self.setup_stacked_plugin("csv")` or the appropriate lower plugin
name. The upper and lower plugins must have the same type. Stacking supports
ingestion, enrichment and external query plugins. See
[stacked_example.py](../src/gulp/plugins/example/stacked_example.py) and
[Chrome history over SQLite](../src/gulp/plugins/chrome_history_sqlite_stacked.py).

### Flow in stacked plugins

1. Initialize the upper plugin through its base entrypoint. Load the lower
   instance with `setup_stacked_plugin` and delegate to its entrypoint.
2. The lower parser produces documents. The upper
   `_record_to_gulp_document` receives a **dictionary** for each converted
   document and returns a dictionary with the desired changes. For enrichment
   the corresponding hook is `_enrich_documents_chunk`.
3. Release the lower instance with `await lower.unload()` in a `finally`
   block. Let the engine flush the stack's shared buffer.

`plugin_params.stacked_plugin` overrides the lower plugin selected by the
outermost plugin. Keep the replacement compatible with the expected input
and parameters. For direct use of a parser without automatic stacking,
see how [mbox.py](../src/gulp/plugins/mbox.py) uses `load_plugin_direct` with
[eml.py](../src/gulp/plugins/eml.py).

# Mapping 101

A mapping associates input keys with event fields. Prefer existing ECS field
names when they describe the data. Use a distinct namespace for custom
fields. A mapping can be sufficient for a new CSV, JSON, SQLite or regex
source without writing a Python parser.

## Mapping files

Store a UTF-8 JSON file in `$GULP_WORKING_DIR/mapping_files/`. Use strict
JSON without comments or trailing commas. The top-level `metadata.plugin`
array identifies compatible plugins for discovery. The UI groups files
under the first plugin name and matches its `.py` and `.pyc` variants.
The `mappings` object maps IDs to [GulpMapping](../src/gulp/api/mapping/models.py)
definitions. Check the installed filenames and IDs with `GET /mapping_file_list`.

### Select a mapping

Pass these parameters for a JSON Lines file and the [mapping below](#mapping-file-example).
For an SDK file upload, this object is the `params` argument of `client.ingest.file`.

```json
{
  "plugin_params": {
    "custom_parameters": {"mode": "line"},
    "mapping_parameters": {
      "mapping_file": "acme.json",
      "mapping_id": "audit"
    }
  }
}
```

Set `mapping_id` explicitly when a file contains several mappings. The shared
loader defaults to the first mapping when the ID is omitted. Individual
plugins can impose additional rules. For example, Graylog requires an ID
and either a mapping file or inline mappings.

### Mapping files load order

Use the filename relative to the mapping root. gULP checks the working
directory before its [packaged mappings](../src/gulp/mapping_files/).
Use distinct filenames to keep custom mappings separate from built-ins.

## Advanced mapping

The [mapping loader](../src/gulp/api/mapping/mapping_utils.py) combines options
inside `plugin_params.mapping_parameters` in this order.

1. Nonempty inline `mappings` select the base definitions in preference to
   `mapping_file`. Each object key is a mapping ID.
2. `additional_mapping_files` is an ordered list of `[filename, mapping_id]`
   pairs. The loader merges each selected mapping's **fields** into the base.
3. `additional_mappings` is an object of named inline mappings. Their fields
   are merged last. A later definition for the same source key replaces the
   earlier field definition. Mapping-level settings stay with the base.

This example extends the file below and converts a text port to an integer.

```json
{
  "mapping_file": "acme.json",
  "mapping_id": "audit",
  "additional_mappings": {
    "network": {
      "fields": {
        "port": {"ecs": "destination.port", "force_type": "int"}
      }
    }
  }
}
```

### Context and source

Each event belongs to one operation, context and source. File ingestion
normally provides a context and derives the source from the file. For
external queries and raw packets, plan how to populate both IDs.
Use `GulpMappingField.is_gulp_type` on an input field to select
`context_name`, `context_id`, `source_name` or `source_id`. A name resolves
or creates a named object. An ID selects the identifier directly. A routing
field can also populate an ECS field. Process the context before its source.
`default_context` and `default_source` provide fallback names when a converted
document lacks these IDs. A document still missing either ID is skipped.

### Mapping file example

Save this file as `acme.json` and ingest a line such as
`{"time":"2026-01-01T00:00:00Z","host":"sensor1","action":"open","direction":"IN","port":"443"}`
using the `json` plugin. The event has `event.action` set to `open` and
`network.direction` set to `inbound`. With the default server settings
the extra `port` field remains a string under `gulp.unmapped`. The
[additional mapping](#advanced-mapping) converts it to `destination.port`.

```json
{
  "metadata": {"plugin": ["json.py"]},
  "mappings": {
    "audit": {
      "agent_type": "acme",
      "event_code": "audit",
      "default_encoding": "utf-8",
      "fields": {
        "time": {"ecs": "@timestamp", "is_timestamp": "generic"},
        "host": {"ecs": "host.name"},
        "action": {"ecs": "event.action"},
        "direction": {"ecs": "network.direction"}
      },
      "value_aliases": {
        "network.direction": {"default": {"IN": "inbound", "OUT": "outbound"}}
      }
    }
  }
}
```

Define `value_aliases` by **output field name**. For a mapped field, use
its ECS destination. The plugin looks up the current record type and falls
back to `default` when that type has no alias table. Values stored under
`gulp.unmapped` keep their original content. Setting `unmapped_as_is` to
`true` on the mapping keeps extra fields at the top level, where aliases
can target their original names. Both the server's
`ingestion_allow_unmapped_fields` and the request's
`plugin_params.override_allow_unmapped_fields` must allow extra fields.

The [field model](../src/gulp/api/mapping/models.py) and
[processing helpers](../src/gulp/api/mapping/mapping_utils.py) cover additional options.

| Option | Use |
| --- | --- |
| `include`, `exclude` | Limit the input keys passed through the mapping. Exclusion takes precedence. |
| `ecs` | Map one source key to a field name or a list of target names. |
| `flatten_json` | Flatten a nested JSON value and map its dotted keys. |
| `force_type`, `multiplier` | Convert a scalar to `str`, `int` or `float` and scale numeric values. |
| `is_timestamp`, `timestamp_format` | Use `generic`, `chrome` or `windows_filetime`. A custom format can parse a generic time. Map the main time to `@timestamp`. |
| `extra_doc_with_event_code` | Create an additional event for another timestamp. Set the main mapping's `event_code` and map its primary timestamp. See [MFTECmd](../src/gulp/mapping_files/mftecmd_csv.json). |
| `value_aliases` | Translate mapped values by destination name, using the default table or a plugin-specific record type. |
| `unmapped_as_is` | Keep unmapped fields at the top level when permitted. Otherwise the shared mapper normally puts them under `gulp.unmapped`. Check [raw ingestion](integration.md#the-raw-plugin) for its own defaults. |

A mapping file can also include top-level `sigma_mappings` to associate a
Sigma log source service with `service_field` and `service_values`. See
[windows.json](../src/gulp/mapping_files/windows.json) for working definitions.
