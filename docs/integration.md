- [integrate with other applications](#integrate-with-other-applications)
  - [gulp bridges](#gulp-bridges)
  - [the raw plugin](#the-raw-plugin)
    - [using a custom raw ingestion plugin](#using-a-custom-raw-ingestion-plugin)
  - [flow](#flow)
    - [completing raw requests](#completing-raw-requests)

# integrate with other applications

## gulp bridges

An [external query plugin](plugins_and_mapping.md#external-plugins) lets
gULP pull data from a searchable service. A bridge pushes data from an
external application, a local agent or a sensor. It can submit batches
over HTTP or stream packets over a WebSocket.

To let gULP start and stop your bridge's tasks, implement the
[Bridge Manager callbacks](plugins/bridge_manager.md#building-a-bridge).
See the [server implementation](../src/gulp/plugins/extension/bridge_manager.py)
and [example bridge](https://github.com/mentat-is/gulp-bridge-example).

## the raw plugin

The default [raw plugin](../src/gulp/plugins/raw.py) decodes each packet as a
UTF-8 JSON array of records. For the default mapping, supply `@timestamp`,
`gulp.context_id` and `gulp.source_id`. Include `event.original` and a stable
`event.sequence` when available. The plugin can create missing contexts and
sources and builds a [GulpDocument](../src/gulp/api/opensearch/structs.py)
for each record.

The plugin flattens nested objects, preserves arrays and applies
[`plugin_params.mapping_parameters`](plugins_and_mapping.md#select-a-mapping).
When replacing the default mapping, include routing fields for the context and
source. By default, unmapped fields remain at the top level. Set
`plugin_params.custom_parameters.allow_unmapped` to `true` to route them
under `gulp.unmapped` when the server allows unmapped fields.

### using a custom raw ingestion plugin

For custom records, start with the [runnable raw plugin](plugins_and_mapping.md#build-a-custom-raw-plugin).
For a binary format, implement `ingest_raw` to decode each packet. Set
`plugin` in the query parameters of `POST /ingest_raw` or in the JSON packet
header on `/ws_ingest_raw`. Send the corresponding bytes after the header.

## flow

For **HTTP**, send `POST /ingest_raw` with the Gulp `token` header and
`operation_id`, `ws_id`, `req_id`, `plugin` and `last` in the query string.
Use the same request ID for all packets of one import. Include two multipart
parts, a JSON `payload` with content type `application/json` (an empty object
uses the defaults) and the packet bytes in `f` with content type
`application/octet-stream`.

REST producers sending multiple chunks with one request id can set
`wait=true` on each `/ingest_raw` call. The response then waits for
that chunk to finish, providing backpressure and preserving chunk order. The
response has `status=success` and `data.last` identifies the final chunk. The
default remains asynchronous (`false`) and returns `status=pending`.

For **WebSocket** ingestion, open `/ws_ingest_raw` with an account that has
ingest permission and follow the [packet model](../src/gulp/api/ws_api.py).

1. Send a JSON text frame containing `token` and a unique `ws_id`. Wait for
   the `ws_connected` acknowledgement.
2. Send a JSON text frame with `operation_id`, the operation's `index`,
   `ws_id`, `req_id`, `plugin` and `last`. Include `plugin_params` and `flt`
   here when needed.
3. Immediately send a binary frame containing the packet bytes. Repeat the
   header and binary frame for each packet, keeping the operation and
   request ID stable. After the final packet, let the server close the socket.

```mermaid
graph TD
    A[Gulp Bridge] -- HTTP POST /ingest_raw --> B(GULP REST API)
    A -- WebSocket /ws_ingest_raw --> C(GULP WebSocket API)
    B -- Ingests Data --> D[GULP Core]
    C -- Streams Data --> D
    D -- Indexes & Processes --> E[GULP Datastore]
    A[Gulp Bridge] <==fetch data==> F[External Source]
```

The integration tests show how to implement each flow.

- [/ingest_raw](../tests/integration/test_ingest.py)
- [raw plugin mapping behavior](../tests/integration/test_raw_plugin.py)
- [raw completion across batches and packets](../tests/integration/test_raw_completion.py)
- [/ws_ingest_raw disconnect behavior](../tests/integration/test_ws_ingest_raw_disconnect.py)

See the [WebSocket handler](../src/gulp/api/server/ws.py) for the packet sequence.

### completing raw requests

Send `last=true` on the final packet for a request. A single packet can span
multiple OpenSearch batches. On `/ws_ingest_raw`, the worker keeps the same
source across packets and finalizes it once. Disconnecting before the last
packet fails the request. REST producers can also close an open request
through `PATCH /request_set_completed`.

The notification websocket distinguishes document delivery from request
completion. A final `docs_chunk` can be empty when the last batch was full.
Periodic `ingest_raw_progress` messages have `last=false` and `status=ongoing`.
The worker publishes the terminal progress message with `last=true` and the
request outcome after finalizing the statistics. On success, OpenSearch has
refreshed the index and all accepted documents are searchable. Consumers
can also use the terminal `stats_update` for the same request ID.
