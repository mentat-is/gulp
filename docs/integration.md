- [integrate with other applications](#integrate-with-other-applications)
  - [gulp bridges](#gulp-bridges)
  - [the raw plugin](#the-raw-plugin)
    - [using a custom raw ingestion plugin](#using-a-custom-raw-ingestion-plugin)
  - [flow](#flow)
    - [completing raw requests](#completing-raw-requests)

# integrate with other applications

## gulp bridges

while integration with an external application may be done using an [external plugin](./plugins_and_mapping.md#external-plugins), this may not be possible due to the external application not exposing a proper API or method to access the data.

so, it is possible to create a `bridge` between gulp and the external application using custom methods (depending on the source) to access the data and then feed it to gulp via the `REST API`.

> ideally, a gulp bridge should be a `microservice` running alongside gulp, possibly exposing itself an API for integration.

this guide explains how to perform the integration leveraging the `/ingest_raw` and/or the WebSocket endpoint `/ws_ingest_raw` to feed the data from a `gulp bridge`.

> for further documentation, read the [bridge manager plugin documentation](./plugins/bridge_manager.md) and the [bridge manager source code](../src/gulp/plugins/extension/bridge_manager.py).
> You can find an example of bridge code and its documentation [here](https://github.com/mentat-is/gulp-bridge-example)
> also check the [Python SDK](https://github.com/mentat-is/gulp-sdk) for API reference.

## the raw plugin

when ingesting data using the [/ingest_raw](../src/gulp/api/server/ingest.py) API or [/ws_ingest_raw](../src/gulp/api/server/ws.py) WebSocket, by default the [raw plugin](../src/gulp/plugins/raw.py) plugin is used and it expects data chunks as **lists of dictionaries in the GulpDocument format**.

these dictionaries should be created by your agent or bridge application and must include all the required fields in a [GulpDocument](../src/gulp/api/opensearch/structs.py).

> **GULP will not transform these documents**: it will only recreate the `_id` field and, if needed, create `GulpContext` and `GulpSource` objects from the `gulp.context_id` and `gulp.source_id` fields if they do not already exist.

### using a custom raw ingestion plugin

if you need to ingest i.e. custom binary chunks, you can implement your own plugin to process those bytes or structures as needed and use it in place of the `raw` plugin: just set the `plugin` parameter in both `/ingest_raw` or `/ws/ingest_raw`.

## flow

as specified above, GULP supports real-time and batch ingestion of data from external sources via:

- **REST API** (`/ingest_raw`): For sending data chunks via HTTP POST requests.
- **WebSocket** (`/ws_ingest_raw`): For streaming data in real-time.

REST producers sending multiple chunks with one request id can set
`wait=true` on each `/ingest_raw` call. The response then waits for
that chunk to finish, providing backpressure and preserving chunk order. The
response has `status=success` and `data.last` identifies the final chunk. The
default remains asynchronous (`false`) and returns `status=pending`.

below is a diagram illustrating the typical data flow for ingestion using a `bridge`:

```mermaid
graph TD
    A[Gulp Bridge] -- HTTP POST /ingest_raw --> B(GULP REST API)
    A -- WebSocket /ws_ingest_raw --> C(GULP WebSocket API)
    B -- Ingests Data --> D[GULP Core]
    C -- Streams Data --> D
    D -- Indexes & Processes --> E[GULP Datastore]
    A[Gulp Bridge] <==fetch data==> F[External Source]
```

examples are provided in the integration test code:

- [/ingest_raw](../tests/integration/test_ingest.py)
- [raw plugin mapping behavior](../tests/integration/test_raw_plugin.py)
- [raw completion across batches and packets](../tests/integration/test_raw_completion.py)
- [/ws_ingest_raw disconnect behavior](../tests/integration/test_ws_ingest_raw_disconnect.py)

> for `/ws/ingest_raw`, [here is the detailed inner working of the endpoint](../src/gulp/api/server/ws.py#async_def_ws_ingest_raw_handler)

### completing raw requests

Send `last=true` on the final packet for a request. A single packet can span
multiple OpenSearch batches. On `/ws_ingest_raw`, the worker keeps the same
source across packets and finalizes it once. Disconnecting before the last
packet fails the request. REST producers can also close an open request
through `/request_set_completed`.

The notification websocket distinguishes document delivery from request
completion. A final `docs_chunk` can be empty when the last batch was full.
Periodic `ingest_raw_progress` messages have `last=false` and `status=ongoing`.
The worker publishes the terminal progress message with `last=true` and the
request outcome after finalizing the statistics. On success, OpenSearch has
refreshed the index and all accepted documents are searchable. Consumers
can also use the terminal `stats_update` for the same request ID.
