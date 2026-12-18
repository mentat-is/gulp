# Query and import Graylog messages

The built-in Graylog plugin previews and imports messages from all accessible
streams or a selection into a gULP operation. It uses the Graylog Views Search
JSON API. The same integration targets Graylog Open and licensed editions.
A live check on Graylog 7.2.3 matched three native message IDs against
both the preview and imported documents with a two-message page size.
The [integration suite](../../tests/integration/test_query_graylog.py)
uses a simulated Graylog service for repeatable paging and error cases.

## Install and configure

Deploy the core backend and UI together. The backend ships
[`query_graylog`](../../src/gulp/plugins/query_graylog.py),
[`graylog_connection`](../../src/gulp/plugins/extension/graylog_connection.py)
and the [default mapping](../../src/gulp/mapping_files/query_graylog.json).
The UI includes the [Graylog panel](../../gulp-ui/src/plugins/graylog/Graylog.query.tsx)
and its translations. No separate plugin package or license is required.

When upgrading an installation with add-ons, check for old copies of the
Python plugins, their compiled bytecode and the default mapping under
`GULP_WORKING_DIR`. Move superseded copies out of the plugin and mapping
directories to avoid shadowing the built-ins. Preserve any custom mappings
under distinct filenames. Retire the old Graylog UI activation manifest if
installed. Its old filename differs from the built-in panel's logical
filename, `graylog/Graylog.query.tsx`, so both could otherwise be registered.
Keep the existing database and `.first_run_done` marker. Startup reuses
the existing private connection settings.

In GULP's Plugin Configurations, an administrator edits the private `graylog_configuration` shared object. The first startup creates it with the URL and token unset. Later requests use the latest database values. Give the token's Graylog account read access only to streams the GULP users of this integration should be allowed to import.

| Parameter | Value |
| --- | --- |
| `api_base_url` | Full Graylog API base including `/api`, for example `https://graylog.example/graylog/api` behind a proxy. |
| `api_token` | Graylog access token. GULP uses HTTP Basic authentication with the token as username and the literal password `token`. |
| `verify_tls` | Certificate verification, enabled by default. |
| `timeout_seconds` | Timeout for each upstream HTTP request, default 90. |

Keep the settings private to the GULP admin. The plugin does not include credentials in query parameters or stream responses. The shared object is stored in the collaboration database and inherits that database's access controls and storage protection.

## Query and mapping

In **Query External**, select **Graylog**. The first page of streams loads
automatically. Filter by title, navigate pages and select one or more streams.
An empty selection searches the message streams accessible to the shared Graylog
account. That account can have different permissions from your own Graylog login.
Multiple selections use OR. Removing the last selection restores the global scope.
A failed stream lookup leaves the current selection intact. Use **Retry** to
refresh it.

Enter a native Graylog expression such as `source:ubuntu AND application_name:sshd`
or `*` for all matching messages. Select an independent mapping for the result set.
The initial interval covers the last 24 hours. Presets cover 15 minutes, one
hour, 24 hours or seven days. They resolve to fixed dates when selected. Use
**Refresh range** for a new end time or edit **From** and **To** in the displayed
browser time zone. The browser sends UTC boundaries separately from the query.
Going back from Preview restores those exact dates as a custom range.

**History** shows the last ten distinct query strings from successful previews
and completed imports, most recent first. Choosing a query changes only the
text. Reusing an entry moves it to the top after success. The browser stores
these texts in IndexedDB separately for each GULP server, user and operation.
They may contain sensitive search terms. **Clear history** removes the current
list. Storage failures do not block Preview or Run.

With the generic fallback form, enter comma-separated stream IDs or leave the
list empty, provide an absolute date range and select a mapping in Advanced
Plugin Parameters. This form does not provide discovery, presets or history.

Enter an optional **Total message limit** to cap the number of messages the import examines. A blank field or `0` leaves the import uncapped. Preview still has its own cap. The backend plugin selects the total limit editor through its metadata, so this field is also available in the generic form.

For API callers, `GET /graylog/streams` accepts `operation_id`, `page`, `per_page` and an optional `query` to search by title. The response has `streams`, `page`, `per_page` and `total`. It includes readable streams that have been paused. GULP requires read access on the operation for discovery and preview, and ingest access for import.

Submit `POST /query_external` with the operation, websocket and `plugin=query_graylog` in the query parameters. For example:

```json
{
  "q": "application_name:sshd",
  "plugin_params": {
    "custom_parameters": {
      "stream_ids": ["6a0000000000000000000042", "6a0000000000000000000043"],
      "timerange": {"from": "2026-01-01T00:00:00Z", "to": "2026-01-02T00:00:00Z"}
    },
    "mapping_parameters": {"mapping_file": "query_graylog.json", "mapping_id": "default"}
  },
  "q_options": {"preview_mode": true, "preview_mode_max_records": 10}
}
```

Version 2 replaces `stream_id` with `stream_ids`. Convert a single ID to a
one-element array. An empty array or omitted parameter requests global search.
Invalid IDs, null and the old scalar parameter are rejected. The plugin uses
the same Views Search scope for preview, import checks and all subsequent pages.

Every request must specify a mapping ID and a file or inline mappings. To make a customer mapping appear in the UI, associate its metadata with `query_graylog.py`. The packaged mapping uses `source` as `context_name`, `application_name` as `source_name`, `timestamp` as the event time, and `gl2_message_id` as `event.id`. Customer mappings select their own context and source fields. A message without those values is counted as a failed record. Changing streams leaves the mapping selection unchanged. The original message fields and index are preserved as JSON in `event.original`.

Preview and import keep the first hit for each `gl2_message_id` within one
request. Index copies of one message count only once toward the total limit.
Each distinct message counts even if its mapping fails. Graylog's raw hit count
can include index copies. The GULP preview banner counts the returned documents.
Separate imports are independent.

**Cancellation.** When canceled during a search, the worker discards the
returned page and any unsent documents. Writes already in flight may finish.
Previously indexed messages remain in the operation. See
[canceling an import](../plugins_and_mapping.md#canceling-an-import).

Import uses fixed absolute dates and paginates by `gl2_message_id` with offset zero. This requires sortable native message IDs in both modes. If a match lacks a valid cursor or Graylog returns a partial or failed response, GULP reports failure. Earlier records may already be indexed. `q_options.limit` controls the page size, and `total_limit` optionally caps the number of Graylog messages examined. The initial maximum ID bounds the run, but searches over a changing Graylog index do not provide snapshot isolation.

## Verification

Run the backend tests from the repository root. The distribution check uses
an empty working directory. The HTTP tests require a running test backend
with a fresh, disposable operation. Set `GULP_GRAYLOG_TEST_OPERATION` to its
ID and `GULP_BASE_URL` to the server URL. The tests temporarily point the
server-wide connection at a simulated origin on the test runner's loopback
interface and restore it after each test. Run them separately from live queries.

```sh
.venv/bin/python -m pytest -v tests/unit/test_query_graylog_plugin.py
.venv/bin/python -m pytest -v tests/integration/test_query_graylog.py
.venv/bin/python -m pytest -v tests/integration/test_ingestion_cancellation.py -k graylog
cd gulp-ui
npm run check:locales
CI=true npm test -- --runInBand --runTestsByPath \
  src/test/integration/GraylogQuery.test.tsx \
  src/test/integration/PluginConfigurationDetail.dialog.test.tsx \
  src/test/integration/UiPlugins.test.tsx \
  src/test/class/InfoIngestionResync.test.ts
```

For a live comparison, use a dedicated operation and the same account privileges
in Graylog Search. Set identical absolute times. Compare `gl2_message_id` in
Search with `event.id` in GULP for a single stream, two overlapping streams and
the global scope. Include a query with OR, a positive limit and a run without a
limit. Check mapping failures separately. Repeat on Open 6, Open 7 and a licensed
installation. Record versions and results in the development plan.
