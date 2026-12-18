# Graylog external query development plan

- [x] Implement shared connection settings, stream discovery and JSON retrieval.
- [x] Implement explicit customer mappings and integration with GULP ingestion.
- [x] Build the Graylog UI plugin and generic-form fallback.
- [x] Run automated tests with simulated Graylog responses and document the results.
- [x] Register the dedicated form through the generic UI slot and select the total limit editor through backend metadata.
- [ ] Validate the connection, search compatibility and cursor behavior on live Graylog Open 6 and 7 and an edition with a license.

The same plugin uses the Graylog Views Search JSON API on every edition. Import pages advance by the indexed Graylog message ID within a fixed absolute time range. Graylog supplies the stream scope separately from the query text. The user selects a mapping file and mapping ID independently of stream selection. The included mapping routes `source` to the GULP context and `application_name` to the GULP source.

## Core distribution

- [x] Ship the query plugin, connection extension, mapping, tests and guide
  in gULP. Keep the existing connection ID and external query API.
- [x] Group the form, manifest and all 18 catalogs under
  `gulp-ui/src/plugins/graylog/`. The initial layout used the plugin root.
  The locale loader and validation script now search subdirectories too,
  so the whole plugin can live together without a separate build.
- [x] Move the form test into the host integration suite. Load the source
  with Jest and the host SDK alias. Check the real manifest and query field.
- [x] Check the Python wheel contents and resolve both plugins and the mapping
  with empty add-on directories. Build the production UI without paid sources.
- [x] Compare three native IDs on Graylog 7.2.3 with a two-record page size
  and a total limit of three. Preview and the imported OpenSearch documents
  matched all three IDs. One stream was accessible on this installation.
- [x] Repeat the cancellation case without changing its assertion or the
  plugin behavior.
- [x] Complete the regression suites and record failures and skips.
- [ ] Complete the [live checklist](query_graylog.md#verification) across
  editions, including overlapping streams.

## Core verification on 2026-12-18

The public UI build included the Graylog panel without the paid checkout.
TypeScript and the locale checks passed. The separate paid UI build produced
ten packages, all unrelated to Graylog.

After moving the panel into `src/plugins/graylog/`, the 45 focused UI tests
passed again. The public production bundle included the nested manifest,
source entry and all 18 catalogs. The full public suite reproduced exactly
the four failing suites and nine failed assertions listed below.

| Test group | Result |
| --- | --- |
| Graylog UI and host integration | 45 passed, including 5 form tests |
| Graylog backend | 6 unit and 9 integration tests passed. Cancellation failed on the development backend. All 10 integrations passed in isolation. |
| Core Python unit tests | 541 passed, including the Graylog unit tests |
| Core Python integration tests | 183 passed, 2 failed, 1 live Prometheus test excluded |
| Paid Python unit tests | 110 passed |
| Paid Python integration tests | 21 passed, 1 failed, 9 skipped |
| Paid Story UI integration | 17 passed |
| Full public UI | 391 passed, 9 failed, 2 additional suites could not load |

The Graylog rows are subsets of the core and UI totals. Each test is counted
once, using its last result. The live comparison used Graylog 7.2.3 and a
30-day interval. All three native message IDs matched across Graylog,
preview and OpenSearch. The test operation was removed and the original
connection settings were verified.

### Core pagination and test environment

[`test_query_raw_paginate_supports_deep_offset_and_stable_pit_jumps`](../../tests/integration/test_queries.py#L165)
raised `NameError` when constructing `GulpClient`. The test lacks an import
in scope and stopped before the first API call. A separate run reproduced
the error. Deep pagination was therefore unverified by this case.

The initial general run had 168 passes, two failures and three skips.
The Docker mount and Nginx routing tests passed with access to the Docker
daemon. The Nginx test also required readable temporary files and passed
with `umask 022` after a timeout with `077`. The browser tests initially
skipped for missing configuration and passed with Chromium and the test UI.
The internal event and Graylog suites ran separately. The live
`test_prometheus_websocket_metrics_are_exposed` check was excluded.

### Graylog cancellation

[`test_graylog_cancellation_between_pages`](../../tests/integration/test_query_graylog.py#L475)
failed on both runs against the original development backend. The request
was canceled, but `records_ingested` was 3 and the assertion expected 2.
On the second run, a separate query four seconds after the test found
4 documents in the new operation. The trace below explains the discrepancy.

The first four runs in isolation passed the assertion. A subsequent trace
reproduced the extra documents even when the assertion passed. The test
uses simulated Graylog responses. The separate real Graylog comparison
covered discovery, preview and import.

The multi-instance test launcher normally resets collaboration data. To
preserve the existing installation, the tests used new PostgreSQL, Redis,
OpenSearch and SeaweedFS containers with separate storage and verified
first-run markers. Both internal event tests and both Chromium runtime tests
passed. The temporary instances and containers were stopped after testing.

#### Why two records became three in statistics and four in OpenSearch

The follow-up used a disposable backend with separate storage and a copy
of the core code with diagnostic logging only. The original test passed
on this backend, yet a subsequent search in that same operation returned
four distinct native IDs. The numbers below identify the synthetic messages
in the [fixture](../../tests/integration/test_query_graylog.py#L64).

1. Page one has three messages. Message 1 lacks `application_name`, so
   mapping fails. With a one-document buffer, messages 2 and 3 are indexed
   before the second page is released.
2. The [cancel handler](../../src/gulp/api/server/utility.py#L151) sets
   `canceled` and [sets `time_finished`](../../src/gulp/api/collab/stats.py#L425)
   before the worker stops. The [test](../../tests/integration/test_query_graylog.py#L489)
   can already exit its polling loop and read 2.
3. [Graylog checks cancellation](../../src/gulp/plugins/query_graylog.py#L600)
   after receiving page two. [`is_canceled`](../../src/gulp/api/collab/stats.py#L378)
   loads the mapped request through [`get_by_id`](../../src/gulp/api/collab/structs.py#L1999).
   The [worker session](../../src/gulp/api/collab_api.py#L143) retains the
   object across commits. In a separate session reproducing that sequence,
   selecting the status column returned `canceled` while the same ORM object
   still reported `ongoing`. Refreshing its status made `is_canceled` return true.
4. The worker writes message 4. Only then does
   [the statistics update](../../src/gulp/api/collab/stats.py#L587) refresh
   the object, see the cancellation and increment `records_ingested` to 3.
5. The next iteration sends message 5 to [OpenSearch](../../src/gulp/plugin.py#L804)
   before [checking the status](../../src/gulp/plugin.py#L890). The worker
   [raises before updating the counter and clearing the buffer](../../src/gulp/plugin.py#L2360).
   [Finalization](../../src/gulp/plugin.py#L2927) submits message 5 again.
   OpenSearch skips this duplicate. The four indexed IDs are 2, 3, 4 and 5,
   with one failed mapping and one skipped write in the statistics.

The diagnostic runs held page two until the cancel response arrived.
The same eight-message input was used each time. The table shows stable
values after the worker finished. The buffer size is independent of the
three-message Graylog page size.

| Buffer size | Indexed at cancel | Final `records_ingested` | Final indexed messages |
| --- | ---: | ---: | --- |
| 1 (original test) | 2 | 3 | 2, 3, 4, 5 |
| 2 | 2 | 5 | 2, 3, 4, 5, 6 |
| Default, no override | 0 | 7 | 2, 3, 4, 5, 6, 7, 8 |

With the default buffer, the worker reached the last page before the first
flush. With a buffer of two, finalization submitted an additional buffered
message after cancellation. These results apply to the simulated input.
Other plugins that use the shared ingestion code were not assessed in
this follow-up.

#### Shared ingestion fix and verification

- [x] Read the status column directly and move the existing batch check
  before the OpenSearch write, including during finalization.
- [x] Discard unsent documents on cancellation. Count accepted writes
  once and clear the buffer before propagating cancellation.
- [x] Add [regression cases](../../tests/integration/test_ingestion_cancellation.py)
  for Graylog, JSON, regex and WinEVTX. Waiting for `source_processed`
  covers both file and external imports because the worker increments it
  after finalizing the source. The proposed `query_done` event only covers
  queries. Existing tests and the Graylog plugin are unchanged.

All five new integration cases failed against `56b838ea` and passed with
the shared fix. After cancellation during the second Graylog search,
single-document batches left messages 2 and 3 in OpenSearch. The default
buffer left no messages. Final counters matched both results.

The original ten Graylog cases passed, as did 29 core and eight paid
ingestion and related concurrency cases. Both million-row comparisons
passed with a 7,200-second admin token lifetime on the disposable server.
The median backend time for three 15,000-row JSON Lines imports was
7.675 seconds before and 7.210 seconds after the fix, excluding a 3,000-row
warm-up on each revision. This small sample showed no slowdown.

### Paid integrations

`test_jsonline_pro_matches_json_for_one_million_records` failed in
`gulp-paid-plugins/tests/integration/test_jsonline_pro.py` at line 206.
Both imports finished with status `done`. The session expired before
`request_get` could fetch the second duration, so authentication also
failed during cleanup at line 249. The test remains recorded as failed.

With a new session, the two request IDs confirmed the original test operations.
The durations were 600.088 s for JSON and 312.539 s for JSON Lines Pro.
The remaining checks on the imported data passed. Each operation had
1,000,000 documents, the aggregations matched and all four sample pairs
matched after excluding the provenance fields specified by the test.
Both temporary operations were removed. The equivalent CSV test passed
in the original run.

The IntelX test skipped when the service returned no enrichment for the
chosen observables. The eight integration tests under `tests/enrich` skipped
because `GULP_VT_API_KEY` was unset.

### UI failures present before migration

The pre-migration UI produced 386 passes and the same failures with the same
dependencies. The additional five passing cases came from the Graylog suite.

| File in [`gulp-ui/src/test`](../../gulp-ui/src/test) | Failure |
| --- | --- |
| `app/body/CanvasInputCoordinator.test.ts` | Jest could not load the locale module because `require.context` was unavailable. |
| `app/body/CanvasWheelViewport.test.ts` | The same locale import failed before any tests ran. |
| `render-worker/RenderWorkerController.test.ts` | Timeouts waiting for worker messages during hover (line 414) and hit testing (line 897). |
| `components/TableViewWindow.query.test.tsx` | Seven failures detailed below. |

| Table view scenario | Failed assertion |
| --- | --- |
| Equivalent app state, line 350 | Two pagination calls were made when one was expected. |
| Query builder metadata, line 411 | Field metadata was undefined. The expected type for `timestamp` was `date`. |
| Next page, line 435 | The second request was missing when checking the cached cursor. |
| Jump to last page, line 457 | The second request was missing when checking offset 249,950. |
| Page size change, line 488 | The test found no matching request to close the point-in-time snapshot. |
| Expired snapshot, line 521 | Only one of the three expected pagination requests was recorded. |
| Stale response, line 565 | The second request was missing when checking its cancellation signal. |

## Version 2 implementation

- [x] Reuse the private admin connection and load stream choices automatically.
- [x] Replace `stream_id` with `stream_ids` and reject the legacy key. Omit
  the Graylog filter for global searches and use OR for multiple streams.
- [x] Use the same stream and time scope for every request. Keep one hit per
  native message ID within an execution, including across page boundaries.
  Count distinct IDs against the limit and reject non-advancing cursors.
- [x] Render the host editor in the built-in panel through UI API 1.2. The public
  changes support any custom query panel and leave the generic fallback intact.
- [x] Add presets and custom dates using the SDK input. The frame editor is
  private to its banner. Freeze UTC dates when choosing a preset and on return
  from Preview. Refreshing a preset explicitly recomputes it.
- [x] Save the last ten distinct successful query texts in IndexedDB by GULP
  server, user and operation. Restore text independently from filters and mapping.
- [x] Document the shared connection and deployment of the Python and UI plugins.
- [x] Test discovery over HTTP. Preview and import use the existing generic
  external query API. Both the SDK and CLI already pass the plugin parameters
  and query options through that interface.

## Version 2 verification before migration

- Nine integration tests passed on an isolated GULP server with PostgreSQL,
  OpenSearch and Redis against simulated Graylog HTTP responses. The cases
  include 10,083 matches, duplicate IDs within and across pages, global and
  multi-stream searches, invalid scopes, cancellation, limits and failure paths.
- Six isolated tests passed for ID normalization, timezone boundaries and
  invalid pages.
- Four paid UI tests and 35 host UI tests passed, including registry fallback,
  completion notifications, local history isolation, date restoration,
  stream selection across pages and independent mappings.
- TypeScript validation, the separate paid ESM build and the public production
  build passed. The previous public JS output excluded Graylog. The running
  server exposed the compiled UI manifest with the expected API requirement,
  editor placement flag, plugin association and a downloadable entrypoint.

## Previous verification

- Seven integration cases passed with the compiled Python plugins, a running GULP instance, and a simulated Graylog HTTP server. The bulk case sent 10,083 matches with the same timestamp and verified the last event in OpenSearch. The other cases covered settings refresh, denied access, timeouts, JSON preview, missing and custom mappings, partial failure, repeated cursors, total limits, and cancellation.
- The Graylog form, generic fallback, and shared configuration UI tests passed. The UI production build and the paid ESM bundle built successfully. Four unrelated suites failed in the full UI run, and the same failures reproduced on the unchanged revision.
- The GULP unit run reported 534 passes and one background worker timeout, which reproduced on the unchanged revision.
- The refactor passed the core slot and fallback tests and the dedicated form
  test in this checkout. The public UI and paid bundle built separately.
  The compiled Python plugin reports the total limit mode in its
  plugin-list metadata.

The Graylog form removes the leading icon area from stream and mapping selectors
and exposes an optional total message limit instead of the advanced query JSON
editor. The host submits the value as `q_options.total_limit`. A blank value or
`0` leaves the import uncapped.
The targeted UI suite verifies the selector styling, the request options for
positive, zero and blank values, rejection of invalid input, and continued
availability of advanced query options for other plugins.
