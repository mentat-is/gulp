# Source field discovery

Dashboard and Apply Filters use the same progressive source-field loader.
Operation/source selection loads summary metadata and ingestion mapping file
definitions; it does not preload indexed field names and OpenSearch types.

## Cache and presentation

IndexedDB database `gulp_DB`, store `gulp_source_field_cache`, is the sole
completed-field cache. Existing keys contain backend URL, operation, context and
source IDs. Entries retain the 24-hour TTL and must match `time_updated`, or the
stable source fingerprint when no update marker exists. Empty/corrupt entries are
ignored and removed. Existing valid entries need no migration.

Each consumer reads selected entries in one transaction, independently of queued
network work. Valid fields appear immediately after this read. Each missing
source then publishes its fields as soon as its own response arrives. Fields are
merged in selection order, so response timing does not change type precedence;
the Dashboard source count reflects currently ready selected sources.

The UI shows the ready/total source count, pending preparation, and failures.
Ready fields remain usable throughout loading. Retry reads valid entries again
and requests only missing/invalid maps. Removing a source removes its fields
immediately and releases its subscription; subscriptions for sources still
selected continue. Late responses cannot update a different scope.

The cache survives page refreshes and is available to same-origin detached
windows. React holds only the maps needed by the current UI; the resolver retains
only requests in flight, without a second completed-data cache in RAM.

## Backend requests and detached windows

`Info.source_fields_cached` performs the batch lookup. `Info.source_fields`
resolves a source map and exposes errors to progressive consumers.
`Info.event_keys` preserves the one-shot field-map interface used by source
settings and Table View, returning an empty map when fields are unavailable.

On an IndexedDB miss, detached `Info` instances use the existing private
coordinator channel. Requests identify one source revision and carry a correlation
ID. The main coordinator validates the source against its selected context and
uses the same resolver as main-window consumers. Equal source revisions share
one request, while different revisions remain separate. A queued attempt rechecks
IndexedDB before HTTP dispatch, and at most four HTTP attempts run concurrently.

`SOURCE_FIELDS_REQUEST`, `SOURCE_FIELDS_RESULT` and `SOURCE_FIELDS_CANCEL` carry
request lifecycle messages. Cancelling one subscriber preserves work needed by
another. Disconnect/context changes release pending clients. Results carry a
ready map, pending preparation, or a source-local error; large maps use private
channels rather than the shared control channel.

`/query_fields_by_source` can return a successful empty object while a backend
worker prepares metadata. Such responses are never persisted. The client retries
up to five attempts with 1/2/4/8-second waits, within a 30-second budget starting
at the first HTTP dispatch. Backoff does not occupy an HTTP slot. Errors are
reported without automatic HTTP-error retries; exhausting preparation attempts
leaves a pending state with a user retry action.

Ingestion completion invalidates the affected cache entry and cancels outdated
work. A narrow `SOURCE_FIELDS_INVALIDATED` notification reaches detached field
consumers, and progressive consumers reload the affected source. Storage failures
fall back to HTTP; a failed cache write does not discard a valid server response.
No backend endpoint or SDK/CLI contract changes are required.

## Verification

From `gulp-ui`, run the relevant React integration and regression suites:

```bash
CI=true pnpm test --runInBand --runTestsByPath \
  src/test/integration/SourceFields.test.tsx \
  src/test/integration/FilterFields.test.tsx \
  src/test/integration/SourceSelect.test.tsx \
  src/test/class/SourceFieldCache.test.ts \
  src/test/class/IndexedDB.test.ts \
  src/test/components/DashboardViewWindow.query.test.tsx \
  src/test/context/DetachedApp.protocol.test.tsx \
  src/test/context/DetachedWindow.isolation.test.tsx
```

These tests exercise controlled browser storage/HTTP and bridge boundaries without
resetting backend data. A live smoke test should open Dashboard and Apply Filters
with cold, warm and partially populated caches, including a slow source; verify
progressive interaction, no duplicate same-source HTTP work, deselect-all, detached
refresh, and refreshed fields after ingestion.
