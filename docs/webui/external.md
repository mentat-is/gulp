# External Integrations

The External menu contains Query External, Bridge Manager, and Data Enrichment.
Enrichment is documented in [Features](features.md#enrichment). This page covers
Query External and Bridge Manager.

## Query External Source

Query External runs backend-provided plugins whose type includes `external`.

![query external](./images/query_external.png)

The banner supports:

- external plugin selection;
- dynamic request fields based on the selected plugin's custom parameters;
- advanced plugin parameters through the shared Advanced Plugin Params editor;
- query text in the selected plugin's query language;
- optional query options JSON;
- preview mode;
- run mode.

When a compatible UI extension provides a panel for the selected backend
plugin, Query External displays that panel. The generic parameter editor is
available as a fallback. A custom panel can place the shared query editor next
to its own controls and restore text without executing a request. Preview and
Run remain under the user's control. A backend plugin can request an optional total limit
in place of Advanced Query Options. Leave the field blank or enter `0` for an
uncapped import. Advanced Plugin Params remains available for mapping settings.

Preview shows matching documents and total hits without changing source counts.
After a successful Run, the UI refreshes document counts for new and existing
sources before opening source selection. If the refresh fails, the import still
stands. Use **Refresh** in source selection to retrieve the latest counts without
running the import again.

## Bridge Manager

Bridge Manager works with registered ingestion bridges.

![Bridge Manager](images/bridge-manager.png)

The Bridge Manager banner supports:

- loading the registered bridge list;
- selecting a bridge;
- viewing bridge URL and current status;
- refreshing bridge status;
- listing ingestion tasks for the selected bridge and current operation;
- creating a new task with plugin parameters;
- starting stopped tasks;
- stopping ongoing tasks;
- deleting tasks;
- refreshing the task table.

Bridge status and task lifecycle details depend on backend bridge availability.
This documentation only covers the frontend workflow and visible controls.
