# Plugins

gULP UI supports custom source plugins compiled from `src/plugins` and runtime
bundles discovered through `/ui_plugin_list`. Local plugins do not have to be
listed by the backend.

## Saved Backend Plugin Configurations

Open **Plugin Configuration** from Home to inspect a saved configuration. The
detail dialog shows one **Configuration** heading followed by read-only
parameter values. The plugin/default summary and the intermediate **Parameters**
heading are hidden in both details and the edit banner. Their JSX remains
commented out, and the saved plugin/default metadata is preserved when editing.
When `obj.configuration` is a non-empty list of `GulpPluginCustomParameter`
definitions with unique names and supported types (`str`, `int`, `float`, `bool`,
`dict`, and `list`), the dialog reuses the typed controls from External Query.
Descriptions and required-field indicators remain visible, while definition
metadata such as `type`, `location`, and `is_secret` is not shown as nested JSON.
Text and dictionary fields are read-only; switches and selects are disabled.
Secrets are masked initially and retain the existing show/hide toggle.

The configuration edit action opens the same typed controls in editable mode.
Values come from `value` when that property exists, otherwise `default_value`,
including explicit `false`, `0`, empty strings, and `null`. Saving updates only
changed values in their original field and preserves parameter order, metadata,
and unrelated JSON fields. Invalid dictionary drafts block saving, and opening
the editor or reverting edits does not mark the configuration as changed.

Custom configurations such as MISP retain the recursive JSON display and
value-only editor, including nested objects and arrays. Empty or missing
parameter lists retain the empty state. Mixed lists,
duplicate parameter names, and unsupported definitions also use the JSON
fallback. Editors preserve object keys, array shape, and JSON value types when
saving through the shared-object API.

## Runtime Model

Local source/companion JSON pairs are discovered recursively in
`gulp-ui/src/plugins`. A source file's path relative to that directory becomes
its logical filename, including subdirectories.
Runtime packages keep their JSON manifests and precompiled assets together under
the backend's `plugins/ui` directory and are imported from its public asset URLs.
A local plugin takes precedence for an exact logical filename match. Discovery
can run before login. A failure in backend discovery leaves local plugins available.

See [Runtime UI plugins](../ui_plugin_runtime.md) for the public API contract,
package layout, translation ownership, deployment and testing.

Supported UI slots include:

- `login`: adds custom UI to the login page and authentication banner.
- `operation-menu`: renders an entry in the operation menu Plugins section.
- `send-data`: renders as a Send IOC destination from the event detail view.
- `event-actions`: renders in the event action area.
- `event-context-menu`: adds a contextual action for an event.
- `sigma-upload-mode`: adds an upload mode to the Sigma banner.
- `dashboard-view`: mounts dashboard-related UI.
- `ai-assistant-window`: mounts an assistant window.
- `query-external-parameters`: supplies a parameter panel for a selected
  external query plugin. See the [API 1.1 and 1.2 contract](../ui_plugin_runtime.md#external-query-parameter-panels).

## UI Plugins

### Coconut Example

The bundled [Coconut manifest](../../gulp-ui/src/plugins/coconut.tsx.json)
has an empty `type` array, so it has no visible menu entry. The example
below declares a slot and can be used to verify a new installation.

## Creating a Custom UI Plugin

From a checkout of the matching UI version, create these two files. This
plugin shows the current operation ID from the operation menu. It uses
the [public host API](../../gulp-ui/src/plugin-api/v1.ts) and an existing
translation. It needs no Python plugin.

#### `gulp-ui/src/plugins/acme/OperationId.tsx`

```tsx
import { Application, Button, Locale, Operation, toast } from "@gulp/ui-plugin-sdk/v1";

/** Show the ID of the selected operation. */
export default function OperationId() {
	const { app } = Application.use();
	const { t } = Locale.use();
	const operation = Operation.Entity.selected(app);
	if (!operation) return null;

	return (
		<Button variant="secondary" onClick={() => toast.info(operation.id)}>
			{t("common.id")}
		</Button>
	);
}
```

#### `gulp-ui/src/plugins/acme/OperationId.tsx.json`

```json
{
	"display_name": "Operation ID",
	"plugin": "acme_operation_id",
	"extension": true,
	"version": "1.0.0",
	"desc": "Shows the selected operation ID.",
	"type": ["operation-menu"]
}
```

The component must be a default export. Append `.json` to the complete source
filename. The local loader derives `acme/OperationId.tsx` from the companion
path and ignores any `filename` override. The `plugin` string is metadata.
A query panel uses a separate `backend_plugin` to match the Python module.
Use `targets` for slot-specific ordering, for example
`"targets": [{"slot": "operation-menu", "order": 10}]`.

#### Build and verify

1. In a [configured UI checkout](install.md), run `node_modules/.bin/tsc --noEmit`,
   `npm run check:locales` and `npm start` from `gulp-ui`. Sign in and open an
   operation. Select a source and a time range when prompted. Expand the menu
   and find **Operation ID** under **Plugins**. Click **ID** and verify that the
   notification shows the current operation ID.
2. Run `npm run build` and deploy that UI build to include the plugin. The
   prebuilt public image cannot see edits in your source checkout. Local
   components are independent of `GET /ui_plugin_list`.
3. Check what is actually included under `src/plugins` before building.
   The project's ignore rules can hide new source files from Git. Use
   `git check-ignore -v src/plugins/acme/OperationId.tsx` and ensure your
   build checkout contains the component, metadata, styles and translations.

Use the existing UI components and CSS modules. For plugin-specific text, use
unique keys such as `acme.operation.title` in sibling files named
`OperationId.locale.<language>.json`. Follow the
[translation rules](../ui_plugin_runtime.md#translation-ownership).
The built-in [Graylog panel](../../gulp-ui/src/plugins/graylog/) demonstrates
a nested plugin with a custom query form and translation catalogs.

## Send Data Plugin Contract

A plugin targeting `send-data` must expose an `onDone()` method through
`forwardRef` and `useImperativeHandle`. The Send IOC banner mounts the plugin and
calls that method when the analyst confirms.

The plugin receives the current event in its props and owns destination-specific
validation, API calls, and success/error handling.
