# enrich_abuse.py

## Overview ✅

The [enrich_abuse plugin](../../src/gulp/plugins/enrich_abuse.py) queries URLhaus for URLs and file hashes in selected document fields.

This plugin supports:
- URL lookups against the URLhaus database
- Hash lookups (payload lookup) using MD5 / SHA256 (autodetect supported)
- Configurable targeting of document fields and plugin parameters


> **NOTE**: abuse.ch provides a public API (URLhaus). Use this service responsibly and avoid high-volume or abusive requests.

further information at:

- URLhaus API and docs: `https://urlhaus.abuse.ch/` and `https://urlhaus-api.abuse.ch`

---

## Parameters ⚙️

Set these options in `plugin_params.custom_parameters`.

- `query_type` (str) — `url` or `hash`. Default: `url`. Determines whether the plugin queries URLhaus by URL or by hash.
- `hash_type` (str or None) — `md5`, `sha256`, or `None` to autodetect by hash length. Only used when `query_type` is `hash`. Default: `None`.
- `auth_key` (str, optional) — abuse.ch auth key. If not supplied as a plugin parameter the plugin will check the GULP config for `enrich_abuse.auth_key`. If missing, the plugin raises an exception.

When the server holds the key, use this value for `custom_parameters`.

```json
{
  "query_type": "url"
}
```

Merge the following entry into the server's `gulp_cfg.json`. Keep the actual key out of source control.

```json
{
  "enrich_abuse": {
    "auth_key": "<YOUR_ABUSECH_AUTH_KEY>"
  }
}
```
