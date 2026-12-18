# Query Elasticsearch/OpenSearch

This plugin is an [external query plugin](../plugins_and_mapping.md#external-plugins) that enables querying and extracting data from Elasticsearch or OpenSearch indices. It transforms the query results into standardized GulpDocument objects with proper timestamp handling, context mapping, and source information. This allows users to ingest data from their Elasticsearch/OpenSearch instances directly into Gulp for analysis and correlation.

## Overview

The query_elasticsearch plugin provides a bridge between Gulp and Elasticsearch/OpenSearch clusters. It handles:

- Connection management to both Elasticsearch and OpenSearch instances
- Authentication with username and password
- Field mapping and transformation to ECS (Elastic Common Schema) format
- Context and source identification and extraction
- Timestamp processing and normalization
- Pagination and chunked processing of large result sets
- Preview mode for testing queries before full ingestion

> **This plugin can be used with both plain elasticsearch/opensearch  or other platforms using them (i.e. wazuh, ...)**

## Configuration Parameters

Pass connection settings in `plugin_params.custom_parameters`. Include the
`username` and `password` keys even if the server accepts empty credentials.
The current client configuration sets `verify_certs=False` for both backends.

### Required Parameters

#### `uri`
- **Type**: `string`
- **Required**.
- **Description**: The connection URI for the Elasticsearch or OpenSearch instance. This should include the protocol (http/https) and the port number.
- **Example**: `http://localhost:9200` or `https://opensearch.example.com:9200`

#### `index`
- **Type**: `string`
- **Required**.
- **Description**: The name of the Elasticsearch/OpenSearch index to query. This is the target index where the DSL query will be executed.
- **Example**: `logs-2025.01`, `security-events`

#### `context_field`
- **Type**: `string`
- **Required**.
- **Description**: The name of the field in your data that represents the context (e.g., hostname, server name, or system identifier). This field value is used to identify or create a context within Gulp.
- **Example**: `hostname`, `server_name`, `source_system`

#### `source_field`
- **Type**: `string`
- **Required**.
- **Description**: The name of the field in your data that represents the log source (e.g., log file name, collector name, or data source identifier). This field value is used to identify or create a source within Gulp.
- **Example**: `source.file`, `data_source`, `log_name`

### Optional Parameters

#### `username`
- **Type**: `string`
- **Optional**.
- **Default**: `None`
- **Description**: The username for authentication with the Elasticsearch/OpenSearch instance. Supply the key even when the value is empty.
- **Example**: `admin`, `elasticsearch_user`

#### `password`
- **Type**: `string`
- **Optional**.
- **Default**: `None`
- **Description**: The password for authentication with the Elasticsearch/OpenSearch instance. Supply the key even when the value is empty.
- **Example**: Your secure password

#### `is_elasticsearch`
- **Type**: `boolean`
- **Optional**.
- **Default**: `True`
- **Values**: `True` (Elasticsearch) or `False` (OpenSearch)
- **Description**: Determines whether to connect to Elasticsearch or OpenSearch. Set to `True` for Elasticsearch clusters, `False` for OpenSearch clusters.
- **Note**: The connection method and client library differs between the two systems, so this parameter is critical.

#### `context_type`
- **Type**: `string`
- **Optional**.
- **Default**: `context_id`
- **Values**: `context_id` or `context_name`
- **Description**: Specifies how the context value should be interpreted:
  - `context_id`: The `context_field` value is treated as a unique identifier for an existing context
  - `context_name`: The `context_field` value is a descriptive name; Gulp will create or retrieve the context by name
- **Example**: Use `context_id` if your field contains numeric IDs, use `context_name` if it contains human-readable names

#### `source_type`
- **Type**: `string`
- **Optional**.
- **Default**: `source_id`
- **Values**: `source_id` or `source_name`
- **Description**: Specifies how the source value should be interpreted:
  - `source_id`: The `source_field` value is treated as a unique identifier for an existing source
  - `source_name`: The `source_field` value is a descriptive name; Gulp will create or retrieve the source by name
- **Example**: Use `source_id` if your field contains numeric IDs, use `source_name` if it contains file paths or names

## Query format

The plugin accepts an Elasticsearch/OpenSearch Query DSL object or a JSON
string. Prefer an object to preserve quotation marks in field values.
Use `POST /query_external` with `plugin=query_elasticsearch`, `operation_id`
and `ws_id` as query parameters. Supply the gULP session token in the
`token` header.

This preview assumes that the remote documents contain `@timestamp`,
`host.name` and `service.name`. Replace the URL, index and authentication
values with those for your test cluster.

```json
{
  "q": {"query": {"match_all": {}}},
  "plugin_params": {
    "custom_parameters": {
      "uri": "https://opensearch.example.com:9200",
      "username": "reader",
      "password": "<password>",
      "index": "audit-*",
      "is_elasticsearch": false,
      "context_field": "host.name",
      "context_type": "context_name",
      "source_field": "service.name",
      "source_type": "source_name"
    }
  },
  "q_options": {"preview_mode": true, "preview_mode_max_records": 10}
}
```

For the full import, disable `q_options.preview_mode` and wait for the
request's terminal status. See the [integration test](../../tests/integration/test_queries.py)
and [mapping options](../plugins_and_mapping.md#advanced-mapping).
