# Release Notes

## v1.0.0

- Add MongoDB activation through YAML or `mongo_connect`, with isolated connection generations and 21 dynamically registered tools for BSON documents, collections, databases, indexes and read-only aggregation.
- Preserve explicit null entries in MCP document maps across HTTP and stdio. The default tool list now contains nine tools.

## v0.5.1

- Connect through the Nacos 3.x Console API or the Server API. Nacos 2.x uses shared endpoints. Automatic detection tries Server first and falls back to Console when endpoints are missing or access is denied.
- Set `apiMode` on `nacos_connect` or `api-mode` in YAML to `auto`, `server` or `console`. Omit the context path to use the default for each API. Connection status reports the selected mode and version.
- Startup now validates namespace discovery. Grant namespace list access before enabling startup activation. Failed runtime connections preserve the active connection, and publications are never replayed automatically.

## v0.5.0

- Connect to Apollo with Meta, Portal, or both. With both configured, each published read tries Meta first and falls back to Portal on any read failure, including authorization errors. If both fail, the error includes both causes.
- Read published snapshots separately from editing values. A visible namespace with no release allows connection and reports `NOT_PUBLISHED` on published reads.
- Discover the Portal environment by Meta URL when available or by a unique application and cluster match. Set `env` explicitly when the result is ambiguous. Portal reads report the selected environment and how it was resolved.
- Read from Portals that allow anonymous access without supplying credentials. Writes still require a Portal account or OpenAPI token.

## v0.4.0

- Renamed `db_execute_supreme` to `db_execute_rawsql`. To enable the renamed tool, replace `omni.jdbc.write.allow-supreme` with `omni.jdbc.write.allow-raw-sql`.
- Apollo properties item reads and writes now support Portal sign-in with a username and password as well as OpenAPI Token authentication. A configured Token takes precedence.
- Added `apollo_create_config` and `apollo_delete_config`. Both save drafts by default and support explicit publication. `apollo_update_config` continues to publish by default.

## v0.3.0

- Added the read-only `apollo_list_app_ids` tool. It returns all app IDs visible to the configured Portal credentials in Portal response order. Apply keyword and prefix filters in the caller.
- App discovery supports an OpenAPI Token or the Portal's built-in username and password sign-in. A configured Token takes precedence and authentication failures are reported directly. Configuration item operations continue to use OpenAPI Token authentication.
- Verified app discovery with the packaged MCP server against a live Apollo Portal using account credentials. All 49 app IDs matched the Portal response in order. Token authentication was verified against a local Postman simulation.

## v0.2.5

- Added `db_execute_permission` for native grants, revocations, account and password administration, and role management across MySQL, PostgreSQL, Oracle, SQL Server, and StarRocks. Login status and host-qualified accounts follow each database's capabilities.
- Added `db_execute_supreme` to pass raw SQL to JDBC and return ordered query results and update counts. Each call isolates session state by discarding its connection afterwards.
- Both tools are disabled by default. Enable them independently with `omni.jdbc.write.allow-permissions` or `omni.jdbc.write.allow-supreme`.
- Require complete SQL parsing in guarded JDBC tools and route account and role drops through the permission tool. Redact statement errors before the connection pool logs them.
- Verified raw batches, session isolation, permission changes, account locking, and password rotation against MySQL 5.7.12.

## v0.2.0

- Added RabbitMQ connectivity through the Management HTTP API and optional AMQP connections.
- Added RabbitMQ tools to inspect queues, bindings, consumers, and channels; sample ready messages; publish test messages; and consume bounded batches with acknowledgements.
- Added Kafka connectivity using PLAINTEXT or SASL_PLAINTEXT with the PLAIN mechanism.
- Added Kafka tools to inspect topics, partitions, consumer groups, and lag; read records without committing offsets; publish records; and perform bounded group consumption with optional offset commits.
- Added runtime activation and connection replacement for both connectors, with failed replacements retaining the existing connection.
- Added offline regression tests and opt-in live broker tests for HTTP MCP and stdio.
- Added automatic publication of version-specific release notes alongside Windows and Linux binaries on GitHub Releases, starting with v0.2.0. Tagged builds validate the project version and require a unique, non-empty release notes section before publishing.

## v0.1.1

- Added support for Nacos 1.x, 2.x, and 3.x, with automatic server version detection and version-specific API selection.

## v0.1.0

- Initial release of Omni Connect MCP.
