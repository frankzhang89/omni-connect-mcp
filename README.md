# Omni Connect MCP

One MCP server for Apollo, Nacos, relational databases, standalone Redis, MongoDB, RabbitMQ, and Kafka. It runs from one executable JAR with one external `application.yml` and supports both stdio and Streamable HTTP.

The current version is [v1.0.0](RELEASE_NOTES.md#v100). See the [Release Notes](RELEASE_NOTES.md) for version history. Record post-release changes under `Unreleased`.

- Apollo supports Meta alone, Portal alone, or both with automatic fallback. Portals that permit anonymous access support credential-free reads.
- Apollo configuration items can be read, created, edited, and deleted through Portal sign-in or OpenAPI Token authentication. Create and delete save drafts by default.

## Capabilities

| Connector | Capabilities |
| --- | --- |
| Apollo | Read published namespaces through Meta/ConfigService or Portal. List app IDs and manage properties items using Portal credentials. |
| Nacos | Discover namespaces and configuration IDs; read, create, and replace complete configuration documents. Detects Nacos 1.x/2.x/3.x once per connection and selects version-specific APIs. |
| JDBC | Connect to MySQL, PostgreSQL, Oracle, SQL Server, and StarRocks; inspect metadata; query data; execute DML and DDL; manage explicit transactions and switch databases at runtime. |
| Redis | Connect to standalone Redis; scan keys; inspect type, TTL, and size; read and write string, list, set, hash, and sorted-set values; manage expiry and logical database selection. |
| MongoDB | Manage databases, collections and indexes, query and modify BSON documents, inspect plans and run read-only aggregations. |
| RabbitMQ | Inspect queues, bindings, consumers and Channel Unack; sample Ready messages; publish and ACK-consume bounded messages. |
| Kafka | Inspect topics, partitions, consumer groups and lag; observe records without commits; publish and simulate bounded group consumption. |
| Configuration conversion | Convert properties and YAML offline, without connecting to a configuration server. |

## Quick start

Java 25+ is required. Download the Windows ZIP or Linux tar.gz from the [Releases page](https://github.com/frankzhang89/omni-connect-mcp/releases). Extract the platform archive and keep the JAR, example YAML, and launchers together:

```text
omni-connect-mcp/
  omni-connect-mcp.jar
  application.yml
  <platform launchers>
```

The `Source code` downloads contain source files, not the runnable application. A JDK is not bundled with either platform package.

### Streamable HTTP

Edit `application.yml`, then set the HTTP Bearer token and start the server.

Windows PowerShell:

```powershell
$env:OMNI_AUTH_TOKEN = '<your-shared-token>'
.\omni-connect.cmd start
.\omni-connect.cmd stop
.\omni-connect.cmd restart --server.port=8286
```

Linux:

```bash
export OMNI_AUTH_TOKEN='<your-shared-token>'
bash ./omni-connect.sh start
bash ./omni-connect.sh stop
bash ./omni-connect.sh restart --server.port=8286
```

Configure your MCP client with:

| Client setting | Value |
| --- | --- |
| Transport | Streamable HTTP |
| URL | `http://localhost:8285/mcp` |
| Header | `Authorization: Bearer <your-shared-token>` |

The URL changes when `server.port` or `spring.ai.mcp.server.streamable-http.mcp-endpoint` changes. HTTP launchers force HTTP mode. Linux launchers require Bash 4.4+, `flock`, `setsid`, `readlink`, and `ss`.

On Windows, double-click `omni-connect.cmd` for the command menu. Up/Down or 1/2/3 select Start/Stop/Restart; Enter executes the selection. Restart is selected initially. Five seconds without keyboard input executes the selected command.

To select a JDK, set `OMNI_JAVA_HOME` or `JAVA_HOME`, or pass an absolute JDK directory or environment-variable name to the HTTP launcher:

```powershell
.\omni-connect.cmd start --java-home=JDK25
.\omni-connect.cmd restart "--java-home=C:\Program Files\Java\jdk-25.0.1"
```

### Stdio

Let the MCP client launch and own the process. For clients that accept a `mcpServers` JSON configuration, use an entry such as:

```json
{
  "mcpServers": {
    "omni_connect_stdio": {
      "command": "C:/Program Files/Java/jdk-25.0.1/bin/java.exe",
      "args": [
        "-jar", "E:/deploy/omni-connect-mcp/omni-connect-mcp.jar",
        "--spring.config.location=file:E:/deploy/omni-connect-mcp/application.yml",
        "--spring.ai.mcp.server.stdio=true"
      ]
    }
  }
}
```

Client configuration formats vary; the executable and arguments above can also be entered in clients with dedicated stdio settings. On Linux, use the installed Java executable and Linux deployment paths. Optional stdio wrappers are `omni-connect-stdio.cmd` on Windows and `omni-connect-stdio` on Linux. They load the YAML beside the JAR.

Stdio opens no HTTP port and uses no HTTP Bearer token. Standard output carries MCP messages only; diagnostics go to stderr and PID-specific files under `log/`. Closing stdin terminates the process.

An HTTP service and multiple stdio processes can run simultaneously. Each process has independent connection state; all sessions within one process share its current connections. HTTP launchers do not stop client-owned stdio processes.

## Configure application.yml

The YAML is external and is not embedded in the JAR. The launchers load the adjacent file; when launching Java directly, specify `--spring.config.location=file:/absolute/path/application.yml`.

The following is the complete example configuration shipped with this project. `${VARIABLE:default}` reads an environment variable and uses the value after `:` when it is absent. Supply real connection values through environment variables or your deployment's YAML.

```yaml
# The only deployment configuration; runtime connections never modify this file.
spring:
  application:
    name: omni-connect-mcp
  ai:
    mcp:
      server:
        name: omni-connect-mcp
        version: 1.0.0
        stdio: false
        protocol: STREAMABLE
        type: SYNC
        annotation-scanner:
          enabled: false
        capabilities:
          tool: true
          resource: false
          prompt: false
          completion: false
        streamable-http:
          mcp-endpoint: /mcp
        instructions: >-
          Use connector_status and the connection tools to activate capabilities.
          Connections are shared by this process, memory-only, and reset on restart.
          Refresh tools after activation. Nacos publication replaces the entire document
          without conversion. Apollo item updates publish by default. Read before editing
          and verify writes. Never blindly retry an unknown write outcome. Use the
          connected database dialect. Explicit transactions belong to their MCP session
          and retain their original data source across switches. Read AGENT_GUIDE.md.
server:
  address: ${SERVER_ADDRESS:0.0.0.0}
  port: ${SERVER_PORT:8285}
omni:
  auth:
    enabled: true
    # Set a real token before HTTP startup. Stdio does not use HTTP authentication.
    token: ${OMNI_AUTH_TOKEN:}
  config:
    http:
      connect-timeout: 3s
      read-timeout: 10s
    apollo:
      enabled: false
      meta: ${APOLLO_META:}
      app-id: ${APOLLO_APP_ID:}
      cluster: default
      namespace: application
      file-type: properties
      access-key: ${APOLLO_ACCESS_KEY:}
      portal-url: ${APOLLO_PORTAL_URL:}
      openapi-token: ${APOLLO_OPENAPI_TOKEN:}
      portal-username: ${APOLLO_PORTAL_USERNAME:}
      portal-password: ${APOLLO_PORTAL_PASSWORD:}
      env: ${APOLLO_ENV:}
      operator: ${APOLLO_OPERATOR:}
      released-by: ${APOLLO_RELEASED_BY:}
    nacos:
      enabled: false
      server-addr: ${NACOS_SERVER_ADDR:}
      api-mode: auto
      # context-path: /nacos  # Override only for custom deployments
      username: ${NACOS_USERNAME:}
      password: ${NACOS_PASSWORD:}
      namespace: ""
      group: DEFAULT_GROUP
      file-type: yaml
  jdbc:
    enabled: false
    connection:
      url: ${JDBC_URL:}
      username: ${JDBC_USERNAME:}
      password: ${JDBC_PASSWORD:}
      max-active: 3
      min-idle: 0
      connection-timeout: 5000
    switch:
      timeout-seconds: 15
      validation-timeout-seconds: 5
    query:
      max-rows: 100
      timeout-seconds: 10
      max-cell-chars: 4000
    write:
      allow-ddl: true
      allow-permissions: false
      allow-raw-sql: false
    transaction:
      idle-timeout-seconds: 120
      max-lifetime-seconds: 600
      max-active: 5
      max-statements: 20
      max-sql-chars: 20000
      script-timeout-seconds: 30
  redis:
    enabled: false
    connection:
      host: ${REDIS_HOST:localhost}
      port: ${REDIS_PORT:6379}
      username: ${REDIS_USERNAME:}
      password: ${REDIS_PASSWORD:}
      database: 0
    limits:
      max-databases: 16
      max-scan-count: 100
      max-items: 100
      max-value-chars: 4000
  mongodb:
    enabled: false
    connection:
      # A non-empty URI replaces all separate connection fields.
      uri: ${MONGODB_URI:}
      host: ${MONGODB_HOST:localhost}
      port: ${MONGODB_PORT:27017}
      username: ${MONGODB_USERNAME:}
      password: ${MONGODB_PASSWORD:}
      auth-source: ${MONGODB_AUTH_SOURCE:admin}
      database: ${MONGODB_DATABASE:test}
    timeout:
      connect: 5s
      read: 30s
      server-selection: 5s
      operation: 30s
    limits:
      default-limit: 20
      max-limit: 200
      max-batch-size: 100
      max-result-bytes: 1048576
    write:
      enabled: true
      allow-full-update: false
      allow-full-delete: false
      allow-drop-database: false
      allow-drop-collection: false
      allow-drop-index: true
      allow-drop-all-indexes: false
  rabbitmq:
    enabled: false
    connection:
      management-url: ${RABBITMQ_MANAGEMENT_URL:http://localhost:15672}
      username: ${RABBITMQ_USERNAME:}
      password: ${RABBITMQ_PASSWORD:}
      virtual-host: ${RABBITMQ_VHOST:/}
      amqp:
        addresses: ${RABBITMQ_AMQP_ADDRESSES:}
        # Omit username/password here to reuse this generation's management credentials.
    timeouts:
      connect-ms: 5000
      operation-ms: 10000
      max-wait-ms: 15000
    limits:
      max-items: 100
      max-messages: 100
      max-samples: 10
      preview-bytes: 4096
      max-payload-bytes: 65536
      max-response-bytes: 1048576
  kafka:
    enabled: false
    connection:
      bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}
      security-protocol: ${KAFKA_SECURITY_PROTOCOL:PLAINTEXT}
      username: ${KAFKA_USERNAME:}
      password: ${KAFKA_PASSWORD:}
    timeouts:
      connect-ms: 5000
      operation-ms: 10000
      max-wait-ms: 15000
    limits:
      max-items: 100
      max-messages: 100
      preview-bytes: 4096
      max-payload-bytes: 65536
      max-response-bytes: 1048576
```

### Connection and execution settings

| YAML section | Configuration |
| --- | --- |
| `omni.auth` | HTTP authentication. `enabled: true` requires a nonempty `token`; clients send it as a Bearer token. Stdio does not require it. |
| `omni.config.http` | Apollo/Nacos connection and read timeouts, expressed as durations such as `3s`. |
| `omni.config.apollo` | Set `enabled: true`, `app-id` and at least one of `meta` or `portal-url`. Startup activation skips the network probe. Meta supports an optional signing `access-key`. Authenticated Portal access uses `openapi-token` or both `portal-username` and `portal-password`. Set `env` to pin the environment. Token-mode writes require an operator. |
| `omni.config.nacos` | Set `enabled: true` and `server-addr` for startup activation. Use one origin such as `http://nacos.example.com:8848`; set `api-mode` to `auto` (default), `server` or `console`. Set `context-path` only to override the default for the selected API. Supply credentials when authentication is enabled. `namespace` is an ID; empty string or `public` selects public. `group` and `file-type` provide operation defaults. |
| `omni.jdbc` | Set `enabled: true` and connection URL/credentials for startup activation. The JDBC driver is selected from the URL. `max-active` and `min-idle` control the pool; `connection-timeout` is in milliseconds. |
| `omni.jdbc.query` | Result row limit, query timeout in seconds, and maximum returned characters per cell. |
| `omni.jdbc.switch` | Candidate connection and validation timeouts in seconds. |
| `omni.jdbc.write` | `allow-ddl` defaults to `true`. Set `allow-permissions: true` for account and permission management, or `allow-raw-sql: true` for raw SQL execution. These switches are independent. |
| `omni.jdbc.transaction` | Idle/lifetime/script timeouts in seconds, concurrent transaction limit, and SQL/statement limits. |
| `omni.mongodb` | Set `enabled: true` to validate and activate at startup. Use `connection.uri` or separate fields. See [MongoDB](#mongodb) for limits and write controls. |
| `omni.redis` | Set `enabled: true` with `connection.host`, `port`, optional credentials, and `database` for startup activation. Keep host and port separate. `limits` bounds database indices, scans, returned items, and value length. |
| `omni.rabbitmq` | Set `enabled: true` with the Management URL, credentials, and virtual host for startup activation. Set `connection.amqp.addresses` to enable publishing and ACK consumption. |
| `omni.kafka` | Set `enabled: true` with `connection.bootstrap-servers` for startup activation. Use `PLAINTEXT` or `SASL_PLAINTEXT` with PLAIN credentials. |

For example, a MySQL URL is `jdbc:mysql://mysql.example.com:3306/example?useUnicode=true&characterEncoding=UTF-8&serverTimezone=UTC`. Set `JDBC_URL`, `JDBC_USERNAME`, and `JDBC_PASSWORD`, then change `omni.jdbc.enabled` to `true` to connect at startup.

All seven connectors are disabled in the example YAML. Their `enabled` flags control startup activation, not whether an agent may connect later. JDBC and MongoDB validate their configured connections during startup; Nacos detects its server version during startup activation; Apollo and Redis initialize without a startup connectivity probe. Runtime connection tools validate their candidate before replacing the active connection.

## Connection lifecycle and tool discovery

With all seven connectors active, `tools/list` reports **68 tools** by default. The `omni.jdbc.write` settings `allow-permissions: true` and `allow-raw-sql: true` register `db_execute_permission` and `db_execute_rawsql`, respectively. Enabling either setting brings the total to **69 tools**. Enabling both brings it to **70 tools**.

With every connector disabled, these nine remain available:

`connector_status`, `apollo_connect`, `nacos_connect`, `db_switch_datasource`, `redis_connect`, `mongo_connect`, `rabbitmq_connect`, and `kafka_connect`, plus the offline `convert_config` tool.

1. Call `connector_status` to inspect active connectors.
2. Activate the required connector using its connection tool and your connection parameters.
3. Have the MCP client refresh `tools/list` to discover the business tools, then call them.

Activation sends tool-list change notifications. Some clients cache the initial tool list and do not expose newly registered tools to the agent automatically. A successful connection or `connector_status` response does not prove that the client refreshed its callable tools. Check the actual `tools/list` response. Reconnecting to an HTTP service preserves the connection if that service stays running; restarting a stdio process resets its state, so runtime activation must be repeated. Clients that only discover tools at startup can use YAML startup activation; runtime registration occurs during application startup, so startup timing should also be considered.

Runtime connection changes are process-wide, memory-only, and never saved to YAML. A process restart restores YAML settings. HTTP and stdio connections do not configure one another. Omitted optional fields use defaults rather than credentials from the previous connection. Failed candidate validation leaves the previous connection available. Runtime disabling is not provided. Status reports activation, not a continuous health check.

## Tool reference

Parameter names in tool calls use camelCase; YAML configuration uses kebab-case. The tables below list required parameters first, followed by optional parameters. The MCP client's discovered input schema is the full parameter contract.

### Shared tools

| Tool | Parameters | Behavior |
| --- | --- | --- |
| `connector_status` | None | Returns activation state, configuration source, and registered tool names for each connector; omits addresses and credentials. |
| `convert_config` | Required: `content`. Optional: `sourceType`, `targetType`. | Offline properties/YAML conversion. Supports `properties`, `yaml`, and `yml`; same-format conversion validates and preserves content. Explicit formats avoid depending on provider defaults. |

### Apollo

| Tool | Parameters | Behavior |
| --- | --- | --- |
| `apollo_connect` | Supply `appId` and at least one of `meta` or `portalUrl`. Optional settings include `cluster`, `namespace`, `fileType`, `accessKey`, `openapiToken`, `portalUsername`, `portalPassword`, `env`, `operator`, `releasedBy`. | Probes the default namespace and returns `readSource` and `published`. Defaults are cluster `default`, namespace `application`, and format `properties`. Portal credentials are validated on use. |
| `apollo_list_app_ids` | None | Returns `appIds` in Portal order for all applications visible to the active Portal credentials. Filter by keyword or prefix in the caller. |
| `apollo_read_config` | Optional: `appId`, `cluster`, `namespace`, `fileType`. | Returns published content, location, SHA-256, source, and release key when provided. Omitted identifiers use active connection defaults. |
| `apollo_read_item` | Required: `key`. Optional: `appId`, `cluster`, `namespace`, `fileType`, `env`. | Reads a properties item's current editing value, comment, and metadata using the active Portal credentials. |
| `apollo_update_config` | Required: `key`, `value`. Optional: `appId`, `cluster`, `namespace`, `fileType`, `env`, `publish`, `operator`, `releasedBy`, `releaseTitle`, `releaseComment`. | Updates an existing properties item to the complete supplied value and preserves its comment. Publishes by default; `publish: false` only saves the editing value. |
| `apollo_create_config` | Required: `key`, `value`. Optional: `comment` and the same target and publication arguments as update. | Creates a new properties item. Saves to the draft by default. |
| `apollo_delete_config` | Required: `key`. Optional: same target and publication arguments as update. | Deletes the exact properties item from the draft. Set `publish: true` to publish the deletion. |

For published YAML reads, missing namespace suffixes are appended according to `fileType`; `.yaml` and `.yml` are significant. Item read/update tools support properties namespaces only. Before updating part of a value, read the full item and preserve everything that should remain. Publication can include a namespace's changes; the tool checks for other unpublished edits, but those checks and publication are not atomic.

### Nacos

| Tool | Parameters | Behavior |
| --- | --- | --- |
| `nacos_connect` | Required: `serverAddr`. Optional: `apiMode`, `contextPath`, `username`, `password`, `namespace`, `group`, `fileType`. | Detects and returns `version` and the selected `apiMode`, validates namespace discovery, and activates/replaces Nacos. Defaults: automatic API selection, public namespace, group `DEFAULT_GROUP`, format `yaml`. |
| `nacos_list_namespaces` | None | Lists namespace IDs, display names, and configuration counts. |
| `nacos_list_and_count_data_ids` | Optional: `namespace`, `group`. | Lists all data IDs and their total count for exactly one namespace/group, following all pages. |
| `nacos_read_config` | Required: `dataId`. Optional: `group`, `namespace`, `fileType`. | Reads unchanged content and SHA-256. `dataId` is exact: no suffix is inferred or added. |
| `nacos_publish_config` | Required: `dataId`, `content`. Optional: `group`, `namespace`, `fileType`. | Creates or replaces the entire document. Content must already match `fileType`; publication never converts it. |

Startup activation and `nacos_connect` probe the version and validate namespace discovery before installing a connection. With startup disabled, no request is sent until `nacos_connect`. A failed replacement leaves the previous connection active.

- `auto` (default) tries Server first. If an endpoint is missing or access is denied (401/403), it tries Console on the same origin. It never guesses a different port. Network failures stop detection.
- `server` probes `/v3/admin/core/state`, then `/v1/console/server/state` for a missing endpoint. The default context is `/nacos`.
- `console` probes `/v3/console/server/state` at the root by default. Nacos 2.x shares its APIs with Server and uses `/v1/console/server/state` under `/nacos`. Neither forced mode switches to the other API.
- Explicit `contextPath` (YAML `context-path`) overrides the default for every probe. Use `/` for the root. Each candidate uses its own login and token cache.

| Server version | Namespace list | Configuration read / publish | Configuration list | Login |
| --- | --- | --- | --- | --- |
| 1.x, 2.0.x, 2.1.x | `/v1/console/namespaces` | `/v1/cs/configs` | `/v1/cs/configs` | `/v1/auth/login` |
| 2.2.x and later 2.x | `/v2/console/namespace/list` | `/v1/cs/configs` | `/v1/cs/configs` | `/v1/auth/login` |
| 3.x Server | `/v3/admin/core/namespace/list` | `/v3/admin/cs/config` | `/v3/admin/cs/config/list` | `/v3/auth/user/login` |
| 3.x Console | `/v3/console/core/namespace/list` | `/v3/console/cs/config` | `/v3/console/cs/config/list` | `/v3/auth/user/login` |

Supply an account with namespace-list access and the required configuration read/write permissions when authentication is enabled. The connector sends 3.x tokens in the `accessToken` header; earlier versions use query/form parameters. Public namespace input remains empty string or `public`, and namespace-list output normalizes the public ID to empty string.

Both `nacos_connect` and `connector_status.nacos` report `version` and the selected `apiMode`. Requests and MCP sessions in one process reuse that connection's API selection; business endpoint failures never trigger version probing or API downgrade. Read authentication may refresh a token and retry once on the same API; publications are never automatically replayed. Reconnect with `nacos_connect` after a server upgrade. Restarting the process discards the cached version and runtime settings.

Compatibility tests model representative 1.4.x, 2.0/2.1, 2.2, 2.4, 3.0 and 3.2 contracts with local HTTP peers and a Postman simulation. These are not an exhaustive live-server certification of every patch release.

### JDBC

| Tool | Parameters | Behavior |
| --- | --- | --- |
| `db_switch_datasource` | Required: `jdbcUrl`, `username`, `password`. Optional: `schema`. | Validates a candidate JDBC connection and switches the process-wide target. Also activates JDBC when initially disabled. |
| `db_list_tables` | None | Lists up to 500 tables/views with available comments and catalog/schema information. |
| `db_describe_table` | Required: `tableName`. Optional: `schemaName`. | Returns columns, types, defaults, comments, primary keys, indexes, foreign keys, and unique constraints where supported. |
| `db_query` | Required: `sql`. Optional: `parameters`, `maxRows`. | Runs one read-only SELECT or WITH SELECT. Supports ordinary EXPLAIN SELECT on MySQL, PostgreSQL, and StarRocks. |
| `db_execute_dml` | Required: `sql`. Optional: `parameters`. | Executes one INSERT, UPDATE, DELETE, MERGE, or UPSERT supported by the database; returns affected rows and supported generated keys. Executes independently of explicit transaction handles. |
| `db_execute_ddl` | Required: `sql`. | Executes one CREATE, ALTER, DROP, TRUNCATE, or RENAME statement when DDL is enabled. |
| `db_execute_permission` | Required: `sql`. | Executes one supported permission, account, or role statement when explicitly enabled. Returns `success` and `datasourceId`. |
| `db_execute_rawsql` | Required: `sql`. | Sends raw SQL unchanged to the active database when explicitly enabled. Returns ordered query results and update counts. |
| `db_execute` | Required: `sql`. Optional: `transactionId`. | Opens an explicit transaction with `BEGIN`, executes SQL on its retained connection, and closes it with `COMMIT` or `ROLLBACK`. |

Use the connected database's SQL dialect. `db_query` and `db_execute_dml` bind values with `?` placeholders and `parameters`. Neither RETURNING nor OUTPUT is supported by the DML tool. `db_query` rejects writes, locking clauses, EXPLAIN ANALYZE, and EXPLAIN options. Oracle/SQL Server estimated plans use `db_execute` instead.

Explicit transactions belong to their MCP session and require `db_execute` for every statement; the other query/DML tools do not participate in them. Pass the ID returned by `BEGIN` on subsequent calls. Existing transactions retain their original data source across switches. Execution errors require rollback. StarRocks does not support opening these explicit transactions. Transaction scripts allow SELECT, supported EXPLAIN, DML, and TRUNCATE; other DDL and session-control statements are rejected. MySQL/Oracle TRUNCATE can implicitly commit and cannot be treated as rollback-safe.

#### Permissions and accounts

Set `omni.jdbc.write.allow-permissions: true` in the server configuration. The tool becomes discoverable when JDBC is active. It runs outside explicit transactions on the current process-wide data source and uses the database account already configured for that data source. The database enforces the account's authorization and version-specific syntax.

| Database | Account, role, and source operations |
| --- | --- |
| MySQL | `CREATE/ALTER/DROP USER`, `RENAME USER`, `SET PASSWORD`, `CREATE/DROP ROLE`, and `SET DEFAULT ROLE`. Use `ACCOUNT LOCK/UNLOCK` for login status and `'user'@'host'` for the allowed source. `RENAME USER` can change the host of an existing account. |
| PostgreSQL | `CREATE/ALTER/DROP USER` or `ROLE`. Use `LOGIN/NOLOGIN`, `PASSWORD`, and `VALID UNTIL` for login and password settings. `ALTER ROLE ... SET/RESET role` configures role selection at login, optionally within one database. Source rules are configured in `pg_hba.conf`. |
| Oracle | `CREATE/ALTER/DROP USER` and `CREATE/ALTER/DROP ROLE`. Use `IDENTIFIED BY`, `ACCOUNT LOCK/UNLOCK`, and `DEFAULT ROLE` as supported by the account. Source rules are configured in Oracle Net. |
| SQL Server | `CREATE/ALTER/DROP LOGIN` and `CREATE/ALTER/DROP USER` for SQL logins, mapped users, and contained users. Use `ALTER LOGIN ... ENABLE/DISABLE` for server login status. Supports `CREATE/DROP [SERVER] ROLE` and `ALTER [SERVER] ROLE ... ADD/DROP MEMBER`. Source rules are configured in the deployment firewall. |
| StarRocks | `CREATE/ALTER/DROP USER`, `CREATE/DROP ROLE`, `SET PASSWORD`, and default role settings. Use `'user'@'host'` to restrict the source. Changing the host means creating the new identity, granting its permissions, and explicitly dropping the old identity. Account lock and unlock are unavailable. |

All five dialects accept native `GRANT` and `REVOKE`. Submit one statement per call. Comments and SQL batches are rejected. Passwords are SQL literals in the MCP request and may be retained by the client. The tool omits raw SQL from its responses and redacts driver errors. Use standard doubled quotes for embedded quotes in ordinary string literals when the database's backslash behavior can vary by session.

#### Raw SQL

Set `omni.jdbc.write.allow-raw-sql: true` to expose `db_execute_rawsql` when JDBC is active. The tool passes the entire `sql` string to JDBC in one execution. The driver and database handle syntax, multiple statements, transaction behavior, and access control.

Each call starts in auto-commit and discards its connection afterwards. Session settings and open transactions cannot carry over to subsequent calls. Earlier statements in a batch may take effect even if execution later returns an error.

The response includes `datasourceId`, `results`, and `resultsTruncated`. Query rows are arrays in `columns` order, with the configured query row and cell limits. Update counts are returned as `affectedRows`. The tool returns up to 20 JDBC results and uses the configured query timeout. Errors include the vendor code and SQLState when available.

### Redis

| Tool | Parameters | Behavior |
| --- | --- | --- |
| `redis_connect` | Required: `host`. Optional: `port`, `username`, `password`, `database`. | Uses PING to validate and activate/replace a standalone Redis connection. Defaults: port `6379`, database `0`. |
| `redis_scan_keys` | Optional: `pattern`, `cursor`, `count`. | Uses SCAN to page through matching keys. Start with cursor `"0"` and continue using `nextCursor`. |
| `redis_inspect_key` | Required: `key`. | Returns existence, type, TTL, and size without changing data. |
| `redis_read_key` | Required: `key`. Optional: `maxItems`. | Reads bounded string/list/set/hash/zset content. |
| `redis_write_key` | Required: `key`, `type`, and the value field appropriate for the type. Optional: `ttlSeconds`. | Writes one key. Use `value` for string; `values` for list/set; `fields` for hash; `scoreMembers` for zset. |
| `redis_delete_keys` | Required: `keys`. | Deletes up to 100 supplied keys and returns the removed count. |
| `redis_expire_key` | Required: `key`, `ttlSeconds`. | Sets expiry; `0` removes expiry with PERSIST rather than deleting the key. |
| `redis_select_db` | Required: `db`. | Changes the Redis logical database for all sessions in this process. |

Lists append to the tail, sets add members, hashes merge fields, and sorted sets add/update member scores. Supply a positive `ttlSeconds` to `redis_write_key` to set expiry. Keep the logical database stable during a multi-page scan. Redis Cluster and Sentinel connection modes are not provided.

### MongoDB

Only `mongo_connect` is visible before activation. Supply `uri` alone (for example `mongodb://localhost:27017/test`) or use `host` with optional `port` (27017), `username`, `password`, `authSource` (admin) and `database` (test). With a URI, specify the appropriate authentication database in the URI. YAML `connection.uri` takes precedence over separate fields. Use a least-privilege account.

Startup and runtime activation probe the candidate with ping and authorized collection discovery. A successful probe does not guarantee access to every collection. Each generation owns a Spring Data MongoDB database factory and a synchronous driver client. Replacement waits for in-flight calls to finish, swaps the target and closes the old client. A failed probe leaves the previous generation and its selection intact. Write retries are disabled and unacknowledged writes are rejected.

Refresh `tools/list` to discover the following 21 tools. Each database-scoped call accepts an optional `database` override unless explicitly required. Omitting it captures the process-wide selection once per call. Selecting a database does not create it or replace the client.

| Tool | Parameters and behavior |
| --- | --- |
| `mongo_list_databases` | List authorized databases and their sizes. |
| `mongo_select_db` | Require `database`. Probe before changing the shared default. |
| `mongo_inspect_database` | Get database statistics and the server version when available. |
| `mongo_drop_database` | Require `database` and matching `confirm`. Disabled by default. |
| `mongo_list_collections` | List authorized collection names. |
| `mongo_inspect_collection` | Get statistics for `collection`. Optional `sampleSize` returns documents and inferred top-level types. |
| `mongo_create_collection` | Create `collection`. |
| `mongo_rename_collection` | Rename `collection` to `newName` within the database. Existing targets are protected. |
| `mongo_drop_collection` | Require `collection` and matching `confirm`. Disabled by default. |
| `mongo_insert` | Supply `collection` and an ordered `documents` array of 1–100 items by default. Check inserted IDs or partial failure details. |
| `mongo_find` | Supply `collection`. Optional `filter`, `projection`, `sort`, `skip`, `limit` and index key document `hint`. Use `limit: 1` for a single match. |
| `mongo_count` | Count documents in `collection` with optional `filter`. Use `estimated: true` only without a filter. |
| `mongo_distinct` | Supply `collection` and `field`. Optional `filter` and `limit`. |
| `mongo_update` | Require `collection`, `filter` and an operator document `update`. Optional `many`, `upsert`, `arrayFilters` and `confirmAll`. |
| `mongo_replace` | Replace one match using `collection`, `filter`, `replacement` and optional `upsert`. Omitted fields are removed. |
| `mongo_delete` | Require `collection` and `filter`. Optional `many` and `confirmAll`. |
| `mongo_list_indexes` | Get index definitions for `collection`. |
| `mongo_create_index` | Supply `collection` and ordered `keys`. Optional `indexName`, `unique`, `sparse`, `partialFilterExpression`, `expireAfterSeconds`. TTL indexes can delete existing data. |
| `mongo_drop_index` | Supply `collection` and `indexName`. A wildcard requires both index drop flags and `confirm` equal to the collection name. |
| `mongo_explain` | Use the find parameters to run an execution statistics plan. |
| `mongo_aggregate` | Supply `collection`, a read-only `pipeline` array and optional `limit`. Nested `$out`, `$merge` and JavaScript are rejected. |

Use JSON objects with [MongoDB Extended JSON](https://www.mongodb.com/docs/manual/reference/mongodb-extended-json/) for typed BSON values. Results preserve canonical BSON types including numeric widths, ObjectId, dates, Decimal128 and binary subtypes. Plain strings stay strings. Shell code, raw commands, user management and server administration are outside the connector's scope.

Find, distinct and aggregate default to 20 items with a maximum of 200. Lists use the maximum. Check `truncated` and use a stable sort and pagination for large queries. The output limit does not bound server work. A result over 1 MiB fails by default. Reduce the limit or project fewer fields. The operation timeout defaults to 30 seconds.

Set `omni.mongodb.write.enabled: false` for read-only use. Write switches are checked at invocation, so the tool list stays stable. Database and collection drops require their respective YAML switches. Named index drops are enabled by default. Updates and deletes affect one match unless `many: true`. Use a positive field condition such as equality, a range or a list of values in every alternative. Unrestricted filters (including empty, negation-only or regex-only filters) require `many: true`, `confirmAll: true` and `allow-full-update` or `allow-full-delete`. This checks filter structure. A qualifying filter can still match every document. Preview the count before a multi-write.

### RabbitMQ

| Tool | Parameters | Behavior |
| --- | --- | --- |
| `rabbitmq_connect` | Required: `managementUrl`, `username`, `password`. Optional: `virtualHost`, `amqpAddresses`, `amqpUsername`, `amqpPassword`. | Validates and activates/replaces RabbitMQ. Defaults: virtual host `/`. Supply comma-separated AMQP addresses to enable publishing and consumption. |
| `rabbitmq_list_queues` | Optional: `nameContains`, `page`, `pageSize`. | Lists queue types, Ready and Unack counts, and consumer counts. |
| `rabbitmq_inspect_queue` | Required: `queue`. | Returns counts, rates, arguments, and effective policies. Missing metrics remain null. |
| `rabbitmq_list_bindings` | Required: exactly one of `queue` or `exchange`. Optional: `page`, `pageSize`. | Lists bindings for the selected queue or exchange. |
| `rabbitmq_list_consumers` | Optional: `queue`, `page`, `pageSize`. | Lists ACK modes, prefetch, and channel identifiers. |
| `rabbitmq_inspect_channel` | Required: `channelName`. | Returns channel-wide Unack counts and application connection details. |
| `rabbitmq_sample_messages` | Required: `queue`. Optional: `count`. | Fetches Ready messages and requeues them. Defaults: count `3`, maximum `10`. Changes delivery state and may affect ordering; cannot inspect Unack bodies. |
| `rabbitmq_publish_message` | Required: `exchange`, `routingKey`, `payload`. Optional: `encoding`, `headers`, `contentType`, `messageId`, `correlationId`, `persistent`. | Publishes with mandatory routing and publisher confirms. An empty exchange selects the default exchange. Headers have string values; `persistent` defaults to `true`. |
| `rabbitmq_consume_messages` | Required: `queue`. Optional: `count`, `maxWaitMs`. | Pulls and ACKs messages, removing them. `ackStatus=SENT` is not a broker receipt or business processing guarantee. |

RabbitMQ requires an HTTP Management API, including any reverse-proxy prefix in `managementUrl`. Management-only connections support inspection and sampling; publish/consume return `CAPABILITY_NOT_CONFIGURED` without AMQP addresses. When AMQP addresses are supplied, both connections must validate. Omitted AMQP credentials reuse the Management credentials from the same connection request, never from a previous target.

### Kafka

| Tool | Parameters | Behavior |
| --- | --- | --- |
| `kafka_connect` | Required: `bootstrapServers`. Optional: `securityProtocol`, `username`, `password`. | Validates metadata and activates/replaces Kafka. Supply comma-separated bootstrap servers. Connection success does not validate every resource permission. |
| `kafka_list_topics` | Optional: `nameContains`, `includeInternal`, `limit`. | Lists topics; internal topics are excluded by default. |
| `kafka_inspect_topic` | Required: `topic`. Optional: `limit`. | Returns partition leaders, replicas, ISR, and retained offset boundaries. |
| `kafka_list_consumer_groups` | Optional: `nameContains`, `limit`. | Lists consumer groups. |
| `kafka_inspect_consumer_group` | Required: `groupId`. Optional: `topic`, `limit`. | Returns members, assignments, committed/end offsets, and lag. Missing or out-of-range offsets are not zero lag. |
| `kafka_read_records` | Required: `topic`, `partition`. Optional: `start`, `offset`, `timestampMs`, `count`, `maxWaitMs`. | Reads without group membership or commits. `start` accepts `latest` (default), `earliest`, `offset`, or `timestamp`. Latest reads a recent offset window, not necessarily exactly N records. |
| `kafka_publish_record` | Required: `topic`, `payload`. Optional: `key`, `partition`, `encoding`, `headers`. | Publishes a record and returns the broker partition, offset, and timestamp. Keys and header values are strings. |
| `kafka_consume_records` | Required: `topic`, `groupId`. Optional: `count`, `maxWaitMs`, `commit`, `offsetReset`. | Joins the group and may rebalance other consumers. `commit` defaults to `false`; when enabled, commits only returned records. `offsetReset` accepts `earliest` (default), `latest`, or `none`. |

Kafka supports `PLAINTEXT` or `SASL_PLAINTEXT` with PLAIN. TLS, SCRAM, Kerberos, and OAuth are not supported. Lag is an offset distance, not proof of business processing or an exact message count. Producer idempotence does not deduplicate repeated MCP tool calls.

For both RabbitMQ and Kafka, message encoding is `utf8` (default) or `base64`. Reads preserve message identifiers, correlation headers, and Kafka topic/partition/offset. JSON bodies remain original text. Default limits are: list size `50` (maximum `100`), reads/consumes `10` (maximum `100`), preview `4096` bytes, publish payload `65536` bytes, message result `1 MiB`, and wait `5s` (maximum `15s`). Configure limits under `omni.rabbitmq.limits` / `omni.kafka.limits` and timeouts under each connector's `timeouts` (`connect-ms`, `operation-ms`, `max-wait-ms`).

Both connectors require existing topics/exchanges/queues and suitable permissions. Consumers are short-lived; no persistent subscription or cross-call ACK handle exists. Resource creation, purge, and offset reset operations are not exposed. Publisher confirmation does not mean business processing succeeded. Unknown publish, ACK, or commit outcomes must not be blindly retried.

## Calling tools

The examples below are the `params` object of an MCP `tools/call` request. Pass `name` and `arguments` through your MCP client after initialization; these are not REST endpoints. For example, a full protocol request looks like:

```json
{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"connector_status","arguments":{}}}
```

### Apollo: connect, then read

```json
{"name":"apollo_connect","arguments":{"meta":"http://apollo.example.com:8080","appId":"example-app","cluster":"default","namespace":"application","fileType":"properties"}}
```

```json
{"name":"apollo_read_config","arguments":{}}
```

Set `portalUrl` to the base URL of the Apollo management UI, including its deployment path when present. If the Portal permits anonymous reads, omit all credentials for read-only access. Writes require authentication. For authenticated access, supply `openapiToken` to use Portal OpenAPI, or supply `portalUsername` and `portalPassword` to use the built-in Portal sign-in form. A configured Token takes precedence. If the Portal rejects the Token, the tool reports an authentication error. To find IDs starting with `sq`, filter the returned `appIds` in the agent.

```json
{"name":"apollo_list_app_ids","arguments":{}}
```

Portal-only example with a pinned environment:

```json
{"name":"apollo_connect","arguments":{"appId":"example-app","portalUrl":"https://portal.example.com","openapiToken":"<token>","env":"DEV"}}
```

Add `meta` to enable automatic fallback. Every connection probe and published read tries Meta/ConfigService first when configured. Any read failure including authentication denial or a missing namespace triggers a Portal attempt when configured. Both failures are reported if neither succeeds. The next request retries Meta. Meta alone supports published reads. Portal operations always use Portal credentials.

`apollo_read_config` returns `valueSource=PUBLISHED` and `source=META` or `PORTAL`. Portal reads use the latest active namespace release, which can differ from runtime gray releases or inherited configuration. A visible namespace without a release permits connection with `published=false`. Published reads then return `NOT_PUBLISHED`. An empty published properties map is a successful empty read. Only `apollo_read_item` returns the editing value (`EDITING`).

Portal results report `env` and `envSource`. An explicit item or connection environment wins (`EXPLICIT`). Otherwise the tool queries the app's environments for the requested cluster, preferring a unique Meta URL match (`META_MATCH`) if the deployment supplies `metaServer` or `meta`. Standard responses may omit both. A sole candidate is used automatically (`UNIQUE`), even when the offline Meta address cannot be verified. Pin `env` before sensitive writes or migrations. If discovery fails or is ambiguous, specify `env` explicitly.

Token-mode writes use `operator` and default `releasedBy` to the editor if a separate publisher is omitted. Form login uses the authenticated Portal account for editing and publishing. Any supplied or configured actor must match that account.

```json
{"name":"apollo_read_item","arguments":{"key":"service.url"}}
```

```json
{"name":"apollo_update_config","arguments":{"key":"service.url","value":"https://api.example.com/v2","publish":false}}
```

```json
{"name":"apollo_create_config","arguments":{"key":"service.timeout","value":"5000","comment":"Milliseconds"}}
```

```json
{"name":"apollo_delete_config","arguments":{"key":"service.timeout","publish":true}}
```

Create and delete default to saving drafts. To publish an earlier addition, call create with the same key, value, and comment and set `publish: true` while the key is still absent from the active release. To publish an earlier draft deletion, call delete with `publish: true` while the key is still in the active release. Publication stops if other configuration values have unpublished changes. On `WRITE_RESULT_UNKNOWN`, read the editing item and active release before retrying.

### Nacos: discover, read, then publish

For a Console-only connection, force the mode as shown below.

```json
{"name":"nacos_connect","arguments":{"serverAddr":"https://console.example.com","apiMode":"console","username":"example-user","password":"<password>"}}
```

For automatic detection, omit the mode.

```json
{"name":"nacos_connect","arguments":{"serverAddr":"http://nacos.example.com:8848","username":"example-user","password":"<password>","namespace":"example-namespace-id","group":"EXAMPLE_GROUP","fileType":"yaml"}}
```

```json
{"name":"nacos_list_namespaces","arguments":{}}
```

```json
{"name":"nacos_list_and_count_data_ids","arguments":{"namespace":"example-namespace-id","group":"EXAMPLE_GROUP"}}
```

```json
{"name":"nacos_read_config","arguments":{"dataId":"example.yaml"}}
```

Publish only after reviewing the complete replacement document, then read it back:

```json
{"name":"nacos_publish_config","arguments":{"dataId":"example.yaml","content":"app:\n  name: example\n","fileType":"yaml"}}
```

To convert formats explicitly before publishing:

```json
{"name":"convert_config","arguments":{"content":"app.name=example\n","sourceType":"properties","targetType":"yaml"}}
```

### JDBC: connect and query

```json
{"name":"db_switch_datasource","arguments":{"jdbcUrl":"jdbc:mysql://mysql.example.com:3306/example?serverTimezone=UTC","username":"example-user","password":"<password>"}}
```

```json
{"name":"db_list_tables","arguments":{}}
```

```json
{"name":"db_describe_table","arguments":{"tableName":"example_items"}}
```

```json
{"name":"db_query","arguments":{"sql":"SELECT id, name FROM example_items WHERE id = ?","parameters":[1],"maxRows":10}}
```

The following DML assumes the example table already exists and independently applies the change:

```json
{"name":"db_execute_dml","arguments":{"sql":"UPDATE example_items SET name = ? WHERE id = ?","parameters":["updated",1]}}
```

To control the transaction instead, use the same MCP session for all these calls. Replace `<transaction-id>` with the ID returned by `BEGIN`; `db_execute` accepts SQL literals, not a `parameters` array:

```json
{"name":"db_execute","arguments":{"sql":"BEGIN"}}
```

```json
{"name":"db_execute","arguments":{"sql":"UPDATE example_items SET name = 'temporary' WHERE id = 1","transactionId":"<transaction-id>"}}
```

```json
{"name":"db_execute","arguments":{"sql":"ROLLBACK","transactionId":"<transaction-id>"}}
```

Use `COMMIT` instead of `ROLLBACK` when the changes should be saved. DDL is a separate operation, for example:

```json
{"name":"db_execute_ddl","arguments":{"sql":"CREATE TABLE example_items (id BIGINT PRIMARY KEY, name VARCHAR(100))"}}
```

With permission management enabled, explicit MySQL object names can target a different database from the connection default:

```json
{"name":"db_execute_permission","arguments":{"sql":"GRANT SELECT ON db2.example_items TO 'reader'@'192.0.2.10'"}}
```

### Redis: connect and write each supported type

```json
{"name":"redis_connect","arguments":{"host":"redis.example.com","port":6379,"password":"<password>","database":0}}
```

Each call below writes one example key with a 300-second TTL:

```json
{"name":"redis_write_key","arguments":{"key":"example:string","type":"string","value":"hello","ttlSeconds":300}}
```

```json
{"name":"redis_write_key","arguments":{"key":"example:list","type":"list","values":["hello"],"ttlSeconds":300}}
```

```json
{"name":"redis_write_key","arguments":{"key":"example:set","type":"set","values":["hello"],"ttlSeconds":300}}
```

```json
{"name":"redis_write_key","arguments":{"key":"example:hash","type":"hash","fields":{"message":"hello"},"ttlSeconds":300}}
```

```json
{"name":"redis_write_key","arguments":{"key":"example:zset","type":"zset","scoreMembers":{"hello":1.5},"ttlSeconds":300}}
```

Read back a value, check its TTL, or scan the example keys:

```json
{"name":"redis_read_key","arguments":{"key":"example:hash"}}
```

```json
{"name":"redis_inspect_key","arguments":{"key":"example:hash"}}
```

```json
{"name":"redis_scan_keys","arguments":{"pattern":"example:*","cursor":"0","count":100}}
```

### MongoDB: connect, insert and query typed data

```json
{"name":"mongo_connect","arguments":{"host":"localhost","database":"demo","authSource":"admin","username":"<username>","password":"<password>"}}
```

Refresh tools, then use a disposable collection for the write examples.

```json
{"name":"mongo_insert","arguments":{"collection":"orders","documents":[{"orderId":"demo-1","amount":{"$numberDecimal":"19.90"},"createdAt":{"$date":"2026-01-01T00:00:00Z"},"tags":["new"],"note":null}]}}
```

```json
{"name":"mongo_update","arguments":{"collection":"orders","filter":{"orderId":"demo-1"},"update":{"$addToSet":{"tags":"reviewed"},"$inc":{"revision":1}}}}
```

```json
{"name":"mongo_find","arguments":{"collection":"orders","filter":{"orderId":"demo-1"},"sort":{"_id":1},"limit":1}}
```

```json
{"name":"mongo_aggregate","arguments":{"collection":"orders","pipeline":[{"$group":{"_id":null,"total":{"$sum":"$amount"}}}]}}
```

### RabbitMQ: connect, inspect, then publish

```json
{"name":"rabbitmq_connect","arguments":{"managementUrl":"http://rabbitmq.example.com:15672","username":"example-user","password":"<password>","amqpAddresses":"rabbitmq.example.com:5672"}}
```

Refresh the tool list after connecting, then inspect the target queue:

```json
{"name":"rabbitmq_inspect_queue","arguments":{"queue":"orders"}}
```

For backlog diagnostics, inspect consumers and their channels, then correlate sampled Ready messages with application logs using existing identifiers. Sampling requeues messages and may affect ordering. To exercise a partial business flow, publish a test event to an existing queue:

```json
{"name":"rabbitmq_publish_message","arguments":{"exchange":"","routingKey":"orders","payload":"{\"orderId\":123}","contentType":"application/json","correlationId":"debug-123"}}
```

### Kafka: connect, read, then simulate consumption

```json
{"name":"kafka_connect","arguments":{"bootstrapServers":"kafka.example.com:9092"}}
```

Refresh the tool list after connecting. Inspect consumer groups and partitions when diagnosing backlog, then read a recent offset window without joining a group or committing offsets:

```json
{"name":"kafka_read_records","arguments":{"topic":"orders","partition":0,"start":"latest","count":3}}
```

To simulate bounded group consumption, use a dedicated test group:

```json
{"name":"kafka_consume_records","arguments":{"topic":"orders","groupId":"debug-orders","commit":false,"count":3}}
```

Using a business Kafka group affects its assignment and, with `commit: true`, its future consumption position. Correlate returned records with application logs using their existing identifiers.

## Errors and write verification

Check tool results for `isError`, `success`, and any returned error code before continuing. Connection success does not prove that every operation is authorized by the upstream service. Read configurations before replacing them and read back after publication to verify the returned content/hash. On `WRITE_RESULT_UNKNOWN`, inspect the target before retrying: the write may already have completed. On an uncertain transaction commit/rollback, inspect database state rather than replaying the write.

See [AGENT_GUIDE.md](AGENT_GUIDE.md) for detailed transaction, publication, and recovery rules.

## Build from source

Select JDK 25+ and run Maven 3.8+ recursively from the project root:

```powershell
mvn clean package
mvn clean package '-Dbase.export.path={yourExpectedPath}'
```

The default export is `target/release/omni-connect-mcp/omni-connect-mcp.jar`. Replace `{yourExpectedPath}` with your desired absolute output directory; the second command exports the JAR to `{yourExpectedPath}/omni-connect-mcp/omni-connect-mcp.jar`. Maven exports only the runnable JAR. Copy the example YAML and required platform launchers separately when assembling a deployment from a local build. Intermediate artifacts remain in module `target/` directories.

Tests are skipped by default. Run `mvn clean verify -DskipTests=false` to execute them and `python tests/test_release.py` with `JAVA_HOME` set to JDK 25 to exercise the packaged JAR and launchers.

For opt-in MongoDB tests, set `OMNI_MONGODB_ACCEPTANCE=true`, `MONGODB_USERNAME` and `MONGODB_PASSWORD` in the test environment. Use a local MongoDB at `localhost:27017` with authentication against `admin`. Run `mvn verify -DskipTests=false` for HTTP coverage, then `python tests/test_mongodb_stdio.py` for the staged JAR. The stdio test requires permission to create and drop a randomly named `omni_test_*` database. It cleans up in a finally block.
