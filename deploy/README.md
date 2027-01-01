# Deploying Lakecursor

These examples use the [standalone Compose file](../compose.yaml) and the published Lakecursor images.

## Before You Start

Keep the service on loopback until you have configured authentication and TLS.
An in-memory server loses its reports and reader positions on restart. Choose
[PostgreSQL or SQLite](../docs/storage.md) if that history needs to survive.
After startup, check [the exported metrics](../docs/observability.md) alongside
the reader positions in the dashboard.

## Basic Auth

Set a single credential at deployment. The server reads it at startup. Every HTTP route including the dashboard, scripts, storage actions, SDK downloads and health checks shares the same credential with gRPC ingestion. A credential holder can administer storage. There are no other login methods or roles. Restrict storage routes at the gateway if reporters should only write events.

| Variable | Set on | Purpose |
| --- | --- | --- |
| LAKECURSOR_BASIC_USER | Server and reporting processes | Nonempty username without a colon |
| LAKECURSOR_BASIC_PASSWORD_FILE | Same | Path to a mounted UTF-8 password file. Trailing line endings are discarded. |
| LAKECURSOR_BASIC_PASSWORD | Same | Password from an environment secret instead of a file |
| LAKECURSOR_BASE_PATH | Server | HTTP mount point when a proxy preserves the prefix. Defaults to / |
| LAKECURSOR_MAX_REPORT_BYTES | Server, optionally Java readers | Maximum bytes per gRPC message or HTTP report body, server default 1048576. Set the same value on readers to skip oversized uploads. |
| LAKECURSOR_REPORT_ENDPOINT | Compose smoke jobs | Reader endpoint, defaults to the HTTP dashboard URL |
| LAKECURSOR_URL | Compose smoke jobs | Full HTTP(S) base URL of Lakecursor, including any public prefix |
| LAKECURSOR_PROXY_URL | Java reporters | Optional HTTP forward proxy URL with explicit port |

Unset all three credential variables for an open local deployment. Incomplete credentials, empty values, control characters, unreadable files or both password sources prevent server startup. Configure the same variables on Flink JobManagers and Spark drivers. Invalid client settings can drop observations. Restart the server and reporting processes after rotating credentials. Never embed secrets in endpoint URLs, checkpoint configuration or source control.

Use HTTPS and TLS gRPC outside trusted local networks. [RFC 7617](https://www.rfc-editor.org/rfc/rfc7617) defines Basic authentication. Base64 credentials are reversible. Lakecursor listens on plaintext HTTP and gRPC behind your TLS terminator. The Compose ports bind to host loopback. Keep the upstream network private, avoid logging Authorization and disable shared response caching.

## Compose Example Using a Secret

Create the password file outside the checkout. Save this as `compose.auth.yaml` alongside `compose.yaml`. Mount secrets into every service you run. The example enables the main service and mixed smoke jobs.

```yaml
services:
  lakecursor:
    environment: &auth
      LAKECURSOR_BASIC_USER: lakecursor
      LAKECURSOR_BASIC_PASSWORD_FILE: /run/secrets/lakecursor_password
    secrets: [lakecursor_password]
  flink:
    environment: *auth
    secrets: [lakecursor_password]
  spark:
    environment: *auth
    secrets: [lakecursor_password]
secrets:
  lakecursor_password:
    file: ${LAKECURSOR_SECRET_PATH:?Set the host path to a readable password file}
```

Supply the host path to Compose. The service UID 10001 must be able to read the mounted file. For environment-only deployments, omit this override and inject the username and password through your deployment environment. Compose forwards those variables to the server, demo and smoke profiles.

Run `docker compose -f compose.yaml -f compose.auth.yaml up -d lakecursor` then open the dashboard. A browser prompts once for the credential. Probe with `curl --user lakecursor https://metrics.example.org/lakecursor/healthz` to enter the password interactively. Missing credentials return 401 with a Basic challenge. With gRPC, send lowercase `authorization` metadata on each request. Invalid credentials return UNAUTHENTICATED.

## Reverse Proxy

The dashboard uses relative links and API paths. The Connect panel calculates the HTTP endpoint from the browser URL. No forwarded identity or host headers are required. Keep the trailing slash on the public dashboard URL.

- **Strip the prefix** using [lakecursor.conf](lakecursor.conf) inside the TLS virtual host. Leave LAKECURSOR_BASE_PATH unset. The [Nginx proxy_pass URI](https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_pass) ends with a slash so the upstream receives /api/v1/events.
- **Preserve the prefix** by setting LAKECURSOR_BASE_PATH=/lakecursor and forwarding the unchanged URI with `proxy_pass http://lakecursor:7878;`. Send both /lakecursor and /lakecursor/ to that upstream. The server redirects the first URL to the second and preserves query parameters. Root HTTP routes are unavailable in this mode.
- **gRPC** uses a separate HTTP/2 TLS listener or service location. Keep the fully qualified method path unchanged. For Nginx use `location /lakecursor.v1.Ingestion/ { grpc_set_header Authorization $http_authorization; grpc_pass grpc://lakecursor:50051; }`. The HTTP base path has no effect on gRPC.

## Forward Proxy

The reader JAR sends JSON over HTTP(S). `lakecursor` means `http://lakecursor:7878/`. A URL such as `https://metrics.example.org/lakecursor/` preserves the gateway prefix.

For gRPC, add `lakecursor-grpc-<version>.jar` alongside the reader JAR and use `grpc://lakecursor:50051` or `grpcs://metrics.example.org` (TLS, port 443). With the optional JAR, HTTP(S) starts with JSON and uses binary Protobuf for later reports when the server advertises `application/protobuf` in `Accept-Post`. The URL and TLS settings stay the same. An HTTP 415 response switches the sender back to JSON for that registration.

Compose smoke jobs read the dashboard through `LAKECURSOR_URL`. Override `LAKECURSOR_REPORT_ENDPOINT` to send reports to a separate listener. The smoke images use the thin readers. To test the optional transport, extract the SDK and mount its gRPC JAR into the container. Set `LAKECURSOR_GRPC_JAR` to the mounted path for Maven's integration test classpath. For example, with the SDK extracted in the current directory, run

```sh
docker compose -f compose.tools.yaml run --rm -v ./lakecursor-grpc-0.0.4.jar:/opt/lakecursor-grpc.jar:ro -e LAKECURSOR_GRPC_JAR=/opt/lakecursor-grpc.jar -e LAKECURSOR_REPORT_ENDPOINT=grpc://lakecursor:50051 flink-smoke
```

To route Lakecursor requests through a network proxy, set `LAKECURSOR_PROXY_URL=http://proxy.example.org:3128` on the coordinator or driver. The proxy setting applies only to reporting traffic. The proxy must allow CONNECT to the destination port for gRPC and HTTPS. Authenticated forward proxies are outside this version. With no explicit proxy, the JVM uses its networking defaults.

## Kafka-Compatible Brokers

The optional server-side [Kafka collector](../docs/kafka.md) uses the configured bootstrap servers and read-only broker credentials. Set `LAKECURSOR_KAFKA_BOOTSTRAP_SERVERS` to enable it. The standard Compose deployment passes the Kafka configuration variables through to the service.

## Packaging

Use `mise run build:images` to build the server and two versioned pipeline images. The server uses a stripped, statically linked musl binary with size optimization and thin LTO. Its scratch image runs as UID 10001 and contains no shell or JVM. Use the HTTP health endpoint from outside the container. The Java 17 images contain the connectors and their own classpaths, so they can run without Maven or a source checkout. See the [mixed smoke setup](../docs/testing.md) for the temporary RustFS network and catalog.

Run `mise run sdk` from the checkout to test and build all Java 17 reader modules. Run `mise run sdk:verify` to check the archive, then extract `dist/lakecursor-sdk-v1.tar.gz` into an empty directory. Choose the JAR for your engine version, table format and, for Spark, Scala binary version. The archive includes the schema, test vectors and setup guides. The application supplies its engine and table connector.

Use `docker compose pull lakecursor` to fetch the pinned server or build from source with `mise run build`. Run the Rust linter and tests in Linux with `docker build --target test .`. Persistent PostgreSQL tests require disposable databases as described in the [testing guide](../docs/testing.md).
