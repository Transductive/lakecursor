# Deploying Lakewatch

## Basic Auth

Set a single credential at deployment. The server reads it at startup. Every HTTP route including the dashboard, scripts, storage actions, SDK downloads and health checks shares the same credential with gRPC ingestion. A credential holder can administer storage. There are no other login methods or roles. Restrict storage routes at the gateway if reporters should only write events.

| Variable | Set on | Purpose |
| --- | --- | --- |
| LAKEWATCH_BASIC_USER | Server and reporting processes | Nonempty username without a colon |
| LAKEWATCH_BASIC_PASSWORD_FILE | Same | Path to a mounted UTF-8 password file. Trailing line endings are discarded. |
| LAKEWATCH_BASIC_PASSWORD | Same | Password from an environment secret instead of a file |
| LAKEWATCH_BASE_PATH | Server | HTTP mount point when a proxy preserves the prefix. Defaults to / |
| LAKEWATCH_MAX_REPORT_BYTES | Server, optionally Java readers | Maximum bytes per gRPC message or HTTP report body, server default 1048576. Set the same value on readers to skip oversized uploads. |
| LAKEWATCH_REPORT_ENDPOINT | Compose smoke jobs | Reader endpoint, defaults to `lakewatch:50051` on the internal network |
| LAKEWATCH_URL | Compose smoke jobs | Full HTTP(S) base URL of Lakewatch, including any public prefix |
| LAKEWATCH_PROXY_URL | Java reporters | Optional HTTP forward proxy URL with explicit port |

Unset all three credential variables for an open local deployment. Incomplete credentials, empty values, control characters, unreadable files or both password sources prevent server startup. Configure the same variables on Flink JobManagers and Spark drivers. Invalid client settings can drop observations. Restart the server and reporting processes after rotating credentials. Never embed secrets in endpoint URLs, checkpoint configuration or source control.

Use HTTPS and TLS gRPC outside trusted local networks. [RFC 7617](https://www.rfc-editor.org/rfc/rfc7617) defines Basic authentication. Base64 credentials are reversible. Lakewatch listens on plaintext HTTP and gRPC behind your TLS terminator. The Compose ports bind to host loopback. Keep the upstream network private, avoid logging Authorization and disable shared response caching.

## Compose example using a secret

Create the password file outside the checkout. Save this as a Compose override alongside compose.yaml. Mount secrets into every service you run. The example enables the main service and mixed smoke jobs.

```yaml
services:
  lakewatch:
    environment: &auth
      LAKEWATCH_BASIC_USER: lakewatch
      LAKEWATCH_BASIC_PASSWORD_FILE: /run/secrets/lakewatch_password
    secrets: [lakewatch_password]
  mixed-smoke:
    environment: *auth
    secrets: [lakewatch_password]
secrets:
  lakewatch_password:
    file: ${LAKEWATCH_SECRET_PATH:?Set the host path to a readable password file}
```

Supply the host path to Compose. The service UID 10001 must be able to read the mounted file. For environment-only deployments, omit this override and inject the username and password through your deployment environment. Compose forwards those variables to the server, demo and smoke profiles.

Run `docker compose up -d --build lakewatch` then open the dashboard. A browser prompts once for the credential. Probe with `curl --user lakewatch https://metrics.example.org/lakewatch/healthz` to enter the password interactively. Missing credentials return 401 with a Basic challenge. With gRPC, send lowercase `authorization` metadata on each request. Invalid credentials return UNAUTHENTICATED.

## Reverse proxy

The dashboard uses relative links and API paths. The Connect panel calculates the HTTP endpoint from the browser URL. No forwarded identity or host headers are required. Keep the trailing slash on the public dashboard URL.

- **Strip the prefix** using [lakewatch.conf](lakewatch.conf) inside the TLS virtual host. Leave LAKEWATCH_BASE_PATH unset. The [Nginx proxy_pass URI](https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_pass) ends with a slash so the upstream receives /api/v1/events.
- **Preserve the prefix** by setting LAKEWATCH_BASE_PATH=/lakewatch and forwarding the unchanged URI with `proxy_pass http://lakewatch:7878;`. Send both /lakewatch and /lakewatch/ to that upstream. The server redirects the first URL to the second and preserves query parameters. Root HTTP routes are unavailable in this mode.
- **gRPC** uses a separate HTTP/2 TLS listener or service location. Keep the fully qualified method path unchanged. For Nginx use `location /lakewatch.v1.Ingestion/ { grpc_set_header Authorization $http_authorization; grpc_pass grpc://lakewatch:50051; }`. The HTTP base path has no effect on gRPC.

## Forward proxy

Pass a host such as `lakewatch` to use Protobuf over gRPC on port 50051. Use `grpc://host:port` for a custom port or `grpcs://metrics.example.org` for TLS on port 443. An explicit HTTP(S) URL such as `https://metrics.example.org/lakewatch/` selects JSON and preserves the gateway path.

Compose smoke jobs read the dashboard through `LAKEWATCH_URL`. Override `LAKEWATCH_REPORT_ENDPOINT` to send reports to a separate listener. When only `LAKEWATCH_URL` is supplied, reports use that HTTP(S) address for compatibility.

To route Lakewatch requests through a network proxy, set `LAKEWATCH_PROXY_URL=http://proxy.example.org:3128` on the coordinator or driver. This does not change Iceberg catalog or data connections. The proxy must allow CONNECT to the destination port for gRPC and HTTPS. Authenticated forward proxies are outside this version. With no explicit proxy, the JVM uses its networking defaults.

## Packaging

Run `docker compose run --rm sdk` from the checkout to test and build both Java 17 clients. Extract `dist/lakewatch-sdk-v1.tar.gz` into an empty directory and run `sha256sum -c SHA256SUMS`. Include the JAR for your engine. The archive includes the schema, test vectors and setup guides. Spark, Flink and Iceberg runtimes are supplied by the application.

Build the server with `docker compose build lakewatch`. Run the Rust linter and tests in Linux with `docker build --target test .`. Persistent PostgreSQL tests require disposable databases as described in the root README.
