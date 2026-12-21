#!/bin/sh
# Linux CI entry point. Keep credentials and test data scoped to this process.
set -eu
case "${LAKEWATCH_SMOKE_ENGINE:-}" in
  flink|spark|mixed|hudi-flink|hudi-spark) engine="$LAKEWATCH_SMOKE_ENGINE" ;;
  *) echo "Set LAKEWATCH_SMOKE_ENGINE to a supported reader or mixed" >&2; exit 2 ;;
esac
dir=$(mktemp -d)
export LAKEWATCH_BASIC_USER=ci LAKEWATCH_BASIC_PASSWORD_FILE="$dir/reader-secret"
export LAKEWATCH_BASE_PATH=/lakewatch LAKEWATCH_URL=http://127.0.0.1:7878/lakewatch/
export LAKEWATCH_DATABASE_URL=memory SPARK_LOCAL_IP=127.0.0.1
unset LAKEWATCH_BASIC_PASSWORD LAKEWATCH_REPORT_ENDPOINT LAKEWATCH_GRPC_JAR
umask 077
openssl rand -hex 24 > "$LAKEWATCH_BASIC_PASSWORD_FILE"
binary=${LAKEWATCH_TEST_SERVER:-bin/lakewatch}
chmod +x "$binary"
"$binary" &
server=$!
trap 'kill "$server" 2>/dev/null || true; rm -f "$LAKEWATCH_BASIC_PASSWORD_FILE"; rmdir "$dir"' EXIT
curl -fsS --retry 10 --retry-connrefused --retry-delay 1 -u "ci:$(cat "$LAKEWATCH_BASIC_PASSWORD_FILE")" "${LAKEWATCH_URL}healthz"
if [ "$engine" = mixed ]; then
    mvn -B -ntp -f java-grpc/pom.xml package
    export LAKEWATCH_GRPC_JAR="$(realpath java-grpc/target/lakewatch-grpc-*.jar)"
    export LAKEWATCH_REPORT_ENDPOINT=grpc://127.0.0.1:50051
    export LAKEWATCH_MIXED_SNAPSHOTS=${LAKEWATCH_MIXED_SNAPSHOTS:-8}
    LAKEWATCH_MAVEN_CACHE="${RUNNER_TEMP:-/tmp}/mixed" sh tools/mixed.sh
else
    mvn -B -ntp -f "$engine/pom.xml" -Psmoke verify
fi
