#!/bin/sh
set -eu
run=$(mktemp -d /tmp/mixed_XXXXXXXX)
run_test() {
    mvn -B -ntp -f "$1/pom.xml" "-Dmaven.repo.local=${LAKEWATCH_MAVEN_CACHE:-/cache}/$1/repository" \
        -Psmoke -Dit.test=MixedReadersIT "-Dlakewatch.mixed=$run" \
        "-Dlakewatch.url=$LAKEWATCH_URL" "-Dlakewatch.snapshots=$LAKEWATCH_MIXED_SNAPSHOTS" verify
}
run_test spark &
spark=$!
status=0
run_test flink || status=1
if [ "$status" != 0 ]; then
    touch "$run/stop" "$run/ready"
fi
wait "$spark" || status=1
exit "$status"
