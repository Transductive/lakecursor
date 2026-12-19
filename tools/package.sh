#!/bin/sh
set -eu
out=$(mktemp -d)
for engine in flink spark hudi-spark hudi-flink; do
    mvn -B -ntp -f "$engine/pom.xml" "-Dmaven.repo.local=/cache/$engine/repository" package
    cp "$engine"/target/lakewatch-"$engine"-*.jar "$out/"
    cp "$engine/README.md" "$out/$engine.md"
done
cp proto/lakewatch.proto proto/SDK-v1.md proto/reader-v1.jsonl "$out/"
cd "$out"
sha256sum lakewatch-*.jar *.md lakewatch.proto reader-v1.jsonl > SHA256SUMS
tar czf /dist/lakewatch-sdk-v1.tar.gz SHA256SUMS lakewatch-*.jar *.md lakewatch.proto reader-v1.jsonl
