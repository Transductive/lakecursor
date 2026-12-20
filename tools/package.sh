#!/bin/sh
set -eu
out=$(mktemp -d)
for engine in flink spark hudi-spark hudi-flink; do
    mvn -B -ntp -f "$engine/pom.xml" "-Dmaven.repo.local=/cache/$engine/repository" package
    runtime=$(find "$engine/target" -maxdepth 1 -name "lakewatch-$engine-*.jar" ! -name '*-javadoc.jar')
    jar tf "$runtime" > "$out/entries"
    if grep -Eq '(^|/)(io/grpc|com/google/protobuf|lakewatch/v1)/' "$out/entries"; then
        echo "Unexpected binary transport dependency in $engine" >&2
        exit 1
    fi
    cp "$engine"/target/lakewatch-"$engine"-*.jar "$out/"
    cp "$engine/README.md" "$out/$engine.md"
done
mvn -B -ntp -f java-grpc/pom.xml -Dmaven.repo.local=/cache/flink/repository package
cp java-grpc/target/lakewatch-grpc-*.jar "$out/"
# Exercise the real service descriptor and optional HTTP negotiation in a clean JVM.
javac -cp "$runtime" -d "$out" tools/TransportCheck.java
java -cp "$out:$runtime" io.transductive.lakewatch.TransportCheck false
java -cp "$out:$runtime:$(echo "$out"/lakewatch-grpc-*.jar)" io.transductive.lakewatch.TransportCheck true
cp proto/lakewatch.proto proto/SDK-v1.md proto/reader-v1.jsonl "$out/"
cd "$out"
sha256sum lakewatch-*.jar *.md lakewatch.proto reader-v1.jsonl > SHA256SUMS
tar czf /dist/lakewatch-sdk-v1.tar.gz SHA256SUMS lakewatch-*.jar *.md lakewatch.proto reader-v1.jsonl
