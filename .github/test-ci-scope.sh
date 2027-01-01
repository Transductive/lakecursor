#!/usr/bin/env bash
# Exercise real git diffs without touching the checkout.
set -euo pipefail
script="$(git rev-parse --show-toplevel)/.github/ci-scope.sh"
repo=$(mktemp -d)
trap 'rm -rf -- "$repo"' EXIT
cd "$repo"
git init -q
git config core.autocrlf false
git config user.name CI
git config user.email ci@example.invalid
git commit -qm base --allow-empty

check() {
  local expected=$1 path base actual
  shift
  base=$(git rev-parse HEAD)
  for path in "$@"; do
    mkdir -p "$(dirname "$path")"
    echo change >> "$path"
  done
  git add .
  git commit -qm change --allow-empty
  : > .git/scope
  GITHUB_EVENT_NAME="${event:-pull_request}" GITHUB_REF="${ref:-refs/heads/main}" \
    BASE_SHA="${before-$base}" GITHUB_OUTPUT="$repo/.git/scope" bash "$script"
  actual=$(paste -sd, .git/scope)
  if [[ "$actual" != "$expected" ]]; then
    echo "Expected $expected for $*, got $actual" >&2
    exit 1
  fi
}

both=mode=full,kafka=both
table=mode=full,kafka=table-topic
none=mode=full,kafka=none
check mode=docs,kafka=none .github/CODEOWNERS .github/dependabot.yml
check mode=site,kafka=none site/static/grafana/lakecursor-lag.json
check mode=docs,kafka=none README.md
check mode=site,kafka=none site/index.html
check "$none" apache-spark/delta-lake/common/Reader.java README.md
event=push check "$none" apache-flink/apache-hudi/common/Reader.java
check "$none" apache-spark/apache-iceberg/v4.1.x/pom.xml
check "$table" apache-spark/apache-iceberg/v3.5.x/pom.xml static/style.css
check "$table" apache-flink/apache-iceberg/v2.0.x/src/Reader.java java/core/src/Client.java
check "$table" src/kafka/automq.rs compose.table-topic.yaml
check "$both" src/kafka.rs
check "$both" templates/dashboard.html
check "$both" proto/SDK-v1.md
check "$both" src/store.rs compose.table-topic.yaml
check "$both" Cargo.lock static/style.css
check "$both" .github/workflows/server.yml
check "$both"
before=missing check "$both" static/style.css
event=workflow_dispatch check "$both" README.md
event=push ref=refs/tags/v1 check "$both" README.md
git mv src/kafka.rs retired.md
check "$both" README.md
