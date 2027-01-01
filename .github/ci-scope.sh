#!/usr/bin/env bash
# Compare the checked-out merge result to its base, or the entire push to its previous tip.
# Disabling rename detection keeps the deleted source visible for code renamed into docs.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
# The Zola project owns its renderer, manifest, templates and assets. The
# server's static/ and templates/ are separate inputs outside site/.
non_code=(
  ':(exclude).github/CODEOWNERS'
  ':(exclude).github/dependabot.yml'
  ':(exclude)site'
  ':(exclude,glob)**/*.md'
  ':(exclude,glob)docs/**/*.'{png,svg}
)

# The consumer-group smoke checks rendered pages too. Keep server code,
# shared templates, build inputs and unrecognized paths in both suites.
unrelated=(
  static deploy java/grpc java/hudi apache-{flink,spark}/apache-hudi apache-spark/delta-lake
  apache-flink/apache-iceberg/v2.{1,2,3}.x apache-spark/apache-iceberg/v4.1.x
  tools/TransportCheck.java tools/smoke/upsert xtask/src/{java,site,smoke}.rs
)
# Keep these reader inputs aligned with Dockerfile.pipeline and compose.build.yaml.
table_topic=(
  compose.table-topic.yaml Dockerfile.pipeline{,.dockerignore}
  src/kafka/automq.rs src/web/materialization.rs xtask/src/kafka/table_topic.rs
  templates/table_topic{,_link}.html
  tools/smoke/{Pipeline,TableTopicScenario}.java tools/smoke/{flink,spark}/TableTopicReader.java
  java/pom.xml java/core/src apache-{flink,spark}/common/src
  apache-{flink,spark}/apache-iceberg/common/src
  apache-flink/apache-iceberg/v2.0.x apache-spark/apache-iceberg/v3.5.x
)

mode=full
kafka=both
guide=package
if [[ "$GITHUB_EVENT_NAME" == pull_request ||
      ("$GITHUB_EVENT_NAME" == push && "$GITHUB_REF" == refs/heads/main) ]] &&
   [[ "$BASE_SHA" =~ ^[0-9a-f]{40}$ ]] && git cat-file -e "$BASE_SHA^{commit}" 2>/dev/null; then
  diff=(git diff --quiet --no-renames --ignore-submodules=none "$BASE_SHA" HEAD --)
  if "${diff[@]}" .; then
    echo "Empty change set, running all checks"
  elif [[ $? == 1 ]] && "${diff[@]}" proto; then
    code=(. "${non_code[@]}")
    if "${diff[@]}" "${code[@]}"; then
      if "${diff[@]}" site; then
        mode=docs
        kafka=none
      elif [[ $? == 1 ]]; then
        mode=site
        kafka=none
      fi
    elif [[ $? == 1 ]]; then
      # Only server implementation changes can omit the SDK and guide.
      # Mixed changes, build inputs, release tags and unknown paths still package both.
      if "${diff[@]}" . ':(exclude)src' ':(exclude)static' ':(exclude)templates'; then
        guide=skip
      fi
      code+=("${unrelated[@]/#/:(exclude)}")
      if "${diff[@]}" "${code[@]}"; then
        kafka=none
      elif [[ $? == 1 ]] && "${diff[@]}" "${code[@]}" "${table_topic[@]/#/:(exclude)}"; then
        kafka=table-topic
      fi
    fi
  fi
fi

if [[ "$mode" == docs || "$mode" == site ]]; then
  guide=preview
fi
echo "Validation scope: $mode, streaming: $kafka, guide: $guide"
{
  echo "mode=$mode"
  echo "kafka=$kafka"
  echo "guide=$guide"
} >> "$GITHUB_OUTPUT"
