import test from "node:test";
import assert from "node:assert/strict";
import { datasetIndex, layoutGraph, topicGraph } from "../lineage-layout.mjs";

function sample(time, ...ends) {
  return {
    id: String(time),
    timestamp_ms: time,
    partitions: ends.map((end, partition) => ({
      partition,
      earliest: "0",
      end,
    })),
  };
}
function snapshot() {
  return {
    dataset: "kafka:orders",
    format: "Kafka",
    cluster: "east",
    topic: "orders",
    topic_id: "orders-1",
    total: 3,
    stale: false,
    revisions: [
      sample(30, "9007199254740993", "120"),
      sample(20, "9007199254740993", "100"),
      sample(10, "9007199254740992", "80"),
    ],
    consumers: [
      {
        consumer: "ingest",
        reference: "east",
        offset_lag: "1",
        stale: false,
        partitions: [
          { partition: 0, committed: "9007199254740992", lag: "1" },
          { partition: 1, committed: "120", lag: "0" },
        ],
      },
    ],
  };
}
const project = (s, partition = "", previous = null, limit = 10) =>
  topicGraph(s, previous, partition, limit);

test("coverage is a vector comparison with exact offsets on each partition", () => {
  const s = snapshot();
  const graph = project(s);
  assert.equal(graph.consumers[0].processed, "10");
  assert.equal(graph.consumers[0].kafka.lag, "1 behind");
  const layout = layoutGraph(graph, new Map(), new Map(), 200, 190);
  assert.equal(layout.latest, "30");
  assert.equal(layout.positions.get("10").badges, 1);
  assert.equal(layout.positions.get("30").badges, 0);
  const p = project(s, "1");
  assert.equal(p.consumers[0].processed, "30");
  assert.equal(p.consumers[0].kafka.lag, "At head");
  assert.equal(p.consumers[0].kafka.partitions.length, 1);
});

test("stale, incomplete, out-of-range or unknown commits never pin a marker", () => {
  for (const mutate of [
    (s) => {
      s.stale = true;
    },
    (s) => {
      s.consumers[0].stale = true;
    },
    (s) => {
      s.consumers[0].partitions.pop();
    },
    (s) => {
      s.consumers[0].offset_lag = null;
    },
    (s) => {
      s.consumers[0].partitions[0].committed = null;
    },
    (s) => {
      s.consumers[0].partitions[1].committed = "121";
    },
    (s) => {
      s.revisions[0].partitions[0].earliest = "9007199254740993";
    },
  ]) {
    const s = snapshot();
    mutate(s);
    const c = project(s).consumers[0];
    assert.equal(c.processed, "");
    assert.deepEqual(c.kafka.anchors, []);
    assert.equal(c.kafka.position, "Position unavailable");
  }
});

test("live polls move the marker, coalesce duplicates and respect the window", () => {
  const s = snapshot();
  const previous = project(s);
  s.revisions = [sample(40, "9007199254740995", "140"), s.revisions[0]];
  s.consumers[0].partitions[0].committed = "9007199254740993";
  s.consumers[0].offset_lag = "22";
  const next = project(s, "", previous, 3);
  assert.deepEqual(
    next.revisions.map((n) => n.id),
    ["40", "30", "20"],
  );
  assert.equal(next.consumers[0].processed, "30");
  assert.equal(
    project(s, "", previous, 1).consumers[0].kafka.position,
    "Before window",
  );
  for (const field of ["cluster", "topic_id", "dataset"]) {
    const changed = project({ ...s, [field]: "new" }, "", previous);
    assert.equal(changed.revisions.length, 2);
  }
});

test("end regressions, unknown ends and partition changes break the chain", () => {
  const s = snapshot();
  const previous = project(s);
  for (const latest of [
    sample(40, "5", "5"),
    sample(40, null, "125"),
    sample(40, "9007199254740993", "125", "1"),
  ]) {
    const next = project({ ...s, revisions: [latest] }, "", previous);
    assert.equal(next.revisions.length, 1);
    assert.equal(next.consumers[0].processed, "");
  }
});

test("unavailable and ambiguous links do not pick a different cluster", () => {
  const options = ["east", "west"].map(cluster => ({value:"kafka:orders",dataset:{cluster}}));
  assert.equal(datasetIndex(options,"kafka:orders","retired"),-1);
  assert.equal(datasetIndex(options,"kafka:orders",null),-1);
  assert.equal(datasetIndex(options,"kafka:orders","west"),1);
});
test("a missing partition breaks the selected chain",()=>{
  const s=snapshot();
  s.revisions[1].partitions.pop();
  assert.equal(project(s,"1").revisions.length,1);
});
test("delta windows discard evicted records",()=>{
  const s=snapshot(), prev=project(s);
  s.window=["40","30"];
  s.revisions=[sample(40,"9007199254740995","140")];
  assert.deepEqual(project(s,"",prev).revisions.map(n=>n.id),["40","30"]);
});
