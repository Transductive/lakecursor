import test from "node:test";
import assert from "node:assert/strict";
import { layoutGraph } from "../lineage-layout.mjs";
import { datasetIndex, topicGraph, graphKey } from "../lineage-source.mjs";
import { clientKey } from "../lineage-view.mjs";

const poll = (id) => ({
  id,
  timestamp_ms: Number(id),
  partitions: [{ partition: 0, earliest: "0", end: "9007199254740993" }],
});
const snapshot = () => ({
  format: "Kafka",
  dataset: "kafka:orders",
  cluster: "east",
  topic: "orders",
  topic_id: "abc",
  partition: null,
  window: ["30", "20", "10"],
  revisions: ["30", "20", "10"].map(poll),
  consumers: [
    {
      consumer: "east-audit",
      reference: "east",
      engine: "Kafka",
      processed: "20",
      position: "covered",
      offset_lag: "1",
      partitions: [{ partition: 0, committed: "9007199254740992" }],
    },
  ],
});

test("render the server's exact position and preserve group identity", () => {
  const graph = topicGraph(snapshot());
  const c = graph.consumers[0];
  assert.equal(c.consumer, "east-audit");
  assert.notEqual(clientKey(c), clientKey({ ...c, consumer: "audit" }));
  assert.equal(c.kafka.anchors[0].cursors[0].committed, "9007199254740992");
  assert.equal(c.kafka.lag, "1 behind");
  const layout = layoutGraph(graph, new Map(), new Map(), 200, 190);
  assert.equal(layout.latest, "30");
  assert.equal(layout.positions.get("20").badges, 1);
  assert.equal(layout.positions.get("30").badges, 0);
});

test("unknown and stale groups are distinct from zero", () => {
  for (const [lag, stale, label] of [
    [null, false, "Unknown"],
    [null, true, "Stale"],
    ["0", false, "At head"],
  ]) {
    const s = snapshot();
    Object.assign(s.consumers[0], {
      processed: lag ? "30" : null,
      offset_lag: lag,
      stale,
    });
    const info = topicGraph(s).consumers[0].kafka;
    assert.equal(info.lag, label);
    assert.equal(info.anchors.length, lag ? 1 : 0);
  }
});

test("delta moves a group, reuses unchanged payloads and removes deleted evidence", () => {
  const s = snapshot(),
    prev = topicGraph(s);
  s.window = ["40", "30", "10"];
  s.revisions = [poll("40")];
  s.consumers[0].processed = "30";
  const graph = topicGraph(s, prev);
  assert.deepEqual(
    graph.revisions.map((n) => n.id),
    s.window,
  );
  assert.equal(graph.revisions[1].partitions, prev.revisions[0].partitions);
  assert.equal(graph.revisions[1].parent, "10");
  assert.equal(graph.consumers[0].kafka.anchors[0].id, "30");
  assert.notEqual(graphKey(graph), graphKey(prev));
  assert.equal(
    graphKey(graph),
    graphKey(topicGraph({ ...s, revisions: [] }, graph)),
  );
});

test("a delta cannot borrow polls from a different topic, cluster or filter", () => {
  const s = snapshot(),
    prev = topicGraph(s);
  for (const field of ["cluster", "dataset", "topic_id", "partition"])
    assert.equal(
      topicGraph({ ...s, [field]: "new", revisions: [] }, prev),
      null,
    );
  assert.equal(topicGraph({ ...s, window: ["missing"] }, prev), null);
});

test("unavailable and ambiguous links do not pick a different cluster", () => {
  const options = ["east", "west"].map((cluster) => ({
    value: "kafka:orders",
    dataset: { cluster },
  }));
  assert.equal(datasetIndex(options, "kafka:orders", "retired"), -1);
  assert.equal(datasetIndex(options, "kafka:orders", null), -1);
  assert.equal(datasetIndex(options, "kafka:orders", "west"), 1);
});
