import test from "node:test";
import assert from "node:assert/strict";
import {
  layoutGraph,
  readerPosition,
  kafkaGraphContent,
  kafkaBatchId,
  kafkaTailId,
  placeKafkaBatches,
  offsetBracket,
  topicSummary,
  retentionState,
} from "../lineage-layout.mjs";

function graph(revisions, consumers = []) {
  return {
    revisions,
    references: [
      { kind: "branch", name: "main", head: "c" },
      { kind: "branch", name: "audit", head: "d" },
      { kind: "tag", name: "release", head: "b" },
    ],
    consumers,
  };
}

test("branches share ancestry and diverge into separate lanes", () => {
  const data = graph(
    [
      { id: "a", parent: "" },
      { id: "b", parent: "a" },
      { id: "c", parent: "b" },
      { id: "d", parent: "b" },
    ],
    [{ processed: "b" }, { current: "b", checkpoint: "a" }],
  );
  const { positions, latest } = layoutGraph(
    data,
    new Map(),
    new Map(),
    200,
    190,
  );
  assert.equal(latest, "c");
  assert.equal(positions.get("a").lane, positions.get("b").lane);
  assert.equal(positions.get("b").lane, positions.get("c").lane);
  assert.notEqual(positions.get("c").lane, positions.get("d").lane);
  assert.equal(positions.get("b").badges, 2);
  assert.equal(
    readerPosition({ current: "", processed: "", checkpoint: "a" }),
    "a",
  );
});

test("pending offsets receive the actual Kafka group pointer without duplicating it on older batches", () => {
  const data = graph([{ id: "c", parent: "" }]);
  const topic = {
    cluster: "broker",
    topic_id: "uuid",
    topic: "orders",
    boundaries: [],
    batches: [
      {
        snapshot: "c",
        on_main: true,
        groups: ["audit"],
        partial_groups: [],
        partitions: [],
      },
    ],
    pending: {
      partitions: [{ partition: 0, start: "10", end: "20" }],
      groups: [],
      partial_groups: ["audit"],
    },
    groups: [
      {
        name: "audit",
        preferred_snapshot: "c",
        partitions: [{ partition: 0, committed: "15", end: "20" }],
        lag: "5 offsets behind",
      },
    ],
  };
  data.table_topics = [topic];
  const content = kafkaGraphContent(data);
  const { positions, latest } = layoutGraph(
    data,
    new Map(),
    new Map(),
    200,
    190,
    content,
  );
  placeKafkaBatches(positions, content, new Map(), 76, latest);
  const tail = kafkaTailId(topic);
  assert.ok(positions.get(tail).y > positions.get("c").y + 76);
  assert.equal(readerPosition(content.clients[0]), tail);
  assert.equal(content.clients[0].kafka.anchors.length, 1);
  assert.equal(content.clients[0].kafka.anchors[0].pending, true);
  assert.equal(
    content.batches.find((b) => b.id === tail).materialization.snapshot,
    undefined,
  );
});

test("materialization status distinguishes caught up and unknown", () => {
  assert.equal(topicSummary({ lag: "0" }), "0 offsets pending");
  assert.equal(topicSummary({ lag: null }), "Materialization unknown");
  assert.equal(
    topicSummary({ lag: "1,000" }),
    "1,000 offsets awaiting Iceberg",
  );
});

test("rolling window preserves coordinates and keeps drag offsets independent", () => {
  const first = graph([
    { id: "a", parent: "" },
    { id: "b", parent: "a" },
    { id: "c", parent: "b" },
  ]);
  const old = layoutGraph(first, new Map(), new Map(), 200, 190).positions;
  const offsets = new Map([["b", { x: 12, y: -4 }]]);
  const next = layoutGraph(
    graph([
      { id: "b", parent: "a" },
      { id: "c", parent: "b" },
    ]),
    old,
    offsets,
    200,
    190,
  ).positions;
  assert.equal(next.get("b").homeX, old.get("b").homeX);
  assert.equal(next.get("b").x, old.get("b").homeX + 12);
  assert.equal(next.get("b").y, next.get("b").homeY - 4);
  assert.equal(offsets.size, 1);
});

test("Kafka batches align beside vertical snapshots, retain independent drag offsets, and carry explicit coverage", () => {
  const data = graph([
    { id: "a", parent: "" },
    { id: "b", parent: "a" },
    { id: "c", parent: "b" },
  ]);
  const topic = {
    cluster: "broker",
    topic: "orders",
    topic_id: "uuid",
    boundaries: [],
    batches: [
      {
        snapshot: "b",
        on_main: true,
        commit: "commit-b",
        partitions: [{ partition: 0, start: "0", end: "10" }],
        groups: ["audit"],
        partial_groups: [],
      },
      {
        snapshot: "c",
        on_main: true,
        commit: "commit-c",
        partitions: [{ partition: 0, start: "10", end: "20" }],
        groups: [],
        partial_groups: ["audit"],
      },
    ],
    groups: [
      {
        name: "audit",
        preferred_snapshot: "c",
        partitions: [{ partition: 0, committed: "15", end: "20" }],
        lag: "5 offsets behind",
      },
      {
        name: "unknown",
        partitions: [],
        preferred_snapshot: null,
        lag: "Unknown",
      },
    ],
  };
  data.table_topics = [topic];
  const content = kafkaGraphContent(data);
  const b = kafkaBatchId(topic, "b"),
    c = kafkaBatchId(topic, "c");
  const positions = layoutGraph(
    data,
    new Map(),
    new Map(),
    200,
    190,
    content,
  ).positions;
  placeKafkaBatches(
    positions,
    content,
    new Map([[b, { x: 40, y: -20 }]]),
    76,
    "c",
  );
  assert.equal(positions.get(b).homeY, positions.get("b").homeY);
  assert.equal(positions.get(b).x, positions.get(b).homeX + 40);
  assert.ok(positions.get(c).x < positions.get("c").x);
  assert.ok(positions.get("b").y < positions.get("c").y);
  assert.equal(positions.get(c).kafka, true);
  assert.equal(positions.get(c).badges, 1);
  assert.equal(readerPosition(content.clients[0]), c);
  assert.deepEqual(
    content.clients[0].kafka.anchors.map((a) => a.id),
    [c],
  );
  assert.equal(readerPosition(content.clients[1]), "");
  assert.equal(content.clients[1].kafka.anchors.length, 0);
});

test("offset bracket stays on the mapped snapshot when its label moves", () => {
  const label = { x: 0, y: 0 };
  const snapshot = { x: 250, y: 0 };
  const first = offsetBracket(label, snapshot, 156, 76);
  const draggedLabel = offsetBracket({ x: -60, y: 42 }, snapshot, 156, 76);
  assert.equal(first.bracket, draggedLabel.bracket);
  assert.ok(first.caption);
  assert.equal(draggedLabel.caption, null);
  assert.notEqual(first.leader, draggedLabel.leader);
  const draggedSnapshot = offsetBracket(label, { x: 270, y: 170 }, 156, 76);
  assert.notEqual(first.bracket, draggedSnapshot.bracket);
  assert.notEqual(first.leader, draggedSnapshot.leader);
  assert.equal(first.bracket, "M242 26 H235 V50 H242");
});

test("retention classification uses the entire partition vector with exact i64 offsets", () => {
  const bounds = new Map([
    [0, { earliest: "9007199254740993", head: "9007199254740995" }],
    [1, { earliest: "5", head: "10" }],
  ]);
  const old = {
    partition: 0,
    start: "9007199254740992",
    end: "9007199254740993",
  };
  const live = { partition: 1, start: "5", end: "7" };
  assert.equal(retentionState([old], bounds), "Before log start");
  assert.equal(retentionState([old, live], bounds), "Partly retained");
  assert.equal(
    retentionState([{ ...old, end: "9007199254740994" }], bounds),
    "Partly retained",
  );
  assert.equal(retentionState([live], bounds), "In log window");
  assert.equal(retentionState([live], new Map()), "Retention unknown");
  assert.equal(
    retentionState([{ ...old, start: old.end }, live], bounds),
    "In log window",
  );
});

test("partition cursors follow the next offset across rewrites, expiry, lag and missing evidence", () => {
  const data = graph([
    { id: "a", parent: "", expired: true },
    { id: "b", parent: "a" },
    { id: "c", parent: "b", operation: "replace" },
  ]);
  const range = (start, end) =>
    [0, 1].map((partition) => ({
      partition,
      start: String(start),
      end: String(end),
    }));
  const cursor = (partition, committed) => ({
    partition,
    committed,
    end: "30",
  });
  const topic = {
    cluster: "broker",
    topic: "orders",
    topic_id: "id",
    boundaries: [],
    batches: [
      { snapshot: "b", on_main: true, partitions: range(10, 20) },
      { snapshot: "a", on_main: true, partitions: range(0, 10) },
    ],
    pending: { partitions: range(20, 30) },
    groups: [
      { name: "read", partitions: [cursor(0, "10"), cursor(1, "30")] },
      { name: "missing", partitions: [cursor(0, null)] },
      { name: "old", partitions: [cursor(1, "5")], stale: true },
      { name: "past", partitions: [cursor(0, "0")] },
    ],
  };
  data.table_topics = [topic];
  const content = kafkaGraphContent(data);
  const { positions, latest } = layoutGraph(
    data,
    new Map(),
    new Map(),
    200,
    190,
    content,
  );
  placeKafkaBatches(positions, content, new Map(), 76, latest);
  const a = kafkaBatchId(topic, "a"),
    b = kafkaBatchId(topic, "b"),
    tail = kafkaTailId(topic);
  assert.equal(positions.get(tail).prior, b);
  assert.equal(positions.get(tail).homeY, positions.get("c").homeY);
  assert.ok(!positions.has(kafkaBatchId(topic, "c")));
  assert.equal(
    content.batches.find((n) => n.id === a).materialization.historical,
    true,
  );
  assert.deepEqual(
    content.clients.map((c) => c.kafka.anchors.map((a) => a.id)),
    [[b, tail], [], [], [a]],
  );
  topic.batches[0].on_main = false;
  assert.deepEqual(
    kafkaGraphContent(data).clients[0].kafka.anchors.map((a) => a.id),
    [tail],
  );
});
