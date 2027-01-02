import test from "node:test";
import assert from "node:assert/strict";
import { GraphPoller } from "../lineage-poller.mjs";
import {
  initialSelection,
  transition,
  projectGraph,
} from "../lineage-state.mjs";
import { clientKey } from "../lineage-view.mjs";
import { inspectorDetails, inspectorLinks } from "../lineage-details.mjs";
import { fitBounds, zoomAt } from "../lineage-camera.mjs";
import { consumerOption } from "../lineage-picker.mjs";
import { topicGraph } from "../lineage-source.mjs";

function sample(processed = "1", topic_id = "id") {
  const data = topicGraph({
    dataset: "kafka:orders",
    cluster: "east",
    topic: "orders",
    topic_id,
    format: "Kafka",
    consumers: [
      {
        consumer: "audit",
        reference: "east",
        engine: "Kafka",
        processed,
        offset_lag: processed ? "1" : null,
        position: processed ? "covered" : "before_window",
        last_seen_ms: 100,
        partitions: [
          {
            partition: 0,
            committed: "9223372036854775806",
            end: "9223372036854775807",
            lag: "1",
            gap: "0",
          },
        ],
      },
    ],
    revisions: ["2", "1"].map((id) => ({
      id,
      timestamp_ms: Number(id),
      partitions: [],
    })),
    window: ["2", "1"],
    total: 2,
  });
  return projectGraph(data, new Map(), new Map());
}

test("a followed group can leave and reenter the window without jumping to head", () => {
  const graph = sample();
  const key = clientKey(graph.graphClients[0]);
  const state = transition(initialSelection(), { type: "client", key }, graph);
  assert.equal(state.id, "1");
  const outside = transition(state, { type: "refresh" }, sample(null));
  assert.deepEqual(outside, { ...state, id: "" });
  const back = transition(outside, { type: "refresh" }, sample("2"));
  assert.deepEqual(back, { ...state, id: "2" });
  const changed = transition(back, { type: "refresh" }, sample("1", "new"));
  assert.deepEqual(changed, { ...initialSelection(), id: "2" });
});

test("an explicit anchor lasts only while the selected group covers it", () => {
  const graph = sample();
  const c = graph.graphClients[0];
  c.kafka.anchors.push({ id: "2" });
  const state = transition(
    initialSelection(),
    { type: "client", key: clientKey(c), anchor: "2" },
    graph,
  );
  assert.equal(state.id, "2");
  const moved = transition(state, { type: "refresh" }, sample());
  assert.equal(moved.id, "1");
  assert.equal(moved.anchor, "");
});

test("manual selection survives refresh and fit releases a tracked consumer", () => {
  const graph = sample();
  const client = clientKey(graph.graphClients[0]);
  const fit = transition(initialSelection(client), { type: "fit" }, graph);
  assert.equal(fit.client, "");
  assert.equal(fit.follow, false);
  const revision = transition(fit, { type: "revision", id: "1" }, graph);
  assert.deepEqual(transition(revision, { type: "refresh" }, graph), revision);
  assert.equal(transition(revision, { type: "resume" }, graph).follow, false);
  assert.equal(transition(revision, { type: "latest" }, graph).follow, true);
});

test("the inspector projects exact offset text and leaves out optional gaps", () => {
  const graph = sample();
  const c = graph.graphClients[0],
    state = initialSelection(clientKey(c));
  const [, parts] = inspectorDetails(graph, state);
  assert.deepEqual(parts.rows[0], [
    ["Partition 0", "9223372036854775806 / 9223372036854775807"],
    ["Lag", "1"],
  ]);
  assert.equal(inspectorLinks(graph, state)[1].rows[0].selected, true);
  assert.equal(consumerOption(c, graph.positions, true).lag, "1 behind");
  assert.equal(inspectorDetails(graph, { id: "1" })[0].title, "Log end sample");
});

test("Spark and Flink facts only appear when supplied by a reader", () => {
  const c = {
    consumer: "sales",
    reference: "main",
    engine: "Spark",
    processed: "2",
    spark_batch: { batch_id: 0, revision: "2", input_rows: 0 },
  };
  const graph = {
    data: { format: "Delta Lake" },
    graphClients: [c],
    positions: new Map([["2", {}]]),
    byId: new Map(),
  };
  const state = initialSelection(clientKey(c));
  const spark = inspectorDetails(graph, state);
  assert.deepEqual(
    spark.map((s) => s.title),
    ["Consumer pointer", "Spark micro-batch"],
  );
  assert.equal(spark[1].items[0].entries[0][0], "Through _commit_version");
  assert.ok(
    !spark[0].items[0].entries.some(([label]) =>
      label.startsWith("Checkpoint"),
    ),
  );
  delete c.spark_batch;
  c.engine = "Flink";
  c.split_progress = { total: 3, finished: 1, workers: [], revision: "2" };
  assert.deepEqual(
    inspectorDetails(graph, state).map((s) => s.title),
    ["Consumer pointer", "Source workers"],
  );
});

test("zoom keeps the cursor fixed and fit centers the full graph", () => {
  const view = { x: 10, y: 20, scale: 0.5 };
  const result = zoomAt(view, 2, 145, 200);
  assert.deepEqual(result, { x: -125, y: -160, scale: 1 });
  assert.equal(zoomAt(view, 0, 0, 0).scale, 0.001);
  const fitted = fitBounds(
    { left: -100, top: 20, right: 500, bottom: 260 },
    900,
    600,
  );
  assert.equal(200 * fitted.scale + fitted.x, 450);
  assert.equal(140 * fitted.scale + fitted.y, 300);
});

test("polling deduplicates ticks and ignores stale responses even if the transport ignores abort", async () => {
  const pending = [],
    applied = [],
    errors = [];
  const poller = new GraphPoller({
    fetch: (signal) =>
      new Promise((resolve, reject) =>
        pending.push({ resolve, reject, signal }),
      ),
    apply: (s) => applied.push(s),
    fail: (e) => errors.push(e),
  });
  const old = poller.load();
  await poller.load();
  assert.equal(pending.length, 1);
  const newest = poller.load(true);
  assert.equal(pending[0].signal.aborted, true);
  pending[0].resolve("old");
  await old;
  await poller.load();
  assert.equal(pending.length, 2);
  pending[1].resolve("new");
  await newest;
  const cancelled = poller.load();
  poller.setLive(false);
  pending[2].reject(new Error("late"));
  await cancelled;
  assert.deepEqual(applied, ["new"]);
  assert.deepEqual(errors, []);
});
