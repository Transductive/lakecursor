import test from "node:test";
import assert from "node:assert/strict";
import { lagPosition, lagScale, queueLayout } from "../queue-layout.mjs";

function topic(values, cluster = "east", id = "abc") {
  return {
    cluster,
    topic: "orders",
    topic_id: id,
    consumers: values.map((lag, i) => ({
      consumer: "group-" + i,
      reference: cluster,
      offset_lag: lag?.toString() ?? null,
      kafka: { topic_id: id, stale: false },
    })),
  };
}

test("topic uses total lag and draws one card per group at any partition count", () => {
  const data = topic([0, 100, 2000]);
  const graph = queueLayout(data, new Map());
  const { groups, top, largest } = graph.queue;
  assert.equal(groups[0].target, top);
  assert.equal(groups[0].label, "At head");
  assert.equal(largest, groups[2]);
  assert.equal(largest.label, "2,000 behind");
  assert.ok(groups[1].target < groups[2].target);
  data.partition_ids = Array.from({ length: 500 }, (_, i) => i);
  data.consumers[0].kafka.partitions = data.partition_ids.map((partition) => ({
    partition,
    committed: "333",
  }));
  const full = queueLayout(data, new Map());
  assert.equal(full.positions.size, 4);
  assert.deepEqual(full.positions, graph.positions);
});

test("fixed scales clip only lag beyond the visible range", () => {
  const scale = lagScale([4000n], 1000);
  assert.deepEqual(scale, { start: 0n, end: 1000n });
  assert.deepEqual(lagPosition(1000n, scale), { ratio: 1, clipped: false });
  assert.deepEqual(lagPosition(1001n, scale), { ratio: 1, clipped: true });
  assert.equal(lagPosition(null, scale), null);
});

test("auto scale distinguishes nearby 64-bit lags and handles empty and zero totals", () => {
  const a = 9223372036854775801n,
    b = a + 6n;
  const scale = lagScale([a, b]);
  assert.ok(scale.start <= a && scale.end >= b);
  assert.ok(lagPosition(a, scale).ratio < lagPosition(b, scale).ratio);
  for (const values of [[], [0n], [50n, 50n]]) {
    const { start, end } = lagScale(values);
    assert.equal(start, 0n);
    assert.ok(end > start);
  }
});

test("unknown or stale groups cannot establish the scale or largest lag", () => {
  const data = topic([null, 500, 10]);
  data.consumers[1].kafka.stale = true;
  const { groups, largest, scale } = queueLayout(data, new Map()).queue;
  assert.equal(groups[0].label, "Lag unknown");
  assert.equal(groups[1].label, "Stale");
  assert.equal(groups[1].lag, null);
  assert.equal(largest, groups[2]);
  assert.deepEqual(scale, lagScale([10n]));
  data.stale = true;
  assert.equal(queueLayout(data, new Map()).queue.largest, null);
});

test("coincident groups retain equal heights and get separate cards", () => {
  const { queue, positions } = queueLayout(
    topic(Array(20).fill(100)),
    new Map(),
  );
  assert.equal(new Set(queue.groups.map((g) => g.target)).size, 1);
  for (const side of [true, false]) {
    const cards = queue.groups
      .filter((g) => g.left === side)
      .map((g) => positions.get(g.key))
      .sort((a, b) => a.y - b.y);
    assert.ok(cards[0].y >= 0);
    for (let i = 1; i < cards.length; i++)
      assert.ok(cards[i].y >= cards[i - 1].y + cards[i - 1].h);
  }
});

test("card drag offsets follow group identity across polls, isolated by cluster and topic ID", () => {
  const graph = queueLayout(topic([40]), new Map());
  const { key } = graph.queue.groups[0];
  const offsets = new Map([[key, { x: 90, y: 20 }]]);
  const moved = queueLayout(topic([50]), offsets);
  assert.equal(moved.positions.get(key).x, graph.positions.get(key).x + 90);
  assert.equal(
    moved.queue.groups[0].target,
    queueLayout(topic([50]), new Map()).queue.groups[0].target,
  );
  for (const data of [
    topic([40], "west"),
    topic([40], "east", "replacement"),
  ]) {
    const other = queueLayout(data, offsets);
    assert.notEqual(other.latest, graph.latest);
    assert.equal(other.positions.has(key), false);
  }
});
