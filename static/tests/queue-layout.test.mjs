import test from "node:test";
import assert from "node:assert/strict";
import {
  offsetProgress,
  queueWindow,
  queueLayout,
  rangeProgress,
} from "../queue-layout.mjs";
import { transition, initialSelection } from "../lineage-state.mjs";
import { clientKey } from "../lineage-view.mjs";

test("queue positions are relative to retained log bounds with exact 64-bit subtraction", () => {
  const part = { earliest: "9223372036854775801", end: "9223372036854775807" };
  assert.deepEqual(offsetProgress(part, { committed: "9223372036854775804" }), {
    fraction: 0.5,
    label: "3 behind",
  });
  assert.equal(offsetProgress(part, { committed: part.earliest }).fraction, 0);
  assert.equal(offsetProgress(part, { committed: part.end }).fraction, 1);
  assert.equal(
    offsetProgress({ earliest: "0", end: "0" }, { committed: "0" }).fraction,
    1,
  );
});
test("unavailable, stale, missing and out-of-range commits never appear on the rail", () => {
  const part = { earliest: "42", end: "100" };
  for (const item of [
    offsetProgress(part),
    offsetProgress(part, { committed: null }),
    offsetProgress(part, { committed: "0" }),
    offsetProgress(part, { committed: "101" }),
    offsetProgress(part, { committed: "99" }, true),
    offsetProgress({ ...part, earliest: null }, { committed: "50" }),
  ])
    assert.equal(item.fraction, undefined);
});
test("range navigation follows partition IDs and bounds the visible queues", () => {
  const rows = Array.from({ length: 203 }, (_, i) => ({ partition: i * 2 }));
  const first = queueWindow(rows, 0);
  assert.equal(first.page.length, 20);
  assert.equal(first.ranges.length, 10);
  assert.equal(first.next, 400);
  const last = queueWindow(rows, 404);
  assert.equal(last.previous, 0);
  assert.equal(last.next, undefined);
  assert.equal(last.page.length, 3);
  assert.deepEqual(last.ranges, [{ first: 400, last: 404, current: true }]);
});
function fixture(topic_id = "first") {
  return {
    cluster: "east",
    topic: "orders",
    topic_id,
    partition_ids: [0, 1],
    revisions: [
      {
        partitions: [0, 1].map((partition) => ({
          partition,
          earliest: "0",
          end: "10",
        })),
      },
    ],
    consumers: [
      {
        consumer: "audit",
        reference: "east",
        kafka: {
          topic_id,
          partitions: [
            { partition: 1, committed: "7" },
            { partition: 0, committed: "0" },
          ],
        },
      },
    ],
  };
}
test("selection follows the same group and partition across polls but not a replacement topic", () => {
  const data = fixture();
  const offsets = new Map();
  const first = queueLayout(data, null, offsets);
  const key = clientKey(data.consumers[0]);
  offsets.set(key, { x: 100, y: 0 });
  const state = transition(initialSelection(), { type: "client", key }, first);
  const next = queueLayout(data, first, offsets, 0);
  assert.equal(next.queue.selected.partition, 0);
  assert.equal(next.queue.tracks[0][0].fraction, 0);
  assert.equal(next.queue.tracks[1][0].fraction, 0.7);
  assert.equal(next.positions.get(key).x, first.positions.get(key).x + 100);
  assert.equal(transition(state, { type: "refresh" }, next).client, key);
  const other = queueLayout(fixture("second"), next, offsets, 0);
  assert.equal(other.queue.selected, null);
  assert.equal(transition(state, { type: "refresh" }, other).client, "");
  assert.ok(!other.positions.has(key));
});

test("overview uses the least advanced valid commit or follows the chosen group", () => {
  const data = fixture();
  const audit = data.consumers[0];
  data.consumers.push({
    ...audit,
    consumer: "orders",
    kafka: {
      ...audit.kafka,
      partitions: [
        { partition: 0, committed: "6" },
        { partition: 1, committed: "4" },
      ],
    },
  });
  const small = queueLayout(data, null, new Map());
  assert.equal(small.queue.pitch, 73);
  data.revisions[0].partitions = Array.from(
    { length: 320 },
    (_, partition) => ({ partition, earliest: "0", end: "10" }),
  );
  const { queue } = queueLayout(data, null, new Map());
  assert.equal(queue.overview.length, 200);
  assert.equal(queue.page.length, 20);
  assert.equal(queue.pitch, 41);
  assert.deepEqual(rangeProgress(queue, "").slice(0, 3), [0, 0.4, null]);
  assert.deepEqual(rangeProgress(queue, clientKey(audit)).slice(0, 3), [
    0,
    0.7,
    null,
  ]);
  assert.ok(
    rangeProgress({ ...queue, stale: true }, "").every((v) => v === null),
  );
});
