import test from "node:test";
import assert from "node:assert/strict";
import {
  offsetProgress,
  visibleStart,
  largestLags,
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

test("tail zoom clamps to retained offsets and distinguishes clipped, expired and unknown commits", () => {
  const part = { earliest: "9223372036854770000", end: "9223372036854775807" };
  assert.equal(visibleStart(part, 0), part.earliest);
  assert.equal(visibleStart(part, 10000), part.earliest);
  assert.equal(visibleStart(part, 1000), "9223372036854774807");
  const mark = (committed) => offsetProgress(part, { committed }, false, 1000);
  assert.equal(mark("9223372036854775307").fraction, 0.5);
  assert.equal(mark("9223372036854774807").beforeTail, undefined);
  assert.deepEqual(mark("9223372036854774707"), {
    fraction: 0,
    beforeTail: true,
    label: "1,100 behind",
  });
  assert.equal(mark("20").fraction, undefined);
  assert.equal(mark(null).fraction, undefined);
  assert.equal(mark(part.end).fraction, 1);
});
test("largest lag jumps beyond a block, ranks a partition once and respects selected group and stale data", () => {
  const data = fixture();
  const make = (consumer, entries, stale = false) => ({
    ...data.consumers[0],
    consumer,
    kafka: {
      topic_id: data.topic_id,
      stale,
      partitions: entries.map(([partition, lag, gap = "0"]) => ({
        partition,
        lag,
        gap,
        end: "9223372036854775807",
        committed: String(9223372036854775807n - BigInt(lag ?? 0)),
      })),
    },
  });
  data.consumers = [
    make("audit", [
      [472, "9007199254740993"],
      [35, "10"],
      [4, null],
    ]),
    make("etl", [
      [472, "2"],
      [238, "9007199254740992"],
      [7, "10"],
      [3, "50", "1"],
    ]),
    make("stale", [[6, "999"]], true),
  ];
  data.revisions[0].partitions = Array.from(
    { length: 500 },
    (_, partition) => ({
      partition,
      earliest: "0",
      end: "9223372036854775807",
    }),
  );
  const graph = queueLayout(data, null, new Map(), null, 1000);
  const worst = largestLags(graph.queue, "");
  assert.deepEqual(
    worst.map((p) => p.partition),
    [472, 238, 7],
  );
  assert.equal(worst[0].name, "audit");
  assert.deepEqual(
    largestLags(graph.queue, worst[0].key).map((p) => p.partition),
    [472, 35],
  );
  assert.deepEqual(largestLags({ ...graph.queue, stale: true }, ""), []);
  const next = queueLayout(data, graph, new Map(), worst[0].partition, 1000);
  assert.equal(next.queue.selected.partition, 472);
  assert.equal(next.queue.page[0].partition, 460);
  assert.equal(next.queue.tracks[12][0].beforeTail, true);
});
