import test from "node:test";
import assert from "node:assert/strict";
import { layoutGraph, readerPosition } from "../lineage-layout.mjs";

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
  const data = graph([
    { id: "a", parent: "" }, { id: "b", parent: "a" },
    { id: "c", parent: "b" }, { id: "d", parent: "b" },
  ], [{ processed: "b" }, { current: "b", checkpoint: "a" }]);
  const { positions, latest } = layoutGraph(data, new Map(), new Map(), 200, 190);
  assert.equal(latest, "c");
  assert.equal(positions.get("a").lane, positions.get("b").lane);
  assert.equal(positions.get("b").lane, positions.get("c").lane);
  assert.notEqual(positions.get("c").lane, positions.get("d").lane);
  assert.equal(positions.get("b").badges, 2);
  assert.equal(readerPosition({ current: "", processed: "", checkpoint: "a" }), "a");
});

test("rolling window preserves coordinates and keeps drag offsets independent", () => {
  const first = graph([{id: "a", parent: ""}, {id: "b", parent: "a"}, {id: "c", parent: "b"}]);
  const old = layoutGraph(first, new Map(), new Map(), 200, 190).positions;
  const offsets = new Map([["b", {x: 12, y: -4}]]);
  const next = layoutGraph(graph([{id: "b", parent: "a"}, {id: "c", parent: "b"}]), old, offsets, 200, 190).positions;
  assert.equal(next.get("b").homeX, old.get("b").homeX);
  assert.equal(next.get("b").x, old.get("b").homeX + 12);
  assert.equal(next.get("b").y, next.get("b").homeY - 4);
  assert.equal(offsets.size, 1);
});
