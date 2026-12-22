export const readerPosition = (client) => client.current || client.processed || client.checkpoint;

// Trace from heads to parents. The main path gets the first lane, then
// independent branch segments reuse empty lanes. No implicit edges by time.
export function layoutGraph(data, previous, offsets, DX, DY) {
  const nodes = new Map(data.revisions.map((r) => [r.id, r]));
  const branches = data.references.filter(
    (r) => r.kind === "branch" && nodes.has(r.head),
  );
  const primary = branches.find((r) => r.name === "main") || branches[0];
  const latest = primary?.head || data.revisions[0]?.id || "";
  const used = [],
    result = new Map();
  const heads = [
    latest,
    ...branches.map((r) => r.head),
    ...data.revisions.map((n) => n.id),
  ];
  const children = new Set(data.revisions.map((n) => n.parent));
  let first;
  for (const tip of heads) {
    if (!nodes.has(tip) || result.has(tip)) continue;
    // Prefer tips over interior nodes for out-of-order backfills.
    if (
      tip !== latest &&
      children.has(tip) &&
      !branches.some((r) => r.head === tip)
    )
      continue;
    const chain = [];
    let id = tip;
    while (nodes.has(id) && !result.has(id) && chain.length < nodes.size) {
      chain.push(id);
      id = nodes.get(id).parent;
    }
    chain.reverse();
    const base = result.get(id);
    const start = base ? base.column + 1 : 1 - chain.length;
    const end = start + chain.length - 1;
    let lane = base ? base.lane : 0;
    while (used[lane]?.some(([a, b]) => a <= end && b >= start)) lane++;
    (used[lane] ??= []).push([start, end]);
    for (const [i, id] of chain.entries()) {
      const point = { column: start + i, lane };
      result.set(id, point);
      if (!first && previous.has(id))
        first = { point, old: previous.get(id) };
    }
  }
  // Preserve the coordinate system as older nodes leave the rolling window.
  const shift = first ? first.old.homeX - first.point.column * DX : 0;
  const maxMarkers = new Map();
  for (const client of data.consumers) {
    const id = readerPosition(client);
    maxMarkers.set(id, (maxMarkers.get(id) || 0) + 1);
  }
  const heights = used.map(() => DY);
  for (const [id, count] of maxMarkers) {
    const p = result.get(id);
    if (p) heights[p.lane] = Math.max(heights[p.lane], 140 + count * 31);
  }
  let top = 0;
  const lanes = heights.map((height) => {
    const prev = top;
    top += height;
    return prev;
  });
  for (const [id, p] of result) {
    const delta = offsets.get(id) || { x: 0, y: 0 };
    p.homeX = shift + p.column * DX;
    p.homeY = lanes[p.lane];
    p.x = p.homeX + delta.x;
    p.y = p.homeY + delta.y;
    p.badges = maxMarkers.get(id) || 0;
  }
  return { positions: result, latest };
}

