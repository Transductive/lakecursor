export const readerPosition = (client) =>
  client.current || client.processed || client.checkpoint || "";

// The prefix is a control character, which the report protocol forbids in IDs.
export const kafkaBatchId = (topic, snapshot) =>
  "\u001f" + JSON.stringify([topic.cluster, topic.topic_id, snapshot]);
export const kafkaTailId = (topic) => kafkaBatchId(topic, null);

// The bracket follows the actual materialized snapshot, even when either
// item is dragged. Its leader is the only part tied to the range label.
export function offsetBracket(label, snapshot, width, height) {
  const spine = snapshot.x - 15;
  const hook = snapshot.x - 8;
  const center = snapshot.y + height / 2;
  const startX = label.x + width + 4;
  const startY = label.y + height / 2;
  const middle = (startX + spine) / 2;
  return {
    bracket: `M${hook} ${center - 12} H${spine} V${center + 12} H${hook}`,
    caption:
      spine - startX >= 72 && Math.abs(startY - center) < 8
        ? { x: middle, y: Math.min(startY, center) - 8 }
        : null,
    leader: `M${startX} ${startY} C${middle} ${startY} ${middle} ${center} ${spine} ${center}`,
  };
}

// End offsets are exclusive. Keep all coordinates as strings until comparison:
// Kafka offsets can exceed Number.MAX_SAFE_INTEGER.
export function retentionState(parts, bounds) {
  const spans = parts.filter((p) => p.start !== p.end);
  if (!spans.length) return parts.length ? "No advance" : "Offsets unknown";
  let before = 0,
    partial = false;
  for (const p of spans) {
    const b = bounds.get(p.partition);
    if (b?.earliest == null || b.head == null || BigInt(p.end) > BigInt(b.head))
      return "Retention unknown";
    if (BigInt(p.end) <= BigInt(b.earliest)) before++;
    else if (BigInt(p.start) < BigInt(b.earliest)) partial = true;
  }
  if (partial) return "Partly retained";
  return !before
    ? "In log window"
    : before === spans.length
      ? "Before log start"
      : "Partly retained";
}

// Index by partition rather than treating a group as a single table reader.
// Never attach a group to a side branch, a stale sample, or an inferred range.
function cursorIndex(nodes) {
  const index = new Map();
  for (const node of nodes) {
    const batch = node.materialization;
    if (!batch.on_main) continue;
    for (const p of batch.partitions) {
      if (p.start === p.end) continue;
      if (!index.has(p.partition)) index.set(p.partition, []);
      index
        .get(p.partition)
        .push({ start: BigInt(p.start), end: BigInt(p.end), node });
    }
  }
  return index;
}

function groupAnchors(group, index) {
  const anchors = new Map();
  if (group.stale) return [];
  for (const p of group.partitions) {
    if (p.committed == null || p.end == null) continue;
    const next = BigInt(p.committed),
      end = BigInt(p.end);
    if (next > end) continue;
    const matches = index
      .get(p.partition)
      ?.filter(
        (r) =>
          r.start <= next && (next < r.end || (next === end && next === r.end)),
      );
    if (matches?.length !== 1) continue;
    const { id, materialization: batch } = matches[0].node;
    if (!anchors.has(id))
      anchors.set(id, {
        id,
        snapshot: batch.snapshot,
        pending: batch.pending,
        cursors: [],
      });
    anchors.get(id).cursors.push(p);
  }
  return [...anchors.values()];
}

export function datasetIndex(options, name, cluster) {
  const matches = [...options].map((o, i) => ({ o, i })).filter(({ o }) =>
    o.value === name && (cluster == null || o.dataset.cluster === cluster));
  return matches.length === 1 ? matches[0].i : -1;
}

// Kafka has a separate exclusive end offset for every partition. A group
// covers a poll only when every displayed partition has reached that end.
// Never compare sums of offsets or turn a broker poll into a table snapshot.
export function topicGraph(snapshot, previous, partition, limit) {
  const all = partition === "";
  const relevant = (p) => all || String(p.partition) === partition;
  const sameTopic =
    previous?.format === "Kafka" &&
    previous.dataset === snapshot.dataset &&
    previous.cluster === snapshot.cluster &&
    previous.topic_id === snapshot.topic_id;
  const samples = new Map();
  for (const obs of [
    ...snapshot.revisions,
    ...(sameTopic ? (previous.samples ?? []) : []),
  ]) {
    if (!samples.has(obs.id)) samples.set(obs.id, obs);
  }
  const history = snapshot.window
    ? snapshot.window.map((id) => samples.get(id))
    : [...samples.values()].sort((a, b) => b.timestamp_ms - a.timestamp_ms).slice(0, limit);
  if (history.some((sample) => !sample))
    throw Error("Missing broker poll");
  const revisions = [];
  for (const sample of history) {
    const parts = sample.partitions.filter(relevant);
    if (!parts.length) break;
    const newer = revisions.at(-1);
    if (newer) {
      // Stop at a truncation, an unknown intervening end or a partition change.
      if (
        parts.length !== newer.partitions.length ||
        parts.some((p, i) => {
          const next = newer.partitions[i];
          return (
            p.partition !== next.partition ||
            p.end == null ||
            next.end == null ||
            BigInt(p.end) > BigInt(next.end)
          );
        })
      )
        break;
      newer.parent = sample.id;
    }
    revisions.push({
      id: sample.id,
      timestamp_ms: sample.timestamp_ms,
      partitions: parts,
      parent: "",
      children: newer ? 1 : 0,
      kind: "log end sample",
    });
  }
  const head = revisions[0];
  const references = head
    ? [{ name: snapshot.cluster, kind: "cluster", head: head.id }]
    : [];
  const consumers = snapshot.consumers.map((row) => {
    const cursors = row.partitions.filter(relevant);
    const byPartition = new Map(cursors.map((p) => [p.partition, p]));
    const lag = all ? row.offset_lag : cursors[0]?.lag;
    const stale = row.stale || snapshot.stale;
    const valid =
      !stale &&
      lag != null &&
      head &&
      head.partitions.length === cursors.length &&
      head.partitions.every((p) => {
        const c = byPartition.get(p.partition);
        return (
          c?.committed != null &&
          p.end != null &&
          BigInt(c.committed) <= BigInt(p.end) &&
          (p.earliest == null || BigInt(c.committed) >= BigInt(p.earliest))
        );
      });
    const covered =
      valid &&
      revisions.find((obs) =>
        obs.partitions.every(
          (p) =>
            p.end != null &&
            BigInt(byPartition.get(p.partition).committed) >= BigInt(p.end),
        ),
      );
    return {
      ...row,
      instance: "",
      processed: covered?.id || "",
      kafka: {
        topic: snapshot.topic,
        topic_id: snapshot.topic_id,
        stale,
        lag: stale
          ? "Stale"
          : lag == null
            ? "Unknown"
            : lag === "0"
              ? "At head"
              : lag + " behind",
        partitions: cursors,
        anchors: covered ? [{ id: covered.id, cursors }] : [],
        position: covered
          ? "Last covered sample"
          : valid
            ? "Before window"
            : "Position unavailable",
      },
    };
  });
  return {
    ...snapshot,
    samples: history,
    revisions,
    references,
    consumers,
    total: Math.max(snapshot.total, revisions.length),
  };
}

export function kafkaGraphContent(data) {
  const batches = [],
    clients = [];
  const topics = data.table_topics || [];
  const revisions = new Map(data.revisions.map((r) => [r.id, r]));
  for (const topic of topics) {
    const bounds = new Map(topic.boundaries.map((p) => [p.partition, p]));
    const ranges = topic.batches.filter(
      (b) => revisions.get(b.snapshot)?.operation !== "replace",
    );
    if (topic.pending)
      ranges.push({ ...topic.pending, pending: true, on_main: true });
    const nodes = ranges.map((batch) => ({
      id: batch.pending
        ? kafkaTailId(topic)
        : kafkaBatchId(topic, batch.snapshot),
      kind: batch.pending ? "Awaiting Iceberg" : "Kafka offset batch",
      parent: "",
      materialization: {
        ...batch,
        topic: topic.topic,
        cluster: topic.cluster,
        lag: topic.lag,
        historical: !!revisions.get(batch.snapshot)?.expired,
        retention: retentionState(batch.partitions, bounds),
      },
    }));
    batches.push(...nodes);
    const index = cursorIndex(nodes);
    for (const group of topic.groups) {
      const anchors = groupAnchors(group, index);
      clients.push({
        consumer: group.name,
        engine: "Kafka",
        reference: topic.cluster,
        instance: "",
        processed: anchors[0]?.id || "",
        kafka: {
          ...group,
          topic: topic.topic,
          topic_id: topic.topic_id,
          anchors,
        },
      });
    }
  }
  return { batches, clients, topics };
}

function batchMarkerCounts(content) {
  const counts = new Map();
  for (const client of content.clients)
    for (const { id } of client.kafka.anchors)
      counts.set(id, (counts.get(id) || 0) + 1);
  return counts;
}

export function topicSummary(topic) {
  if (topic.lag == null) return "Materialization unknown";
  return topic.lag === "0"
    ? "0 offsets pending"
    : topic.lag + " offsets awaiting Iceberg";
}

// Draw the Kafka rail only when consecutive partition vectors actually meet.
// A rewrite adds an Iceberg row without advancing this rail.
function continuous(a, b) {
  if (!a.length || a.length !== b.length) return false;
  return a.every(
    (p, i) => p.partition === b[i].partition && p.end === b[i].start,
  );
}

export function placeKafkaBatches(positions, content, offsets, height, latest) {
  const tip = positions.get(latest);
  if (!tip || !content.topics.length) return positions;
  const counts = batchMarkerCounts(content);
  const last = new Map();
  const ordered = content.batches
    .slice()
    .sort(
      (a, b) =>
        (positions.get(a.materialization.snapshot)?.homeY ?? Infinity) -
        (positions.get(b.materialization.snapshot)?.homeY ?? Infinity),
    );
  let nextY = tip.homeY;
  for (const batch of ordered) {
    const m = batch.materialization;
    const target = positions.get(m.snapshot);
    if (!target && !m.pending) continue;
    const key = JSON.stringify([m.cluster, m.topic]);
    const previous = last.get(key);
    const homeX = (target || tip).homeX - 250;
    const homeY =
      target?.homeY ??
      Math.max(nextY, previous ? previous.y + tip.stride : tip.homeY);
    const delta = offsets.get(batch.id) || { x: 0, y: 0 };
    const badges = counts.get(batch.id) || 0;
    const prior =
      m.on_main && previous && continuous(previous.parts, m.partitions)
        ? previous.id
        : null;
    positions.set(batch.id, {
      homeX,
      homeY,
      x: homeX + delta.x,
      y: homeY + delta.y,
      lane: (target || tip).lane,
      badges,
      kafka: true,
      pending: !!m.pending,
      prior,
    });
    if (m.on_main)
      last.set(key, { id: batch.id, y: homeY, parts: m.partitions });
    if (m.pending) nextY = homeY + height + 50 + badges * 31;
  }
  return positions;
}

// Trace from heads to parents. The main path gets the first lane, then
// independent branch segments reuse empty lanes. No implicit edges by time.
export function layoutGraph(
  data,
  previous,
  offsets,
  DX,
  DY,
  content = { batches: [], clients: [] },
) {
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
      if (!first && previous.has(id)) first = { point, old: previous.get(id) };
    }
  }
  // Preserve the coordinate system as older nodes leave the rolling window.
  const vertical = !!data.table_topics?.length;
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
  const kafkaCounts = batchMarkerCounts(content);
  const rowStride = Math.max(
    156,
    116 + 31 * Math.max(0, ...maxMarkers.values(), ...kafkaCounts.values()),
  );
  const shift = first
    ? vertical
      ? first.old.homeY - first.point.column * rowStride
      : first.old.homeX - first.point.column * DX
    : 0;
  let top = 0;
  const lanes = heights.map((height) => {
    const prev = top;
    top += height;
    return prev;
  });
  for (const [id, p] of result) {
    const delta = offsets.get(id) || { x: 0, y: 0 };
    // Leave room for both timelines and their reader markers in
    // each branch lane so a fork does not overlap the adjacent lane's readers.
    if (vertical) p.stride = rowStride;
    p.homeX = vertical ? 250 + p.lane * 650 : shift + p.column * DX;
    p.homeY = vertical ? shift + p.column * rowStride : lanes[p.lane];
    p.x = p.homeX + delta.x;
    p.y = p.homeY + delta.y;
    p.badges = maxMarkers.get(id) || 0;
  }
  return { positions: result, latest };
}
