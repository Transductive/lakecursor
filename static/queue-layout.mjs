import { clientKey } from "./lineage-view.mjs";

// Keep the broker's decimal strings intact through subtraction, including
// offsets above Number.MAX_SAFE_INTEGER. Only the visual ratio is rounded.
function position(part, cursor, stale) {
  const committed = cursor?.committed;
  if (stale) return { label: "Stale" };
  if (committed == null) return { label: "No commit" };
  if (part.earliest == null || part.end == null)
    return { label: "Unknown bounds" };
  const start = BigInt(part.earliest),
    end = BigInt(part.end),
    next = BigInt(committed);
  if (end < start) return { label: "Unknown bounds" };
  if (next < start) return { label: "Before start" };
  if (next > end) return { label: "Past end" };
  return {
    fraction:
      end === start
        ? 1
        : Number(((next - start) * 1000000n) / (end - start)) / 1000000,
    lag: end - next,
  };
}

export function offsetProgress(part, cursor, stale) {
  const p = position(part, cursor, stale);
  if (p.fraction == null) return p;
  return {
    fraction: p.fraction,
    label: p.lag === 0n ? "At end" : p.lag.toLocaleString("en-US") + " behind",
  };
}

// One miniature rail per partition. Missing commits must never read as zero.
export function rangeProgress(queue, client) {
  const groups = client
    ? queue.groups.filter((g) => g.key === client)
    : queue.groups;
  return queue.overview.map((part) => {
    let progress = null;
    for (const group of groups) {
      const { fraction } = position(
        part,
        group.cursors.get(part.partition),
        queue.stale || group.client.kafka.stale,
      );
      if (fraction == null) return null;
      progress = Math.min(progress ?? 1, fraction);
    }
    return progress;
  });
}

export const pageSize = 20;
// Page by position in the sorted partition list, not by Kafka partition ID.
export function queueWindow(rows, focus, size = pageSize) {
  const index = Math.max(
    0,
    rows.findIndex((p) => p.partition === focus),
  );
  const start = Math.floor(index / size) * size;
  const block = size * 10,
    base = Math.floor(start / block) * block;
  const ranges = [];
  if (rows.length > size)
    for (let i = base; i < Math.min(base + block, rows.length); i += size) {
      const slice = rows.slice(i, i + size);
      ranges.push({
        first: slice[0].partition,
        last: slice.at(-1).partition,
        current: i === start,
      });
    }
  return {
    page: rows.slice(start, start + size),
    overview: ranges.length ? rows.slice(base, base + block) : [],
    ranges,
    previous: rows[base - block]?.partition,
    next: rows[base + block]?.partition,
  };
}

export function queueLayout(data, previous, offsets, requested) {
  const latest = JSON.stringify([data.cluster, data.topic, data.topic_id]);
  const rows = data.revisions[0]?.partitions ?? [];
  const compact = data.consumers.length > 2 || rows.length > 10;
  const groups = data.consumers.map((c) => ({
    key: clientKey(c),
    client: c,
    cursors: new Map(c.kafka.partitions.map((p) => [p.partition, p])),
  }));
  const focus = previous?.latest === latest ? requested : null;
  const selected =
    rows.find((p) => p.partition === focus) ??
    (data.partition != null ? rows[0] : null);
  const window = queueWindow(rows, selected?.partition);
  const tracks = window.page.map((part) =>
    groups.map(({ client, cursors }) => {
      const cursor = cursors.get(part.partition);
      return {
        committed: cursor?.committed,
        ...offsetProgress(part, cursor, data.stale || client.kafka.stale),
      };
    }),
  );
  const offScale = tracks.some((row) =>
    row.some((mark) => mark.fraction == null),
  );
  const pitch = compact
    ? Math.max(41, groups.length * 6)
    : groups.length === 2
      ? 73
      : 43;
  const width = Math.max(
    294,
    (window.ranges.length ? pageSize : window.page.length) * pitch + 98,
  );
  const columns = Math.max(2, Math.min(4, Math.floor((width + 32) / 204)));
  const rangeHeight = Math.ceil(window.ranges.length / 5) * 48;
  const height =
    308 +
    rangeHeight +
    (offScale ? 26 : 0) +
    (!compact && groups.length === 2 ? 20 : 0);
  const positions = new Map();
  function place(id, homeX, homeY, w, h) {
    const delta = offsets.get(id);
    positions.set(id, {
      homeX,
      homeY,
      w,
      h,
      x: homeX + (delta?.x ?? 0),
      y: homeY + (delta?.y ?? 0),
    });
  }
  place(latest, 0, 0, width, height);
  for (const [i, g] of groups.entries()) {
    const count = Math.min(
      columns,
      groups.length - Math.floor(i / columns) * columns,
    );
    const cardWidth = groups.length <= 2 ? 242 : 200;
    const gap = Math.max(cardWidth + 12, Math.min(width / count, 298));
    place(
      g.key,
      width / 2 + ((i % columns) - (count - 1) / 2) * gap - cardWidth / 2,
      height + 50 + Math.floor(i / columns) * 72,
      cardWidth,
      59,
    );
  }
  const queue = {
    ...window,
    stale: data.stale,
    rangeHeight,
    focus: selected?.partition,
    selected,
    groups,
    tracks,
    offScale,
    compact,
    width,
    height,
    pitch,
  };
  const summary =
    "Kafka · " +
    rows.length +
    (rows.length === 1 ? " partition" : " partitions") +
    " · " +
    groups.length +
    (groups.length === 1 ? " group" : " groups");
  return {
    data,
    latest,
    positions,
    queue,
    summary,
    topic: true,
    linked: false,
    byId: new Map(),
    graphClients: data.consumers.map((c) => ({
      ...c,
      processed: "",
      kafka: {
        ...c.kafka,
        anchors: [],
        position: c.kafka.partitions.length + " partitions",
      },
    })),
  };
}
