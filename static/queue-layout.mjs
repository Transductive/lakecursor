import { clientKey } from "./lineage-view.mjs";

// A Kafka topic has no single commit offset. Its groups can be compared by
// total lag, which the server reconciles against the current broker bounds.
export function lagScale(values, tail) {
  if (tail) return { start: 0n, end: BigInt(tail) };
  if (!values.length) return { start: 0n, end: 1000n };
  let min = values[0],
    max = min;
  for (const v of values) {
    if (v < min) min = v;
    if (v > max) max = v;
  }
  // Keep the head in view unless it would squeeze all the groups together.
  const spread = max - min;
  const zoom = spread > 0n && spread * 3n < max;
  const span = zoom ? spread : max;
  const unit = 10n ** BigInt(Math.max(0, span.toString().length - 2));
  const step =
    ([1n, 2n, 5n, 10n, 20n, 25n, 50n].find((n) => 4n * n * unit >= span) ??
      50n) * unit;
  const start = zoom ? (min / step - 1n) * step : 0n;
  const end = zoom ? ((max + step - 1n) / step + 1n) * step : 4n * step;
  return { start, end: start + ((end - start + 3n) / 4n) * 4n };
}

export function lagPosition(value, { start, end }) {
  if (value == null) return null;
  if (value > end) return { ratio: 1, clipped: true };
  return {
    ratio: Number(((value - start) * 1000000n) / (end - start)) / 1000000,
    clipped: false,
  };
}

const cardWidth = 246,
  cardHeight = 60,
  gap = 12,
  topicWidth = 228,
  bridge = 76;

// Spread labels on each side while the pointers stay at their exact heights.
function arrange(side, height, place) {
  side.sort((a, b) => a.target - b.target);
  let next = 0;
  for (const group of side) {
    group.y = Math.max(next, group.target - cardHeight / 2);
    next = group.y + cardHeight + gap;
  }
  let bottom = height;
  for (let i = side.length - 1; i >= 0; i--) {
    const group = side[i];
    const top = Math.min(bottom - cardHeight, group.y);
    bottom = top - gap;
    place(
      group.key,
      group.left ? -cardWidth - bridge : topicWidth + bridge,
      top,
      cardWidth,
      cardHeight,
    );
  }
}

export function queueLayout(data, offsets, tail = 0) {
  const latest = JSON.stringify([data.cluster, data.topic, data.topic_id]);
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
  const groups = data.consumers.map((client, i) => {
    const stale = data.stale || client.kafka.stale;
    const lag =
      stale || client.offset_lag == null ? null : BigInt(client.offset_lag);
    const label = stale
      ? "Stale"
      : lag == null
        ? "Lag unknown"
        : lag === 0n
          ? "At head"
          : lag.toLocaleString("en-US") + " behind";
    return { key: clientKey(client), client, lag, label, left: i % 2 === 0 };
  });
  const values = groups.filter((g) => g.lag != null).map((g) => g.lag);
  const scale = lagScale(values, tail);
  const height = Math.max(
    394,
    Math.ceil(groups.length / 2) * (cardHeight + gap),
  );
  const top = 104,
    bottom = height - 36;
  place(latest, 0, 0, topicWidth, height);
  let largest = null;
  for (const group of groups) {
    const position = lagPosition(group.lag, scale);
    group.clipped = !!position?.clipped;
    group.target = position ? top + position.ratio * (bottom - top) : height;
    if (group.lag != null && (!largest || group.lag > largest.lag))
      largest = group;
  }
  for (const left of [true, false])
    arrange(
      groups.filter((g) => g.left === left),
      height,
      place,
    );
  const graphClients = groups.map(({ client, label }) => ({
    ...client,
    processed: "",
    kafka: { ...client.kafka, lag: label, anchors: [], position: "" },
  }));
  return {
    data,
    latest,
    positions,
    queue: { groups, scale, top, bottom, largest },
    topic: true,
    linked: false,
    byId: new Map(),
    graphClients,
    summary:
      "Kafka · " +
      groups.length +
      (groups.length === 1 ? " consumer group" : " consumer groups"),
  };
}
