// Keep the server's order and membership authoritative. The cache holds
// only the current window, and only for an exact dataset/cluster/topic ID.
export function datasetIndex(options, name, cluster) {
  const matches = [...options]
    .map((o, i) => ({ o, i }))
    .filter(
      ({ o }) =>
        o.value === name && (cluster == null || o.dataset.cluster === cluster),
    );
  return matches.length === 1 ? matches[0].i : -1;
}

const positions = {
  covered: "Last covered sample",
  before_window: "Before window",
  unavailable: "Position unavailable",
};

function group(row, topic) {
  const { offset_lag: lag, processed, partitions } = row;
  return {
    ...row,
    instance: "",
    processed: processed ?? "",
    kafka: {
      topic: topic.topic,
      topic_id: topic.topic_id,
      stale: row.stale,
      lag: row.stale
        ? "Stale"
        : lag == null
          ? "Unknown"
          : lag === "0"
            ? "At head"
            : lag + " behind",
      partitions,
      anchors: processed ? [{ id: processed, cursors: partitions }] : [],
      position: positions[row.position],
    },
  };
}

export function topicGraph(snapshot, previous) {
  const same =
    previous?.format === "Kafka" &&
    previous.dataset === snapshot.dataset &&
    previous.cluster === snapshot.cluster &&
    previous.topic_id === snapshot.topic_id &&
    previous.partition === snapshot.partition;
  const cache = new Map();
  if (same) for (const n of previous.revisions) cache.set(n.id, n);
  for (const n of snapshot.revisions) cache.set(n.id, n);
  if (snapshot.window.some((id) => !cache.has(id))) return null;
  const revisions = snapshot.window.map((id, i) => ({
    ...cache.get(id),
    parent: snapshot.window[i + 1] ?? "",
    children: i ? 1 : 0,
    kind: "log end sample",
  }));
  return {
    ...snapshot,
    revisions,
    references: revisions.length
      ? [{ name: snapshot.cluster, kind: "cluster", head: revisions[0].id }]
      : [],
    consumers: snapshot.consumers.map((row) => group(row, snapshot)),
  };
}

export class PartitionUnavailable extends Error {
  constructor() {
    super("Partition unavailable. Select another partition.");
  }
}
export async function fetchGraph(
  { dataset, cluster, partition, limit, summary },
  previous,
  signal,
) {
  const query = new URLSearchParams({ dataset, limit });
  if (cluster) {
    query.set("cluster", cluster);
    if (summary) query.set("summary", "true");
    else if (partition) query.set("partition", partition);
    if (previous?.window?.length) query.set("after", previous.window[0]);
  }
  const request = async () => {
    const response = await fetch("./api/v1/lineage?" + query, {
      cache: "no-store",
      signal,
    });
    if (!response.ok) {
      const { error: reason } = await response.json();
      if (reason === "unknown Kafka partition")
        throw new PartitionUnavailable();
      throw Error("Lineage unavailable");
    }
    return response.json();
  };
  const snapshot = await request();
  if (snapshot.format !== "Kafka") return snapshot;
  const result = topicGraph(snapshot, previous);
  if (result) return result;
  // A reset, cleanup or missed poll can invalidate a partial response.
  query.delete("after");
  const full = topicGraph(await request(), null);
  if (!full) throw Error("Incomplete broker window");
  return full;
}

export function graphKey(snapshot) {
  return JSON.stringify([
    snapshot.total,
    snapshot.topic_id,
    snapshot.stale,
    snapshot.format,
    snapshot.window ?? snapshot.revisions,
    snapshot.references,
    snapshot.consumers,
    snapshot.table_topics,
  ]);
}
