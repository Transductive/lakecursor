import { clientKey } from "./lineage-view.mjs";
import {
  layoutGraph,
  kafkaGraphContent,
  placeKafkaBatches,
  readerPosition,
} from "./lineage-layout.mjs";

export const W = 156,
  H = 76,
  DX = 200,
  DY = 190;
export const markerSpace = (p) => (p.badges ? 9 + p.badges * 31 : 0);
export const clamp = (value, min, max) => Math.max(min, Math.min(value, max));

export function projectGraph(data, previous, offsets) {
  const content = kafkaGraphContent(data);
  const { positions, latest } = layoutGraph(
    data,
    previous,
    offsets,
    DX,
    DY,
    content,
  );
  placeKafkaBatches(positions, content, offsets, H, latest);
  const graphClients = [...data.consumers, ...content.clients];
  const byId = new Map(
    [...data.revisions, ...content.batches].map((n) => [n.id, n]),
  );
  const buffered = content.batches.filter(
    (b) => b.materialization.pending,
  ).length;
  const materialized = content.batches.length - buffered;
  const topic = data.format === "Kafka",
    linked = !!data.table_topics?.length;
  const hudi = data.format.toLowerCase() === "hudi";
  const summary =
    (data.format || "Unspecified format") +
    " · " +
    data.revisions.length +
    " of " +
    data.total +
    (topic
      ? " log end samples"
      : hudi
        ? " completion instants"
        : data.format === "Delta Lake"
          ? " commit versions"
          : " revisions") +
    (linked
      ? ` · ${materialized} Kafka ${materialized === 1 ? "batch" : "batches"}`
      : "") +
    (buffered
      ? ` · ${buffered} pending ${buffered === 1 ? "range" : "ranges"}`
      : "");
  return {
    data,
    positions,
    latest,
    graphClients,
    byId,
    topic,
    linked,
    summary,
  };
}

export const initialSelection = (client = "") => ({
  id: "",
  client,
  anchor: "",
  follow: !client,
});

function resolveClient(graph, key, anchor) {
  const client = graph.graphClients.find((c) => clientKey(c) === key);
  if (!client) return null;
  if (graph.queue) return { id: key, client: key, anchor: "", follow: false };
  const fixed = client.kafka?.anchors.some((a) => a.id === anchor)
    ? anchor
    : "";
  const id = fixed || readerPosition(client);
  return {
    id: graph.positions.has(id) ? id : "",
    client: key,
    anchor: fixed,
    follow: false,
  };
}

// Selection is independent of camera transforms and request timing.
export function transition(state, event, graph) {
  switch (event.type) {
    case "latest":
      return { ...initialSelection(), id: graph.latest };
    case "revision":
      return graph.positions.has(event.id)
        ? { ...initialSelection(), id: event.id, follow: false }
        : state;
    case "client":
      return resolveClient(graph, event.key, event.anchor || "") ?? state;
    case "manual":
      return { ...state, follow: false };
    case "fit":
      return { ...initialSelection(), id: state.id, follow: false };
    case "resume":
      return !state.client && state.id === graph.latest
        ? { ...state, follow: true }
        : state;
    case "refresh": {
      if (state.client)
        return (
          resolveClient(graph, state.client, state.anchor) ?? {
            ...initialSelection(),
            id: graph.latest,
          }
        );
      if (state.follow || !graph.positions.has(state.id))
        return { ...state, id: graph.latest };
      return state;
    }
    default:
      throw new Error("Unknown selection event " + event.type);
  }
}

export class GraphSelection {
  state = initialSelection();
  reset(client) {
    this.state = initialSelection(client);
  }
  update(graph, event) {
    this.state = transition(this.state, event, graph);
    return this.state;
  }
}
