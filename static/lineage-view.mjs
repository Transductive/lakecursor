export const el = (tag, cls, text) => {
  const element = document.createElement(tag);
  if (cls) element.className = cls;
  if (text !== undefined) element.textContent = text;
  return element;
};
const ns = "http://www.w3.org/2000/svg";
export function svg(tag, attrs) {
  const node = document.createElementNS(ns, tag);
  for (const [key, value] of Object.entries(attrs))
    node.setAttribute(key, value);
  return node;
}
export function icon(name) {
  const i = svg("svg", {
    class: "icon",
    "aria-hidden": true,
    viewBox: "0 0 24 24",
  });
  if (name === "tag")
    i.append(svg("path", { d: "M3 3h9l10 10-9 9L3 12ZM8 8h.01" }));
  else i.append(svg("use", { href: "#i-" + name }));
  return i;
}
const marks = new Map([
  ["flink", "flink.png"],
  ["spark", "spark.ico"],
  ["iceberg", "iceberg.png"],
  ["hudi", "hudi.ico"],
]);
export function project(name, fallback) {
  const file = marks.get(name?.toLowerCase());
  if (!file) return icon(fallback);
  const img = el("img", "project-mark");
  img.src = "./marks/" + file;
  img.alt = name;
  return img;
}
export const fmt = (t) => new Date(t).toISOString().slice(11, 19);
export const clientKey = (c) =>
  c.kafka
    ? JSON.stringify(["kafka", c.reference, c.kafka.topic_id, c.consumer])
    : JSON.stringify([c.reference, c.consumer, c.instance]);
export const cursorLabel = (anchor) =>
  anchor.cursors.map((p) => "P" + p.partition + " @ " + p.committed).join(", ");
export const groupPosition = (group, standalone) =>
  group.stale
    ? "Stale offset sample"
    : group.anchors.length
      ? standalone && group.partitions.length > 3
        ? group.partitions.length + " partitions"
        : group.anchors.map(cursorLabel).join(", ")
      : standalone
        ? group.position
        : "No matching range";
