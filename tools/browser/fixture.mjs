import assert from "node:assert/strict";

// The browser joins a disposable server's loopback namespace. No host URL,
// credentials, Kafka broker or external network are needed at run time.
export const origin = "http://127.0.0.1:7878";
export const dataset =
  origin + "/?page=datasets&dataset=kafka%3Aorders&cluster=east";
export const groups = [
  "audit",
  "east-audit",
  "etl",
  "billing",
  "risk",
  "warehouse",
  "alerts",
];
const epoch = Date.now() - 100_000;

async function send(event) {
  const response = await fetch(origin + "/api/v1/events", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(event),
  });
  assert.equal(response.status, 200, await response.text());
}

export async function poll(step, withGroups = true) {
  const time = step < 100 ? epoch + step * 1000 : Date.now();
  const end = 50000 + step * 10;
  const report = (consumer, index) =>
    send({
      event_id: step + "-" + (consumer || "broker"),
      type: consumer ? "kafka.group" : "kafka.topic",
      dataset: "kafka:orders",
      reference: "east",
      format: "Kafka",
      engine: "Kafka",
      consumer,
      timestamp_ms: time,
      kafka_offsets: {
        topic: "orders",
        topic_id: "orders-1",
        partitions: Array.from({ length: 100 }, (_, partition) => ({
          partition,
          earliest: 0,
          end: end + partition,
          committed: consumer
            ? end + partition - (index + 1) * 10 - (step % 8)
            : null,
        })),
      },
    });
  await report("", -1);
  if (withGroups) await Promise.all(groups.map(report));
}

export async function seed() {
  // Start with a full rolling window before measuring steady-state updates.
  await send({
    event_id: "iceberg",
    type: "revision.observed",
    dataset: "sales.orders",
    format: "Iceberg",
    revision: "42",
    observed_head: true,
  });
  for (let step = 0; step < 100; step++) await poll(step, step === 99);
}
