import { chromium } from "playwright";
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";
import { origin, dataset, groups, poll, seed } from "./fixture.mjs";
import { measure, enforce } from "./metrics.mjs";

const seconds = Number(process.argv[2] ?? 60);
assert.ok(
  Number.isInteger(seconds) && seconds >= 10 && seconds <= 3600,
  "Expected 10 to 3600 seconds",
);
await seed();
const browser = await chromium.launch();
try {
  const page = await browser.newPage({
    viewport: { width: 1440, height: 900 },
  });
  page.setDefaultTimeout(8000);
  const errors = [];
  page.on("pageerror", (e) => errors.push(e.message));
  page.on("console", (msg) => {
    if (msg.type() === "error") errors.push(msg.text());
  });
  const markers = page.locator("#markers .marker");
  const target = markers.filter({
    has: page.locator("b", { hasText: /^audit$/ }),
  });
  await page.goto(dataset);
  await page.locator("#markers .marker").first().waitFor();
  assert.equal(await markers.count(), groups.length);
  await page.locator("#consumer-picker summary").click();
  await page
    .locator("#consumer-options .consumer-option")
    .filter({ hasText: /^audit/ })
    .click();
  await page
    .locator("#inspector")
    .getByText("Kafka consumer group", { exact: true })
    .waitFor();
  await poll(100);
  await page.waitForSelector('#markers .marker[aria-pressed="true"]');
  await sleep(2200);
  const committed = page
    .locator("#inspector dd")
    .filter({ hasText: /^\d+ \/ \d+$/ })
    .first();
  const currentOffset = async () =>
    BigInt((await committed.innerText()).split(" / ")[0]);
  const initial = await currentOffset();
  const firstMarker = await target.first().evaluate((b) => b.style.transform);
  const meter = await measure(page);
  const start = performance.now();
  let step = 101,
    next = start;
  while (performance.now() - start < seconds * 1000) {
    if (performance.now() >= next) {
      await poll(step++);
      next += 1600;
    }
    await meter.sample();
    await sleep(220);
  }
  const metrics = await meter.finish();
  console.log(
    JSON.stringify(
      {
        chromium: browser.version(),
        partitions: 100,
        groups: groups.length,
        updates: step - 101,
        ...metrics,
      },
      null,
      2,
    ),
  );
  assert.ok(
    (await currentOffset()) > initial,
    "Committed offset did not advance",
  );
  assert.notEqual(
    await target.first().evaluate((b) => b.style.transform),
    firstMarker,
    "No group movement",
  );
  assert.equal(await page.locator(".broker-sample").count(), 100);
  assert.deepEqual(
    (await markers.locator("b").allTextContents()).sort(),
    [...groups].sort(),
  );
  await page.locator("#stream").click();
  await page.locator("#partition").selectOption("0");
  await page
    .locator("#inspector")
    .getByText("Partition 0", { exact: true })
    .waitFor();
  await page.locator("#dataset").selectOption("sales.orders");
  await page.locator("#nodes .node").getByText("42", { exact: true }).waitFor();
  await page.goto(dataset.replace("cluster=east", "cluster=retired"));
  await page
    .getByText("Dataset unavailable. Select a dataset and cluster.", {
      exact: true,
    })
    .waitFor();
  assert.equal(await page.locator("#nodes .node").count(), 0);
  await page.goto(origin + "/?page=topics&cluster=east&topic=orders");
  assert.equal(
    await page.locator(".list tr[data-reader]").count(),
    groups.length,
  );
  assert.deepEqual(errors, []);
  enforce(metrics);
} finally {
  await browser.close();
}
