import puppeteer from "puppeteer-core";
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
// The default network recorder keeps a second copy of every response.
// Leave only the byte counter in metrics.mjs attached during measurement.
const browser = await puppeteer.launch({
  executablePath: "/usr/local/bin/lakecursor-chromium",
  headless: "shell",
  networkEnabled: false,
  defaultViewport: { width: 1440, height: 900 },
  args: ["--no-sandbox"],
});
try {
  const [page] = await browser.pages();
  page.setDefaultTimeout(8000);
  const errors = [];
  page.on("pageerror", (e) => errors.push(e.message));
  page.on("console", (msg) => {
    if (msg.type() === "error") errors.push(msg.text());
  });
  const markers = () =>
    page.$$eval("#markers .marker b", (els) =>
      els.map((el) => el.textContent).sort(),
    );
  const markerPosition = () =>
    page.$eval(
      '#markers .marker[aria-pressed="true"]',
      (b) => b.style.transform,
    );
  const currentOffset = async () =>
    BigInt(
      await page.$eval(
        "#inspector [data-partitions] dd",
        (dd) => dd.innerText.split(" / ")[0],
      ),
    );
  const waitForText = (selector, value) =>
    page.waitForFunction(
      (css, text) =>
        [...document.querySelectorAll(css)].some(
          (el) => el.textContent === text,
        ),
      {},
      selector,
      value,
    );
  await page.goto(dataset);
  await page.waitForSelector("#markers .marker");
  assert.deepEqual(await markers(), [...groups].sort());
  await page.click("#consumer-picker summary");
  await page.waitForSelector("#consumer-options .consumer-option");
  await page.evaluate(() =>
    [...document.querySelectorAll("#consumer-options .consumer-option")]
      .find((button) => button.querySelector("b").textContent === "audit")
      .click(),
  );
  await waitForText("#inspector h3", "Kafka consumer group");
  await poll(100);
  await page.waitForSelector('#markers .marker[aria-pressed="true"]');
  await sleep(2200);
  const initial = await currentOffset();
  const firstMarker = await markerPosition();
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
        chromium: await browser.version(),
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
  assert.notEqual(await markerPosition(), firstMarker, "No group movement");
  assert.equal((await page.$$(".broker-sample")).length, 100);
  assert.deepEqual(await markers(), [...groups].sort());
  await page.click("#stream");
  await page.select("#partition", "0");
  await waitForText("#inspector dt", "Partition 0");
  assert.equal(
    await page.$eval("#inspector .revision-name", (el) => el.textContent),
    "audit",
  );
  // Exercise keyboard dragging, fit, reset and expansion outside the measured interval.
  const selected = '#nodes .node[aria-pressed="true"]';
  const card = await page.waitForSelector(selected);
  const transform = () => card.evaluate((el) => el.style.transform);
  const home = await transform();
  await card.focus();
  await page.keyboard.press("ArrowDown");
  assert.notEqual(await transform(), home);
  await page.click('[data-action="fit"]');
  await page.click('[data-action="reset"]');
  assert.equal(await transform(), home);
  await page.click("#enlarge");
  await page.waitForSelector("#lineage.expanded-view");
  await page.keyboard.press("Escape");
  await page.waitForSelector("#lineage:not(.expanded-view)");
  await page.select("#dataset", "sales.orders");
  await waitForText("#nodes .node code", "42");
  await page.goto(dataset.replace("cluster=east", "cluster=retired"));
  await waitForText(
    ".graph-message",
    "Dataset unavailable. Select a dataset and cluster.",
  );
  assert.equal((await page.$$("#nodes .node")).length, 0);
  await page.goto(origin + "/?page=topics&cluster=east&topic=orders");
  assert.equal((await page.$$(".list tr[data-reader]")).length, groups.length);
  assert.deepEqual(errors, []);
  enforce(metrics);
} finally {
  await browser.close();
}
