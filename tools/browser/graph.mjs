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
  await page.waitForSelector(".topic-group");
  const checkTopic = async () => {
    assert.equal((await page.$$(".topic-queue")).length, 1);
    assert.equal(
      (await page.$$(".group-pin:not([hidden])")).length,
      groups.length,
    );
    assert.equal(
      await page.$eval("#partition-filter", (el) => el.hidden),
      true,
    );
    assert.equal((await page.$$("#inspector [data-partitions]")).length, 0);
    assert.deepEqual(
      await page.$$eval(".topic-group strong span", (els) =>
        els.map((el) => el.textContent).sort(),
      ),
      [...groups].sort(),
    );
  };
  await checkTopic();
  await page.hover(".topic-group");
  assert.equal((await page.$$(".group-pin.traced")).length, 1);
  await page.select("#tail", "1000");
  await page.waitForSelector(".group-pin.clipped");
  await page.select("#tail", "0");
  await page.waitForSelector(".group-pin.clipped", { hidden: true });
  await page.click("#consumer-picker summary");
  await page.waitForSelector("#consumer-options .consumer-option");
  await page.evaluate(() =>
    [...document.querySelectorAll("#consumer-options .consumer-option")]
      .find((button) => button.querySelector("b").textContent === "audit")
      .click(),
  );
  await waitForText("#inspector h3", "Kafka consumer group");
  let step = 100;
  async function benchmark(view) {
    const meter = await measure(page);
    const start = performance.now();
    let next = start;
    const first = step;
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
          view,
          updates: step - first,
          ...metrics,
        },
        null,
        2,
      ),
    );

    enforce(metrics);
  }
  await page.mouse.move(0, 0);
  await poll(step++);
  await sleep(2100);
  const mark = await page.waitForSelector(".group-pin.traced");
  const prior = await mark.evaluate((el) => [el.title, el.style.top]);
  await poll(step++);
  await page.waitForFunction(
    (el, [label, top]) =>
      el.isConnected && el.title !== label && el.style.top !== top,
    {},
    mark,
    prior,
  );
  await benchmark("topic");
  await checkTopic();
  const group = await page.waitForSelector('.topic-group[aria-pressed="true"]');
  const groupHome = await group.evaluate((el) => el.style.transform);
  await group.focus();
  await page.keyboard.press("ArrowDown");
  assert.notEqual(await group.evaluate((el) => el.style.transform), groupHome);
  await page.click('[data-action="reset"]');
  assert.equal(await group.evaluate((el) => el.style.transform), groupHome);
  await group.click();
  await page.select("#window-size", "100");
  await page.waitForSelector('#markers .marker[aria-pressed="true"]');
  await sleep(1800);
  const initial = await currentOffset();
  const firstMarker = await markerPosition();
  await benchmark("history");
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
} finally {
  await browser.close();
}
