import { readFileSync, readdirSync } from "node:fs";
import assert from "node:assert/strict";

const MiB = 1024 * 1024;
const round = (n) => Math.round(n * 100) / 100;

// The only tab in this container is the graph. Summed renderer RSS includes
// shared pages, excludes the browser and GPU processes, and is sampled.
function rendererMemory() {
  let kib = 0,
    dirty = 0;
  for (const pid of readdirSync("/proc").filter((p) => /^\d+$/.test(p))) {
    try {
      if (
        !readFileSync("/proc/" + pid + "/cmdline", "utf8").includes(
          "--type=renderer",
        )
      )
        continue;
      const status = readFileSync("/proc/" + pid + "/smaps_rollup", "utf8");
      dirty += Number(status.match(/Private_Dirty:\s+(\d+)/)?.[1] ?? 0);
      kib += Number(status.match(/Rss:\s+(\d+)/)?.[1] ?? 0);
    } catch (error) {
      if (error.code !== "ENOENT" && error.code !== "ESRCH") throw error;
    }
  }
  assert.ok(kib > 0, "No Chromium renderer found");
  assert.ok(dirty > 0, "Missing renderer private memory counters");
  return { rss: kib / 1024, dirty: dirty / 1024 };
}

export async function measure(page) {
  const client = await page.createCDPSession();
  await client.send("Performance.enable");
  // Count encoded response lengths without retaining another copy of each
  // poll in the DevTools response-body buffer during a long soak.
  await client.send("Network.enable", {
    maxTotalBufferSize: 1024,
    maxResourceBufferSize: 1024,
  });
  const gc = () => client.send("HeapProfiler.collectGarbage");
  async function stats() {
    const { metrics } = await client.send("Performance.getMetrics");
    return Object.fromEntries(metrics.map(({ name, value }) => [name, value]));
  }
  await gc();
  const first = await stats();
  const initial = rendererMemory();
  let bytes = 0,
    peakRss = initial.rss,
    peakDirty = initial.dirty,
    peakHeap = first.JSHeapUsedSize;
  client.on("Network.loadingFinished", (e) => {
    bytes += e.encodedDataLength;
  });
  // Keep live timing samples independent of the checkpoint collection cost.
  const gaps = [];
  const checkpoints = [];
  let nextCheck = 300;
  function checkpoint(current) {
    const sample = {
      seconds: round(current.Timestamp - first.Timestamp),
      privateDirtyMiB: round(rendererMemory().dirty),
      heapMiB: round(current.JSHeapUsedSize / MiB),
      nodes: current.Nodes,
    };
    checkpoints.push(sample);
    console.error("After collection", JSON.stringify(sample));
  }
  return {
    async sample() {
      const current = await stats();
      const mem = rendererMemory();
      if (current.Timestamp - first.Timestamp >= nextCheck) {
        await gc();
        checkpoint(await stats());
        nextCheck += 300;
      }
      peakRss = Math.max(peakRss, mem.rss);
      peakDirty = Math.max(peakDirty, mem.dirty);
      peakHeap = Math.max(peakHeap, current.JSHeapUsedSize);
      // Frame scheduling delay as seen from the active page, not network latency.
      gaps.push(
        await page.evaluate(
          () =>
            new Promise((resolve) => {
              const start = performance.now();
              requestAnimationFrame(() => resolve(performance.now() - start));
            }),
        ),
      );
    },
    async finish() {
      await gc();
      const last = await stats();
      await client.detach();
      const seconds = last.Timestamp - first.Timestamp;
      gaps.sort((a, b) => a - b);
      return {
        seconds: round(seconds),
        checkpoints,
        rendererPeakMiB: round(peakRss),
        rendererPrivateDirtyStartMiB: round(initial.dirty),
        rendererPrivateDirtyPeakMiB: round(peakDirty),
        rendererPrivateDirtyAfterGcMiB: round(rendererMemory().dirty),
        heapPeakMiB: round(peakHeap / MiB),
        heapAfterGcMiB: round(last.JSHeapUsedSize / MiB),
        heapGrowthMiB: round(
          (last.JSHeapUsedSize - first.JSHeapUsedSize) / MiB,
        ),
        domNodes: last.Nodes,
        nodeGrowth: last.Nodes - first.Nodes,
        mainThreadBusyPct: round(
          (100 * (last.TaskDuration - first.TaskDuration)) / seconds,
        ),
        wireKiBPerSec: round(bytes / 1024 / seconds),
        frameWaitP95Ms: round(gaps[Math.ceil(0.95 * gaps.length) - 1]),
      };
    },
  };
}

export function enforce(metrics) {
  const limits = {
    rendererPeakMiB: 256,
    rendererPrivateDirtyPeakMiB: 96,
    rendererPrivateDirtyAfterGcMiB: 50,
    heapPeakMiB: 64,
    heapAfterGcMiB: 32,
    heapGrowthMiB: 8,
    nodeGrowth: 1000,
    mainThreadBusyPct: 25,
    wireKiBPerSec: 100,
    frameWaitP95Ms: 100,
  };
  assert.ok(metrics.wireKiBPerSec > 0, "No live traffic measured");
  const exceeded = Object.entries(limits)
    .filter(
      ([key, max]) => !Number.isFinite(metrics[key]) || metrics[key] > max,
    )
    .map(([key, max]) => key + " exceeds " + max);
  assert.equal(exceeded.length, 0, exceeded.join(", "));
}
