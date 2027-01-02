// Only the active request may update the graph, even if a transport ignores abort.
export class GraphPoller {
  #active;
  #timer;
  #interval = 1500;
  live = false;
  constructor({ fetch, apply, fail, canRefresh }) {
    this.fetch = fetch;
    this.apply = apply;
    this.fail = fail;
    this.canRefresh = canRefresh;
  }
  setLive(on) {
    this.live = on;
    clearInterval(this.#timer);
    if (on)
      this.#timer = setInterval(() => {
        if (this.canRefresh()) this.load();
      }, this.#interval);
    else this.cancel();
  }
  cancel() {
    this.#active?.abort();
    this.#active = null;
  }
  async load(reset = false) {
    if (this.#active && !reset) return;
    this.cancel();
    const request = new AbortController();
    this.#active = request;
    try {
      const snapshot = await this.fetch(
        AbortSignal.any([request.signal, AbortSignal.timeout(8000)]),
      );
      if (request.signal.aborted) return;
      this.apply(snapshot);
      // Group cursors are sent even on a delta poll. For large topics match
      // the fastest broker collection interval instead of repeating the vector.
      const interval =
        snapshot?.format === "Kafka" &&
        snapshot.partition == null &&
        snapshot.partition_ids.length * (1 + snapshot.consumers.length) > 1500
          ? 5000
          : 1500;
      if (interval !== this.#interval) {
        this.#interval = interval;
        if (this.live) this.setLive(true);
      }
    } catch (error) {
      if (!request.signal.aborted) this.fail(error);
    } finally {
      if (this.#active === request) this.#active = null;
    }
  }
}
