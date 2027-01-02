// Only the active request may update the graph, even if a transport ignores abort.
export class GraphPoller {
  #active;
  #timer;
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
      }, 1500);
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
      if (!request.signal.aborted) this.apply(snapshot);
    } catch (error) {
      if (!request.signal.aborted) this.fail(error);
    } finally {
      if (this.#active === request) this.#active = null;
    }
  }
}
