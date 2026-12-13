/** Instance-local handoff. Starting a read never grants permission to publish it. */
export class DirectoryAttemptBridge<T> {
  private attempt?: { key: string; controller: AbortController; result: Promise<T>; authorized: boolean; consumed: boolean };

  start(key: string, load: (signal: AbortSignal) => Promise<T>): void {
    this.discard();
    const controller = new AbortController();
    const result = Promise.resolve().then(() => {
      controller.signal.throwIfAborted();
      return load(controller.signal);
    });
    // A speculative failure must not become an unhandled rejection or fail login.
    void result.catch(() => {});
    this.attempt = { key, controller, result, authorized: false, consumed: false };
  }

  authorize(key: string): void {
    if (this.attempt?.key === key) this.attempt.authorized = true;
  }

  /** Consume once, including a failed result; explicit refresh starts a new read. */
  take(key: string): Promise<T> | undefined {
    const attempt = this.attempt;
    if (!attempt || attempt.key !== key || !attempt.authorized || attempt.consumed || attempt.controller.signal.aborted) return;
    attempt.consumed = true;
    return attempt.result.then(value => {
      if (this.attempt !== attempt || attempt.controller.signal.aborted) {
        throw new DOMException('Directory attempt superseded', 'AbortError');
      }
      return value;
    }, reason => {
      if (this.attempt !== attempt || attempt.controller.signal.aborted) {
        throw new DOMException('Directory attempt superseded', 'AbortError');
      }
      throw reason;
    });
  }

  discard(): void {
    this.attempt?.controller.abort();
    this.attempt = undefined;
  }
}
