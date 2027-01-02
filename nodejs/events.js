import { setImmediate } from 'node:timers/promises';
import { WcolError } from './error.js';
import { addon } from './native.js';

/**
 * Give the system back what queries have freed, once none has ended for a second. The allocator
 * keeps it until then, hundreds of MiB of it: without it a short query takes twice as long.
 */
const rest = () => {
  clearTimeout(resting);
  resting = setTimeout(() => addon.giveBack(() => {}), 1000).unref();
};
/** @type {NodeJS.Timeout | undefined} */
let resting;

/** @import { Answered, Event } from './native.js' */

/**
 * What a query has said and its reader has not read yet, how to wake a reader that waits, and
 * what to call once the query has said its last.
 * @typedef {{ events: Event[], wake?: () => void, end: () => void }} Inbox
 */

/**
 * The function a query calls with its events. Made here, out of sight of the query it is for:
 * the add-on holds it, and one that could reach the query would keep a forgotten one alive.
 * @param {Inbox} inbox
 */
const into = (inbox) => (/** @type {Event} */ ...event) => {
  inbox.events.push(event);
  inbox.wake?.();
  inbox.wake = undefined;
  if (event[0] === 'ended' || event[0] === 'failed') inbox.end();
};

/**
 * Wait until what `listen` is given is called. The process stays up while this waits, and an
 * abort ends the wait at once.
 * @param {AbortSignal | undefined} signal
 * @param {(wake: () => void) => void} listen
 * @returns {Promise<void>}
 */
const wait = (signal, listen) =>
  new Promise((resolve, reject) => {
    const alive = setInterval(() => {}, 2 ** 30);
    const settle = (/** @type {() => void} */ how) => {
      clearInterval(alive);
      signal?.removeEventListener('abort', aborted);
      how();
    };
    const aborted = () => settle(() => reject(signal?.reason));
    signal?.addEventListener('abort', aborted);
    listen(() => settle(resolve));
  });

/**
 * One turn of the event loop, for timers, sockets and an abort. Without one between two batches they
 * would wait for the answer's end: the query makes a batch while the last is read, and Node.js calls
 * the add-on's function again and again while there is more to call it with.
 */
const turn = async (/** @type {AbortSignal | undefined} */ signal) => {
  await setImmediate();
  signal?.throwIfAborted();
};

/** Tables, and the queries that read them, so many at a time. */
export class Connection {
  #native;
  /** The most queries that run at once. */
  #places;
  /** How many have a place now. */
  #running = 0;
  /**
   * The queries that wait for one, in order, and those of them that were aborted since.
   * @type {{ signal: AbortSignal | undefined, wake: () => void }[]}
   */
  #waiting = [];
  /** Called once none has a place: `close` waits for it. */
  #idle = () => {};
  /** @type {Promise<void> | undefined} */
  #closed;

  /**
   * @param {unknown[]} tables each a `Named` of `rust/wcol/src/package.rs`
   * @param {boolean} remote whether their files may be in S3 and at URLs
   * @param {number} places the most queries that run at once
   */
  constructor(tables, remote, places) {
    this.#native = addon.connect(JSON.stringify(tables), JSON.stringify(remote));
    this.#places = places;
  }

  /**
   * Take a place, after those who wait for one.
   * @param {AbortSignal | undefined} signal
   */
  async #enter(signal) {
    if (this.#running < this.#places) {
      this.#running++;
      return;
    }
    await wait(signal, (wake) => this.#waiting.push({ signal, wake }));
  }

  /** Give a place back, to the first who still waits. */
  #leave() {
    for (let next = this.#waiting.shift(); next; next = this.#waiting.shift()) {
      if (next.signal?.aborted) continue;
      next.wake();
      return;
    }
    this.#running--;
    if (this.#running === 0) this.#idle();
  }

  /**
   * Run `request` (`Request` of `rust/wcol-nodejs/src/run.rs`), giving its events up to its end,
   * and throwing what it failed with. The first read takes its place in the queue. It runs at
   * most two batches ahead, and stops when its reader does.
   * @param {object} request
   * @param {AbortSignal | undefined} signal
   * @returns {AsyncGenerator<Answered, void, void>}
   */
  async *events(request, signal) {
    signal?.throwIfAborted();
    if (this.#closed) throw new WcolError('WCOL_CLOSED', 'The connection is closed.');
    /** @type {Inbox} */
    const inbox = { events: [], end: () => this.#leave() };
    await this.#enter(signal);
    let query;
    try {
      query = addon.start(this.#native, JSON.stringify(request), into(inbox));
    } catch (cause) {
      this.#leave();
      throw cause;
    }
    let batches = 0;
    try {
      for (;;) {
        // Before it waits: an abort that came while its reader was busy does not come again.
        signal?.throwIfAborted();
        if (inbox.events.length === 0) {
          await wait(signal, (wake) => {
            inbox.wake = wake;
          });
        }
        const event = inbox.events.shift();
        if (event === undefined) throw new WcolError('WCOL_BUG', 'a reader woke for no event');
        switch (event[0]) {
          case 'ended':
            return;
          case 'failed':
            throw new WcolError(event[1], event[2]);
          case 'batch': {
            const batch = addon.take(query);
            // The first needs none: after it an answer of one batch only waits for its end.
            if (batches++ > 0) await turn(signal);
            yield ['batch', ...batch];
            break;
          }
          case 'columns':
            yield event;
            break;
          default:
            // The one place that asks what the add-on said: past it an event is what its type says.
            throw new WcolError('WCOL_BUG', String(/** @type {unknown[]} */ (event)[0]));
        }
      }
    } finally {
      addon.stop(query);
      rest();
    }
  }

  /** Take no more queries, and close the files once those that were read so far have ended. */
  close() {
    this.#closed ??= wait(undefined, (wake) => {
      if (this.#running === 0) wake();
      else this.#idle = wake;
    }).then(() => addon.close(this.#native));
    return this.#closed;
  }
}
