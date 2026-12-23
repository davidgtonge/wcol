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

/**
 * What a query has said and its reader has not read yet, and how to wake a reader that waits.
 * @typedef {{ events: any[][], wake?: () => void }} Inbox
 */

/**
 * The function a query calls with its events. Made here, out of sight of the query it is for:
 * the add-on holds it, and one that could reach the query would keep a forgotten one alive.
 * @param {Inbox} inbox
 */
const into = (inbox) => (/** @type {any[]} */ ...event) => {
  inbox.events.push(event);
  inbox.wake?.();
};

/**
 * The next event, once it is there. The process stays up while this waits, and an abort ends
 * the wait at once.
 * @param {Inbox} inbox
 * @param {AbortSignal | undefined} signal
 * @returns {Promise<any[]>}
 */
const arrival = (inbox, signal) =>
  new Promise((resolve, reject) => {
    const alive = setInterval(() => {}, 2 ** 30);
    const settle = (/** @type {() => void} */ how) => {
      clearInterval(alive);
      signal?.removeEventListener('abort', aborted);
      inbox.wake = undefined;
      how();
    };
    const aborted = () => settle(() => reject(signal?.reason));
    signal?.addEventListener('abort', aborted);
    inbox.wake = () => settle(() => resolve(/** @type {any[]} */ (inbox.events.shift())));
  });

/**
 * Run `request` (`Request` of `rust/wcol-nodejs/src/run.rs`), giving its events up to its end,
 * and throwing what it failed with. It starts with the first read, runs at most two batches
 * ahead, and stops when its reader does.
 * @param {object} request
 * @param {AbortSignal | undefined} signal
 */
export async function* events(request, signal) {
  signal?.throwIfAborted();
  /** @type {Inbox} */
  const inbox = { events: [] };
  const query = addon.start(JSON.stringify(request), into(inbox));
  try {
    for (;;) {
      // Before it waits: an abort that came while its reader was busy does not come again.
      signal?.throwIfAborted();
      const event = inbox.events.shift() ?? (await arrival(inbox, signal));
      switch (event[0]) {
        case 'ended':
          return;
        case 'failed':
          throw new WcolError(event[1], event[2]);
        case 'batch':
          addon.grant(query);
          yield event;
          break;
        case 'columns':
        case 'json':
          yield event;
          break;
        default:
          throw new WcolError('WCOL_BUG', event[0]);
      }
    }
  } finally {
    addon.stop(query);
    rest();
  }
}
