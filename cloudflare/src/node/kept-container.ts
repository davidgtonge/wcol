/**
 * The container of a reducer object, kept between the reducers that run in it. Once a reducer
 * has ended, its process replaces itself (`POST /restart`), so that neither its memory nor a late
 * request of it reaches the next one, and the container waits for that one until it has been idle
 * for the deployment's time (`WCOL_CONTAINER_IDLE_SECONDS`). Nothing keeps the object itself
 * awake meanwhile: what it must know of its container is stored.
 */
import { WcolError } from "../../../src/runtime/error-class.ts";
import { raceTimeout } from "../timeout.ts";
import type { ContainerInstance } from "./containers.ts";

const REDUCER_PORT = 8080;
/** The `images` entry in `wrangler.node.toml`. */
const REDUCER_IMAGE = "reducer";
/** How long a container outlives an object that went away with a reducer in it. */
const BACKSTOP_IDLE_MS = 30_000;
/** A container whose process has not come back by then is stopped. */
const RESTART_TIMEOUT_MS = 2_000;
const RESTART_POLL_MS = 10;
const CALL_TIMEOUT_MS = 1_000;

/** What is stored of the running container. `idle`: no reducer has it. */
type ContainerRow = { readonly instance: ContainerInstance; readonly idle: boolean };
const CONTAINER_KEY = "container";

export class KeptContainer {
  /** Settles once the last reducer's process is replaced, or its container stopped. */
  private freed: Promise<void> = Promise.resolve();

  constructor(private readonly ctx: DurableObjectState) {}

  private get container(): Container {
    const { container } = this.ctx;
    if (!container) throw new WcolError("bug", "WcolReducer has no container: check the containers entry in wrangler.node.toml");
    return container;
  }

  get running(): boolean {
    return this.container.running;
  }

  fetch(path: string, init?: RequestInit): Promise<Response> {
    return this.container.getTcpPort(REDUCER_PORT).fetch(`http://reducer${path}`, init);
  }

  /**
   * Take the container for a reducer on `instance`: whether one waits for it. If not, none runs,
   * and `start` is next. `still` throws if that reducer has ended meanwhile.
   */
  async take(instance: ContainerInstance, still: () => void): Promise<boolean> {
    await this.freed;
    still();
    if (!this.running) return false;
    const row = await this.row();
    const waits = row?.idle === true && row.instance === instance && (await this.status()) === "idle";
    still();
    if (waits) {
      await this.hold(instance);
      still();
      return true;
    }
    await this.container.destroy();
    still();
    return false;
  }

  /** Start a fresh container; `exited` hears of one that fails. */
  start(instance: ContainerInstance, exited: (error: unknown) => void): Promise<void> {
    const { container } = this;
    const image = container.images[REDUCER_IMAGE];
    if (!image) throw new WcolError("bug", `no container image named ${REDUCER_IMAGE}`);
    container.start({ image, instance, enableInternet: false });
    // Not for `waitUntil`: it settles with the container, which outlives its reducer.
    container.monitor().catch(exited);
    return this.hold(instance);
  }

  private async hold(instance: ContainerInstance): Promise<void> {
    await this.store({ instance, idle: false });
    await this.container.setInactivityTimeout(BACKSTOP_IDLE_MS);
  }

  /** The container's reducer has ended: make it ready for another that comes within `idleMs`, or stop it if that is 0. */
  release(idleMs: number): Promise<void> {
    this.freed = this.freed.then(() => this.free(idleMs)).catch((error: unknown) => {
      console.warn(JSON.stringify({ event: "container_not_freed", error: String(error) }));
    });
    this.ctx.waitUntil(this.freed);
    return this.freed;
  }

  private async free(idleMs: number): Promise<void> {
    if (!this.running) return;
    const row = await this.row();
    if (row?.idle) return;
    if (idleMs === 0 || !row || !(await this.replaceProcess())) return this.stop();
    await this.store({ ...row, idle: true });
    // The object's alarm ends the wait: this is for one that does not come.
    await this.container.setInactivityTimeout(idleMs + BACKSTOP_IDLE_MS);
  }

  /** Whether the container runs with no reducer in it, as far as this object or one before it stored. */
  async waiting(): Promise<boolean> {
    return this.running && (await this.row())?.idle === true;
  }

  async stop(): Promise<void> {
    if (this.running) await this.container.destroy().catch(() => undefined);
  }

  /** Whether a fresh process answers in the container. The old one goes whatever it says it is doing. */
  private async replaceProcess(): Promise<boolean> {
    const deadline = Date.now() + RESTART_TIMEOUT_MS;
    await this.call("POST", "/restart");
    while (this.running && Date.now() < deadline) {
      const status = await this.status();
      if (status === "idle") return true;
      // Any other answer is the old process's; no answer is one on its way up.
      if (status !== undefined) await this.call("POST", "/restart");
      await new Promise((resolve) => setTimeout(resolve, RESTART_POLL_MS));
    }
    return false;
  }

  private status(): Promise<string | undefined> {
    return this.call("GET", "/status");
  }

  /** The process's short answer, or undefined when there is none, as there never is to `/restart`. */
  private async call(method: "GET" | "POST", path: string): Promise<string | undefined> {
    const answer = await raceTimeout(
      this.fetch(path, { method }).then((response) => response.text()),
      CALL_TIMEOUT_MS,
    );
    return answer.kind === "ok" ? answer.value : undefined;
  }

  private async row(): Promise<ContainerRow | undefined> {
    // Only `store` writes it.
    return (await this.ctx.storage.get(CONTAINER_KEY)) as ContainerRow | undefined;
  }

  /** `allowUnconfirmed`: no reply of the object waits for the write, as with a node's alarm (`WcolNode.rearm`). */
  private async store(row: ContainerRow): Promise<void> {
    await this.ctx.storage.put(CONTAINER_KEY, row, { allowUnconfirmed: true });
  }
}
