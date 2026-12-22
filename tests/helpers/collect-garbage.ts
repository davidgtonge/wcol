/** Which `WeakRef`s still reach something once everything nothing holds is collected. */
import v8 from "node:v8";
import vm from "node:vm";

/** What has just ended can outlast a few collections on a busy machine; a leak outlasts them all. */
const GIVE_UP_MS = 5_000;

export async function stillHeld<T extends WeakKey>(refs: readonly WeakRef<T>[]): Promise<number> {
  v8.setFlagsFromString("--expose-gc");
  const gc = vm.runInNewContext("gc") as () => void;
  const held = () => refs.filter((ref) => ref.deref() !== undefined).length;
  const giveUp = performance.now() + GIVE_UP_MS;
  do {
    // What a finished promise held can go only once its reactions have run.
    await new Promise((resolve) => setTimeout(resolve, 10));
    gc();
  } while (held() > 0 && performance.now() < giveUp);
  return held();
}
