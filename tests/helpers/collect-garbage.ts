/** Which `WeakRef`s still reach something once everything nothing holds is collected. */
import v8 from "node:v8";
import vm from "node:vm";

export async function stillHeld<T extends WeakKey>(refs: readonly WeakRef<T>[]): Promise<number> {
  v8.setFlagsFromString("--expose-gc");
  const gc = vm.runInNewContext("gc") as () => void;
  // A pass can free what a finished promise held only once its reactions have run.
  for (let pass = 0; pass < 3; pass++) {
    await new Promise((resolve) => setTimeout(resolve, 10));
    gc();
  }
  return refs.filter((ref) => ref.deref() !== undefined).length;
}
