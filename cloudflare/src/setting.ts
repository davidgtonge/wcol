/** How both Workers read a numeric `WCOL_*` setting. Pure: no I/O. */
import { WcolError } from "../../src/runtime/error-class.ts";

/**
 * `env`'s setting `name`: unset or blank takes the default, and anything else must be a whole
 * number of at least `least`, or the request fails naming the variable.
 */
export function wholeSetting<Name extends string>(
  env: { readonly [name in Name]?: string },
  name: Name,
  fallback: number,
  least: number,
): number {
  const raw = env[name]?.trim();
  if (!raw) return fallback;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < least) {
    throw new WcolError("bug", `${name} must be a whole number of at least ${least}, not ${JSON.stringify(env[name])}`);
  }
  return value;
}
