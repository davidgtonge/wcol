/**
 * Why a query failed: `code` says what kind of failure it is.
 *
 * It has the name of the runtime's `WcolError` (`src/runtime/error-class.ts`) and is not that one:
 * this is what `@wcol/node` has published, and programs tell failures apart by its `code`. Four of
 * the codes are the runtime's four classes as the add-on spells them (`code` of
 * `rust/wcol/src/package.rs`); the other two are of this package alone.
 */
export class WcolError extends Error {
  /**
   * @param {import('./index.d.ts').WcolError['code']} code
   * @param {string} message
   * @param {ErrorOptions} [options]
   */
  constructor(code, message, options) {
    super(message, options);
    this.name = 'WcolError';
    this.code = code;
  }
}
