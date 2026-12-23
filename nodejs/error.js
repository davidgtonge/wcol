/** Why a query failed: `code` says what kind of failure it is. */
export class WcolError extends Error {
  /**
   * @param {string} code
   * @param {string} message
   * @param {ErrorOptions} [options]
   */
  constructor(code, message, options) {
    super(message, options);
    this.name = 'WcolError';
    this.code = code;
  }
}
