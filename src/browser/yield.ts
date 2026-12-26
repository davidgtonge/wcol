/**
 * A yield to the event loop that is not clamped: `setTimeout` waits 4 ms once nested, and
 * the tasks yield every few steps. A message to ourselves is a fresh task with no delay.
 */
export function messageYield(): () => Promise<void> {
  const channel = new MessageChannel();
  const waiting: (() => void)[] = [];
  channel.port1.onmessage = () => waiting.shift()?.();
  return () =>
    new Promise((resolve) => {
      waiting.push(resolve);
      channel.port2.postMessage(null);
    });
}
