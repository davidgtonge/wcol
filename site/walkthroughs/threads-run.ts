/**
 * A run on four threads, for the page on them: what each thread did, in microseconds from the
 * run's start. It was recorded on a Ryzen 5 3600 with the branch `record-threads`, as
 * `scripts/thread-run.ts` there says: of nine runs in a row, the one that took the middle time.
 */

import type { ThreadRun } from "./threads.ts";

export const THREAD_RUN: ThreadRun = {
  sql: "SELECT UserID, COUNT(*) AS n\nFROM hits\nGROUP BY UserID\nORDER BY n DESC\nLIMIT 5",
  memory: 64 * 1024 * 1024,
  turns: [
    { thread: 1, task: "Scan 1", from: 97, to: 1324, stop: "file" },
    { thread: 2, task: "Scan 2", from: 190, to: 1415, stop: "file" },
    { thread: 4, task: "Scan 3", from: 197, to: 1402, stop: "file" },
    { thread: 3, task: "Scan 4", from: 206, to: 1639, stop: "done" },
    { thread: 1, task: "Reducer 1", from: 1325, to: 1467, stop: "input" },
    { thread: 4, task: "Reducer 2", from: 1403, to: 1524, stop: "input" },
    { thread: 2, task: "Reducer 3", from: 1416, to: 1540, stop: "input" },
    { thread: 1, task: "Reducer 4", from: 1468, to: 1586, stop: "input" },
    { thread: 4, task: "Finaliser", from: 1529, to: 1675, stop: "input" },
    { thread: 2, task: "Scan 1", from: 1563, to: 3876, stop: "room" },
    { thread: 1, task: "Reducer 1", from: 1623, to: 1633, stop: "input" },
    { thread: 1, task: "Reducer 2", from: 1633, to: 1636, stop: "input" },
    { thread: 1, task: "Reducer 3", from: 1637, to: 1641, stop: "input" },
    { thread: 3, task: "Reducer 4", from: 1640, to: 1645, stop: "input" },
    { thread: 1, task: "Scan 2", from: 1753, to: 3389, stop: "done" },
    { thread: 3, task: "Scan 3", from: 1862, to: 4011, stop: "done" },
    { thread: 4, task: "Reducer 1", from: 3376, to: 3464, stop: "input" },
    { thread: 1, task: "Reducer 2", from: 3390, to: 3467, stop: "input" },
    { thread: 4, task: "Reducer 3", from: 3465, to: 3547, stop: "input" },
    { thread: 1, task: "Reducer 4", from: 3468, to: 3537, stop: "input" },
    { thread: 1, task: "Reducer 1", from: 3648, to: 3925, stop: "input" },
    { thread: 4, task: "Reducer 2", from: 3713, to: 4089, stop: "input" },
    { thread: 2, task: "Reducer 3", from: 3877, to: 4315, stop: "done" },
    { thread: 1, task: "Reducer 4", from: 3925, to: 4281, stop: "done" },
    { thread: 3, task: "Reducer 1", from: 4011, to: 4185, stop: "done" },
    { thread: 4, task: "Scan 1", from: 4090, to: 4114, stop: "done" },
    { thread: 4, task: "Reducer 2", from: 4114, to: 4183, stop: "done" },
    { thread: 4, task: "Finaliser", from: 4183, to: 4192, stop: "input" },
    { thread: 1, task: "Finaliser", from: 4282, to: 4285, stop: "input" },
    { thread: 4, task: "Finaliser", from: 4313, to: 4349, stop: "done" },
  ],
  reads: [
    { task: "Scan 1", from: 1347, to: 1547 },
    { task: "Scan 1", from: 1558, to: 1669 },
    { task: "Scan 2", from: 1670, to: 1747 },
    { task: "Scan 3", from: 1749, to: 1852 },
    { task: "Scan 2", from: 1854, to: 1863 },
  ],
};
