# Having the disk begin early, so a write waits less for it

> **Rejected** · earlier: [PR #346](https://github.com/davidgtonge/wcol/pull/346), which added the wait

## Hypothesis

Under a cgroup's memory limit, `file_at::keep_pace` waits for the disk (`sync_data`) once an eighth of the limit is pages the disk has yet to take. Without it v0.2.1 was killed on Q32 at 512 MB and 1 GB. A run that writes large tables can spend most of its wall time in that wait. If the kernel were told to begin on a file's pages at a sixteenth of the limit, without waiting (`sync_file_range` with `SYNC_FILE_RANGE_WRITE`), the wait at an eighth should be rare.

## What was tried & results

Four queries that write large tables, one after another in one cgroup of 2 GiB with a budget of 1.5 GiB, at four threads, on the bench box: ext4 over two mirrored NVMe disks, which other work shares. The variants took turns within each round. Times are the median wall time of all four queries.

| Rounds | As it is | Begin at a sixteenth | Rounds the change won |
|--:|--:|--:|--:|
| 4 | 15.5 s | 18.6 s | 0 |
| 5 | 13.7 s | 12.6 s | 4 |
| 8 | 13.6 s | 17.6 s | 0 |

- **The call waits too.** `sync_data` was never called with the lower mark, but `sync_file_range` itself blocked: 27 s over all threads in the median round of the last run, against 14 s in `sync_data` as it is. Why was not traced.
- **More reaches the disk**, about 1,300 MB against 1,100. Probably some of it is temporary tables that would have been deleted before the disk took them.
- **Waiting only for writes already begun**, in place of `sync_data` and with the lower mark, won 6 of 13 rounds.
- **No wait at all** took 1 to 4 s less of about 14. So the disk's own rate is most of the time, and little is left to win.

## Decision

Rejected. `keep_pace` stays as it is. Whether the lower mark also prevents the kill was not tested, as it is no faster.
