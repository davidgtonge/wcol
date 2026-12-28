# A plug-in for DataFusion's Python package

> **Rejected** (until DataFusion lets a plug-in decline a query, or someone needs it who cannot leave their session)

## Hypothesis

[The accelerator](../../datafusion.md) makes DataFusion faster for programs in Rust. A Python package could do the same for a session of the `datafusion` package, in one line, on the same core.

## What was tried & results

A probe did it, against the released `datafusion` 56.0.0:

```python
ctx = SessionContext().with_extensions(wcol_datafusion.Accelerator())
```

It gave the right answers and sped up long queries, but every query paid for it, and the `wcol` package by itself was faster.

All 43 queries of ClickBench ran over 10 million rows in one file, with 4 threads asked of each. These are medians of 5 rounds that took turns. **All figures here are from one loaded machine**, a Ryzen 5 3600 with a load of 7 to 10 from other work, so small differences mean nothing. "Loses" is more than 5% slower than DataFusion as it is installed, and "times faster" is the geometric mean.

| | Times faster, wall | Loses, wall | All 43, wall | Times faster, CPU | Loses, CPU | All 43, CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| DataFusion | 1.00 | | 11.5 s | 1.00 | | 40.6 s |
| A plug-in that does nothing | 0.85 | 20 | 11.9 s | 0.89 | 15 | 41.3 s |
| The accelerator as a plug-in | 1.29 | 13 | 6.7 s | 1.21 | 16 | 24.2 s |
| The `wcol` package | 2.11 | 0 | 5.1 s | 1.57 | 6 | 20.5 s |

The plug-in took 27 queries, 1.82 times faster together. The 16 that it left ran at 0.72 of DataFusion's speed. Against the better of DataFusion with filters pushed down and without, it was 1.22 times faster and the package 2.01.

The plug-in's library is 99 MB, or 32 MB compressed, as it needs a second copy of DataFusion. The `wcol` wheel is 4.4 MB. DataFusion refuses a plug-in built for another of its major versions, of which there were four in 2026.

Rows differed only where they may: ties, or the last digits of an average.

### Where the time goes

Plans cross between the two libraries as bytes. The logical plan is encoded on its way to the plug-in, and again on its way back to DataFusion's planner. The physical plan comes back the same way.

| Planning, median | ms |
| --- | ---: |
| DataFusion alone | 1.0 to 1.2 |
| Added by a plug-in that does nothing | 4.8 |
| Added by the accelerator, for a query it takes | 10.8 |
| Added by the accelerator, for a query it leaves | 8.7 |

Of the accelerator's own part, about 2.7 ms is a third crossing, for the plan DataFusion would run if WCOL refused. That could wait for a refusal. Nothing on our side can lower the 4.8.

### What does not cross

- **The memory pool and the object stores.** The plug-in sees a session without limits. `SHOW datafusion.runtime.memory_limit` tells the limit, but WCOL's memory would not count towards it.
- **Most of `EXPLAIN VERBOSE`:** the first logical plan alone is left, with any plug-in.
- **Perhaps the filter of a top-10.** Q24 and Q26 went from 55 ms to about 128 with the plug-in that does nothing. We suspect that the filter which the first rows found pass to the scan is lost, and did not check.
- **Which function it is.** Functions cross by name. A user who registers one called `character_length` then gets it for `length()` too, with a plug-in that does nothing. DataFusion alone still runs its own.

### Whether a function is DataFusion's own

The accelerator may only take `count` if it is DataFusion's, and a name does not prove that. A test exists:

1. DataFusion calls the plug-in's `LogicalExtensionCodec` for each function of a plan as it encodes it, `try_encode_udaf` or `try_encode_udf`, with the function itself.
2. The plug-in gives that back to Python with `AggregateUDF.from_pycapsule`, which finds the original, as it is DataFusion's own object.
3. It makes a small plan that calls the function, and the same plan with the function of a new session. `==` of the two `LogicalPlan`s compares the functions by their Rust type.
4. If they are equal, the codec writes a mark. The plug-in's side reads it as its own copy of the function, and DataFusion's side as the original.

It takes 40 to 75 µs for each function. It was right in all of 14 cases, such as `count` replaced before a query, after one, and after the `DataFrame` was made, or Spark's functions turned on. One of a third compiled library was not tried.

### To build the probe again

- A `cdylib` with `pyo3`, `wcol-datafusion`, `datafusion-ffi` and `datafusion-python-util`, all of one DataFusion major version. DataFusion's own `datafusion-ffi-query-planner-example` is the pattern.
- A class with `__datafusion_session_components__`, which gives a logical and a physical codec, and `__datafusion_session_planner__`, which gives `Accelerator::around` the planner it is handed.
- The codecs pass the accelerator's table and `WcolExec` by a key into a map on our side, which should belong to the extension and be bounded.
- Each library has a Tokio runtime of its own, so ours is entered whenever the accelerator is polled.
- What step 3 compares with is made as the plug-in is installed. A query cannot run inside the planner.

## Decision

Not built. [`from_arrow`](../../python.md#use-it-beside-datafusion) takes a WCOL answer into a DataFusion session with no plug-in, and the user chooses the queries.

Two things would change this:

- DataFusion lets a planner decline a query, so that one left to it is not encoded four times.
- Someone cannot leave their DataFusion session, and runs heavy queries alone.
