# wcol-python

The native half of the `wcol` Python package, an extension module made with [PyO3](https://pyo3.rs).
It is a crate of its own because it links Python, which nothing else here needs. To query files from
Python, use the package: [python/README.md](../../python/README.md) says how. This crate is internal
to WCOL and is not published.

`python/wcol/__init__.py` is the only code that imports it.

## Where to start

- **`src/connection.rs`** has the tables, and runs queries of them one at a time.
- **`src/answer.rs`** gives an answer to another library as Arrow data, or as Python's values.
- **`src/values.rs`** says what each column type is in Python.
- **`src/failure.rs`** makes a failed query a Python exception.
- **`src/wait.rs`** waits without the GIL, and looks for Ctrl-C.

It is built on [`wcol`](../wcol), [`wcol-arrow`](../wcol-arrow), `wcol-host` and `wcol-data`. No
other crate uses it.

## Tests

Most are of the built package, in `python/tests/`. From the root of the repository, in a virtual
environment with `maturin` and what `python/tests/requirements.txt` names:

```sh
npm run test:python
```

`cargo test -p wcol-python --lib`, from `rust/`, runs the few that need no package. They link
Python, so its shared library has to be where the system looks for libraries.
