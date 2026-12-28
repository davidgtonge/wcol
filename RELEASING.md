# Releasing

Only the maintainer can release: pushing a tag and approving the `npm` environment both need the maintainer's rights.

## Versions

A release is a git tag `vMAJOR.MINOR.PATCH`, such as `v0.2.1`. The tag is the only place a version is written:

- The `wcol` command takes its version from the tag when the release workflow builds it (`WCOL_VERSION`, read in `rust/wcol/src/command/args.rs`). Built any other way, `wcol --version` says the package's version, or `development build` where that is the tree's `0.1.0`.
- The npm packages and the Python package get the tag's version as their workflows build them. `nodejs/package.json` and `python/pyproject.toml` say `0.0.0` in the tree.
- The crates in `rust/` and the root `package.json` say `0.1.0` and are never bumped. None of them is published under that number.

## Steps

1. Check that `main` is green, including `answers` and `low memory`.
2. Tag the commit and push the tag:

   ```bash
   git tag v0.2.2 && git push origin v0.2.2
   ```

3. Four workflows start from the tag:
   - `release.yml` builds `wcol` for Linux (x86-64 and arm64), macOS (Apple silicon) and Windows (x86-64), attests the archives, and attaches them with their SHA-256 sums to a draft release. There is no draft unless every platform gives the same answers to ClickBench's queries on the 500k sample and the native host's tests pass on macOS.
   - `npm.yml` builds and tests `@wcol/node` and its add-on for each platform, then waits for approval of the `npm` environment before it publishes. Run again after a failure, it goes on from where it stopped.
   - `pypi.yml` builds and tests the wheels. It publishes nothing while the repository variable `PYPI_PUBLISH` is not `on`.
   - `codeql.yml` scans the code. It blocks nothing: read what it found before publishing.
4. Write the draft release's notes on GitHub and publish it. The notes are the change log: there is no `CHANGELOG` file, and past releases are at [github.com/davidgtonge/wcol/releases](https://github.com/davidgtonge/wcol/releases).
5. Approve the `npm` environment on the `npm packages` run.
6. The site is published by hand, as it is in the release. `main`'s docs may already describe what the release does not have:

   ```bash
   gh workflow run pages.yml -f tag=v0.2.2
   ```

To build and test the packages of a tag again (`npm.yml` publishes only from a pushed tag; `pypi.yml` would publish if `PYPI_PUBLISH` were `on`):

```bash
gh workflow run npm.yml -f tag=v0.2.2
gh workflow run pypi.yml -f tag=v0.2.2
```

## After a release

- [docs/install.md](docs/install.md) downloads `releases/latest`, so it needs no change.
- [SECURITY.md](SECURITY.md#verify-a-download) says how anyone can verify an archive.
- [docs/ci.md](docs/ci.md#release-binaries) describes what the release workflow checks.
