# Releasing

Only the maintainer can release: pushing a tag and approving the `npm` environment both need the maintainer's rights.

## Versions

A release is a git tag `vMAJOR.MINOR.PATCH`, such as `v0.2.1`. The tag is the only place a version is written:

- The `wcol` command takes its version from the tag when the release workflow builds it (`WCOL_VERSION`, read in `rust/wcol/src/command/args.rs`). Built any other way, `wcol --version` says the package's version, or `development build` where that is the tree's `0.1.0`.
- The npm packages and the Python package get the tag's version as their workflows build them. `nodejs/package.json` and `python/pyproject.toml` say `0.0.0` in the tree.
- The crates in `rust/` and the root `package.json` say `0.1.0` and are never bumped. `scripts/crates.ts` gives those for crates.io the tag's version as they are packaged.

## Steps

1. Check that `main` is green, including `answers` and `low memory`.
2. Write the release's entry at the top of [docs/changelog.md](docs/changelog.md), which the site shows, and name the release in `RELEASE` of `site/pages.ts`. Both must be in the commit that you tag, as the site is built from it.
3. Tag the commit and push the tag:

   ```bash
   git tag v0.2.2 && git push origin v0.2.2
   ```

4. Four workflows start from the tag:
   - `release.yml` builds `wcol` for Linux (x86-64 and arm64), macOS (Apple silicon) and Windows (x86-64), attests the archives, and attaches them with their SHA-256 sums to a draft release. There is no draft unless every platform gives the same answers to ClickBench's queries on the 500k sample and the native host's tests pass on macOS.
   - `npm.yml` builds and tests `@wcol/node` and its add-on for each platform, then waits for approval of the `npm` environment before it publishes. Run again after a failure, it goes on from where it stopped. [A platform that is new](#a-new-platform-for-the-npm-package) has a step of its own before you approve.
   - `pypi.yml` builds and tests the wheels. It publishes nothing while the repository variable `PYPI_PUBLISH` is not `on`.
   - `codeql.yml` scans the code. It blocks nothing: read what it found before publishing.
5. Give the draft release on GitHub the changelog's entry as its notes, with what to download above it, and publish it.
6. Approve the `npm` environment on the `npm packages` run.
7. The site is published by hand, as it is in the release. `main`'s docs may already describe what the release does not have:

   ```bash
   gh workflow run pages.yml -f tag=v0.2.2
   ```

To build and test the packages of a tag again (`npm.yml` publishes only from a pushed tag; `pypi.yml` would publish if `PYPI_PUBLISH` were `on`):

```bash
gh workflow run npm.yml -f tag=v0.2.2
gh workflow run pypi.yml -f tag=v0.2.2
```

## A new platform for the npm package

npm takes a package's first version only from a person, not from a workflow. `@wcol/node` needs a package for each platform in `PLATFORMS` of `nodejs/platforms.js`, and is published after them. So a new one's package goes on npm before the pull request that adds it is merged, or the next release stops half way. These steps are for `linux-x64-musl`, `linux-arm64-musl` and `darwin-x64`, which the branch `node-platforms` adds.

1. Build and test every platform of the branch. This publishes nothing:

   ```bash
   gh workflow run npm.yml --ref node-platforms
   gh run list --workflow npm.yml --branch node-platforms --event workflow_dispatch
   ```

2. Once that run has passed, download the three packages from it, by its number in the list. Their version is `0.0.0`, which nobody gets by installing `@wcol/node`, as that asks for its own version:

   ```bash
   gh run download 12345678901 --pattern 'npm-linux-*-musl' --pattern npm-darwin-x64 --dir first
   ```

3. Publish them, signed in to npm as an owner of the `wcol` organisation:

   ```bash
   npm login
   for platform in linux-x64-musl linux-arm64-musl darwin-x64; do
     npm publish --access public "./first/npm-$platform/wcol-$platform-0.0.0.tgz"
   done
   ```

4. Merge the pull request.
5. At the next release, before you approve the `npm` environment, let the workflow publish them. Not sooner: npm drops a [trusted publisher](https://docs.npmjs.com/trusted-publishers) that has published nothing within two days. It asks for your second factor:

   ```bash
   for platform in linux-x64-musl linux-arm64-musl darwin-x64; do
     npx npm@11 trust github "@wcol/$platform" --file npm.yml --repo davidgtonge/wcol --env npm --allow-publish
   done
   npm logout
   ```

## The Rust crates

`wcol-datafusion` is built on thirteen more crates of this repository, and crates.io takes a crate only if all that it is built on are there too, optional ones included. So fourteen go up together, twelve of them since v0.3.0, and `wcol-delta` and `wcol-snappy` from the release after: `wcol-data`, `wcol-predicate`, `wcol-aggregate`, `wcol-snappy`, `wcol-parquet`, `wcol-exec`, `wcol-iceberg`, `wcol-delta`, `wcol-plan`, `wcol-host`, `wcol-remote`, `wcol`, `wcol-arrow` and `wcol-datafusion`.

- **Four are for others to use:** `wcol`, `wcol-arrow`, `wcol-datafusion` and `wcol-snappy`. The rest say that they are internal and promise nothing. Each one's page there is the `README.md` in its folder.
- **`wcol` needs another name there,** as `wcol` is another project's. `MAIN` in `scripts/crates.ts` is the only place that says it. The library is `wcol` whatever it is, so code says `use wcol::`.
- **All have the release's version,** and ask for exactly that version of each other. Cargo takes `0.3.1` for `0.3.0`, but not `0.4.0`. So a release that changes a public name of the four, or needs a new major version of DataFusion or of `arrow`, or a newer Rust, is a new minor version.
- **`crates.yml` packages them,** builds each from its package, and runs a query in a program built on the packages. It does so on a pull request that changes their manifests, and by hand.

To try it on your machine, in a checkout that you can throw away, as it changes `rust/`:

```bash
export RUSTUP_TOOLCHAIN=1.95.0
node scripts/crates.ts stage 0.3.0
(cd rust && cargo package --allow-dirty $(node ../scripts/crates.ts list))
scripts/crates-try.sh /tmp/try
```

### The first time

crates.io takes a crate's first version only with a token, not from a workflow.

1. Tag the release as above, then see `crates.yml` pass for it: `gh workflow run crates.yml --ref v0.3.0`.
2. Sign in to [crates.io](https://crates.io) with GitHub and verify your e-mail address there. Under Account Settings, API Tokens, make a token that expires in a week, may `publish-new` and `publish-update`, and is for the crates `wcol*`.
3. Publish from a checkout of the tag, in `bash`. crates.io takes five new crates at once and then one every ten minutes, so this takes over an hour. Stop it if it fails for another reason than that limit. Run again, it goes on from where it was:

   ```bash
   git worktree add --detach ../wcol-release v0.3.0 && cd ../wcol-release
   export RUSTUP_TOOLCHAIN=1.95.0
   node scripts/crates.ts stage 0.3.0
   cargo login
   cd rust
   while missing=$(node ../scripts/crates.ts unpublished 0.3.0) && [ -n "$missing" ]; do
     cargo publish --allow-dirty --no-verify $missing || sleep 600
   done
   cargo logout
   ```

4. Revoke the token on crates.io.
5. For each of the fourteen on crates.io, under Settings, Trusted Publishing, add GitHub: owner `davidgtonge`, repository `wcol`, workflow `crates.yml`, environment `crates-io`.
6. On GitHub, under Settings, Environments, make `crates-io`, with yourself as its required reviewer and only tags `v*` allowed. Do this before the next step: GitHub makes an environment that is not there, and nothing would wait for you.
7. Set the repository variable `CRATES_PUBLISH` to `on`.

A crate that one of the fourteen is built on later has to go there first in the same way, before the release that needs it: with a token, and then its trusted publisher.

If the first time went wrong, a crate can be deleted on its page under Settings for 72 hours, those built on others first.

### Each time after

```bash
gh workflow run crates.yml --ref v0.3.1
```

Then approve the `crates-io` environment on its run. Run again after a failure, it goes on from where it stopped. A version on crates.io can be yanked, but never replaced.

## After a release

- [docs/install.md](docs/install.md) downloads `releases/latest`, so it needs no change.
- [SECURITY.md](SECURITY.md#verify-a-download) says how anyone can verify an archive.
- [docs/ci.md](docs/ci.md#release-binaries) describes what the release workflow checks.
