# Install

WCOL is one program. There is no server to run and nothing to set up. On Linux, this fetches it with a 60 MB sample file, and runs a query:

```sh
curl -L https://github.com/davidgtonge/wcol/releases/latest/download/wcol-linux-$(uname -m).tar.gz |
  tar xz
curl -LO https://github.com/davidgtonge/wcol/raw/main/data/hits_subset_500k.parquet
wcol-linux-$(uname -m)/wcol hits_subset_500k.parquet \
  "SELECT RegionID, COUNT(*) AS n FROM hits GROUP BY RegionID ORDER BY n DESC LIMIT 5"
```

It prints the five regions with the most page views as JSON, and then the time it took. If you see both, it works.

The other pages call the program `wcol`. To do the same, put it in a folder on your path:

```sh
sudo install wcol-linux-$(uname -m)/wcol /usr/local/bin/
```

Next, see what [the command](command.md) can do, or go straight to [queries](queries.md).

## Mac

For a Mac with Apple silicon:

```sh
curl -L https://github.com/davidgtonge/wcol/releases/latest/download/wcol-macos-aarch64.tar.gz |
  tar xz
curl -LO https://github.com/davidgtonge/wcol/raw/main/data/hits_subset_500k.parquet
wcol-macos-aarch64/wcol hits_subset_500k.parquet "SELECT COUNT(*) FROM hits"
```

macOS blocks the program if you downloaded it with a browser, because Apple has not checked it. Tell macOS to allow it:

```sh
xattr -d com.apple.quarantine wcol-macos-aarch64/wcol
```

To put it on your path:

```sh
sudo mkdir -p /usr/local/bin
sudo install wcol-macos-aarch64/wcol /usr/local/bin/
```

## Windows

In PowerShell, on 64-bit Windows:

```powershell
curl.exe -LO https://github.com/davidgtonge/wcol/releases/latest/download/wcol-windows-x86_64.zip
tar -xf wcol-windows-x86_64.zip
curl.exe -LO https://github.com/davidgtonge/wcol/raw/main/data/hits_subset_500k.parquet
.\wcol-windows-x86_64\wcol.exe hits_subset_500k.parquet "SELECT COUNT(*) FROM hits"
```

The examples in these pages are for a Unix shell. The queries are the same on Windows, but the quoting of longer commands may differ.

## Node.js

With Node.js 22.12 or newer, on 64-bit Linux (Alpine too), Windows or macOS:

```sh
npm install @wcol/node
```

Your program then runs queries in its own process. [The package's page](https://github.com/davidgtonge/wcol/blob/main/nodejs/README.md) shows how. It has the command too:

```sh
npx @wcol/node hits_subset_500k.parquet "SELECT COUNT(*) FROM hits"
```

## Python

The Python package is not on PyPI yet. [Python](python.md) shows how to build it and what it does.

## Which machines it runs on

| Download | Needs |
|---|---|
| `wcol-linux-x86_64.tar.gz` | glibc 2.35 or newer (Ubuntu 22.04, Debian 12), and a CPU with AVX2 |
| `wcol-linux-aarch64.tar.gz` | glibc 2.35 or newer |
| `wcol-macos-aarch64.tar.gz` | Apple silicon, macOS 11 or newer |
| `wcol-windows-x86_64.zip` | a CPU with AVX2 |

Most x86-64 CPUs sold since 2015 have AVX2. For an older one, an Intel Mac, or Alpine Linux, [build from source](#from-source). On an Intel Mac with AVX2 and on Alpine, [the Node.js package](#nodejs) has the command too.

WCOL needs little memory, and writes to temporary files what does not fit: see [memory and threads](command.md#memory-and-threads).

## Check a download

Releases after v0.1.3 carry a signed record of how they were built, which [shows that the download came from this repository](../SECURITY.md#verify-a-download).

Each release has a file of checksums too. With the archive in the same folder:

```sh
curl -LO https://github.com/davidgtonge/wcol/releases/latest/download/SHA256SUMS
sha256sum --check --ignore-missing SHA256SUMS
```

On a Mac, write `shasum -a 256` in place of `sha256sum`.

## From source

With [Rust](https://rustup.rs) 1.94 or newer and a C compiler, this builds the newest code and installs it as `wcol`:

```sh
cargo install --git https://github.com/davidgtonge/wcol --locked wcol
```

- On a CPU with AVX2, put `RUSTFLAGS='-C target-cpu=x86-64-v3'` before `cargo`. The downloads are built that way, and it is faster.
- Add `--features gzip` to read Parquet files compressed with GZIP.
- Add `--tag` and a version to build [a release](https://github.com/davidgtonge/wcol/releases) instead.

To work on WCOL itself, see [build and test](../CONTRIBUTING.md#build-and-test).
