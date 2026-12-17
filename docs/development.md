# Development

```bash
pip install turbosqlite        # import turbosqlite
```

Wheels cover CPython 3.12–3.14 on Linux (glibc and musl, x86_64 and aarch64) and macOS (arm64 and x86_64). Windows is not supported. To build from source you need [uv](https://docs.astral.sh/uv/) and a Rust toolchain:

```bash
git clone https://github.com/4thel00z/turbosqlite && cd turbosqlite
make sync       # venv plus dev tools
make develop    # build the extension into the venv
```

```console
$ make help

Setup
  sync            Create the venv and install the dev tools (maturin, pytest, apsw, aiosqlite)

Build
  develop         Build the extension with optimizations into the venv (FEATURES, default parquet)
  develop-debug   Build the extension unoptimized, for quicker rebuilds (FEATURES, default parquet)
  wheel           Build a release wheel into target/wheels
  build           Compile the Rust workspace
  clean           Remove build artifacts and caches

Checks
  fmt             Format all crates
  fmt-check       Fail on unformatted code, changing nothing
  lint            rustfmt check plus clippy with warnings denied, with and without parquet
  test-rs         Run the Rust tests (page log format, parquet virtual tables)
  test-py         Build, then run the Python tests (sync, asyncio, RAM-first, crash recovery, sync lab)
  test            Run every test
  ci              Everything a pull request has to pass, in order

Benchmarks
  bench           Run every benchmark against sqlite3, apsw and aiosqlite
  bench-sync      Sync point reads, scans and commits against sqlite3 and apsw
  bench-async     asyncio reads and commits against aiosqlite
  bench-ram       RAM-first commits and durable() against every binding
  bench-vector    Vector search: table scan, preloaded and quantized, by thread count

Sync lab
  synclab         Run the ten sync designs through the fault simulator (SEEDS, default 5 per case)
  synclab-bugs    Switch on each design's deliberate bug and name the check that catches it
  synclab-live    Run the designs as real processes over TCP with kill -9 and SIGSTOP (SEEDS, default 1)

Docs
  zines           Render assets/zines/src/*.svg into the README images, text drawn as paths
```

The workspace has two crates: `turbosqlite-core` (SQLite build, connection handles, RAM-first VFS and page log) and `turbosqlite-py` (the pyo3 extension). Production Rust code denies `unwrap`, `expect` and `panic` through workspace lints.

CI runs `make lint` and `make test` on Linux x86_64, Linux aarch64 and macOS for Python 3.12, 3.13 and 3.14. To release, update the version in `pyproject.toml` and `Cargo.toml` (workspace and core dependency) and refresh both lockfiles, then push a matching tag (`git tag v0.1.0 && git push origin v0.1.0`). The release workflow builds the wheels and the sdist, attests them, and uploads them to PyPI through trusted publishing, so no PyPI token is stored anywhere.

## Sync lab

`synclab/` is a simulator for comparing sync designs before one is built into the library: ten prototypes, fault injection and history checkers. `make synclab` runs it, `make synclab-live` runs the same designs as real processes, and `pytest` runs a short version of both. See [synclab.md](synclab.md).

## README images

The zines in the README are drawn in `assets/zines/src/`, with ordinary SVG `<text>`. `make zines` writes `assets/zines/*.svg` with every letter drawn as a path from the fonts in `assets/zines/fonts/` (Patrick Hand and Gochi Hand, SIL Open Font License), because an SVG shown through `<img>` cannot load web fonts. Edit the source, run `make zines`, and commit both.
