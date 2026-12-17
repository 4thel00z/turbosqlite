.DEFAULT_GOAL := help

# `make help` renders this file's own comments: `##@ Name` opens a section,
# `target: ## text` documents a target. Undocumented targets stay hidden.
ifdef NO_COLOR
BOLD :=
CYAN :=
DIM :=
RESET :=
else
BOLD := \033[1m
CYAN := \033[36m
DIM := \033[2m
RESET := \033[0m
endif

RUN := uv run --no-sync

# Cargo features for development builds; `make develop FEATURES=` builds without parquet.
FEATURES ?= parquet
FEATURE_FLAGS := --no-default-features $(if $(FEATURES),--features $(FEATURES))

##@ Setup

.PHONY: sync
sync: ## Create the venv and install the dev tools (maturin, pytest, apsw, aiosqlite)
	uv sync --no-install-project

##@ Build

.PHONY: develop
develop: ## Build the extension with optimizations into the venv (FEATURES, default parquet)
	$(RUN) maturin develop --release $(FEATURE_FLAGS)

.PHONY: develop-debug
develop-debug: ## Build the extension unoptimized, for quicker rebuilds (FEATURES, default parquet)
	$(RUN) maturin develop $(FEATURE_FLAGS)

.PHONY: wheel
wheel: ## Build a release wheel into target/wheels
	$(RUN) maturin build --release

.PHONY: build
build: ## Compile the Rust workspace
	cargo build --workspace

.PHONY: clean
clean: ## Remove build artifacts and caches
	cargo clean
	rm -rf .pytest_cache python/turbosqlite/*.so

##@ Checks

.PHONY: fmt
fmt: ## Format all crates
	cargo fmt --all

.PHONY: fmt-check
fmt-check: ## Fail on unformatted code, changing nothing
	cargo fmt --all -- --check

.PHONY: lint
lint: fmt-check ## rustfmt check plus clippy with warnings denied, with and without parquet
	cargo clippy --workspace --all-targets -- -D warnings
	cargo clippy --workspace --all-targets --no-default-features -- -D warnings

.PHONY: test-rs
test-rs: ## Run the Rust tests (page log format, parquet virtual tables)
	cargo test -p turbosqlite-core --features parquet

.PHONY: chaos
chaos: ## Kill a RAM-first writer at random points and check every recovery (CHAOS_SEED, CHAOS_ROUNDS)
	cargo test --release -p turbosqlite-core --test chaos -- --ignored --nocapture

.PHONY: chaos-lazyfs
chaos-lazyfs: ## The chaos test on LazyFS, dropping unsynced writes after every worker (Linux, FUSE 3)
	scripts/chaos-lazyfs.sh

.PHONY: test-py
test-py: develop ## Build, then run the Python tests (sync, asyncio, RAM-first, crash recovery, sync lab)
	$(RUN) pytest -q

.PHONY: test
test: test-rs test-py ## Run every test

.PHONY: ci
ci: lint test ## Everything a pull request has to pass, in order

##@ Benchmarks

.PHONY: bench
bench: bench-sync bench-async bench-ram bench-vector ## Run every benchmark against sqlite3, apsw and aiosqlite

.PHONY: bench-sync
bench-sync: develop ## Sync point reads, scans and commits against sqlite3 and apsw
	$(RUN) python benchmarks/bench.py

.PHONY: bench-async
bench-async: develop ## asyncio reads and commits against aiosqlite
	$(RUN) python benchmarks/bench_async.py

.PHONY: bench-ram
bench-ram: develop ## RAM-first commits and durable() against every binding
	$(RUN) python benchmarks/bench_ram.py

.PHONY: bench-vector
bench-vector: develop ## Vector search: table scan, preloaded and quantized, by thread count
	$(RUN) python benchmarks/bench_vector.py

##@ Sync lab

.PHONY: synclab
synclab: develop ## Run the ten sync designs through the fault simulator (SEEDS, default 5 per case)
	$(RUN) python -m synclab --seeds $(or $(SEEDS),5)

.PHONY: synclab-bugs
synclab-bugs: develop ## Switch on each design's deliberate bug and name the check that catches it
	$(RUN) python -m synclab --bugs --seeds 30

.PHONY: synclab-live
synclab-live: develop ## Run the designs as real processes over TCP with kill -9 and SIGSTOP (SEEDS, default 1)
	$(RUN) python -m synclab.live --seeds $(or $(SEEDS),1)

##@ Docs

.PHONY: zines
zines: ## Render assets/zines/src/*.svg into the README images, text drawn as paths
	uv run --no-project --with fonttools python scripts/zines.py

##@ Help

.PHONY: help
help: ## Show this help
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make $(CYAN)<target>$(RESET)\n"} \
		/^##@/ { printf "\n$(BOLD)%s$(RESET)\n", substr($$0, 5); next } \
		/^[a-zA-Z0-9_-]+:.*?##/ { printf "  $(CYAN)%-14s$(RESET) %s\n", $$1, $$2 }' \
		$(MAKEFILE_LIST)
	@printf "\n$(DIM)Docs above are generated from this Makefile's ## comments.$(RESET)\n\n"
