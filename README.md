To reproduce inside the DAS-5 cluster, run `apptainer.sh <DAS_USER>` from the root directory. Create `.env` file containing single line `DAS_USER=<DAS_USER>` inside `benchmark/`. The setup has been tested on macOS.

## Usage (DAS-5 & Apptainer)

### 1. Creating Base Images
`speculor.def` uses a multi-stage Apptainer build that expects two base images inside `~/images/` in the `apptainer` Lima VM:
- **`speculor-toolchain.sif`** (built from `toolchain.def`, based on `rust:1.88-slim` with `build-essential`, `cmake`, and `clang` to compile the Rust workspace).
- **`pure.sif`** (built from `pure.def`, based on `debian:bookworm-slim` for the minimal runtime container).

Inside the `apptainer` Lima VM (`limactl shell apptainer`), build both base images once:
```bash
mkdir -p ~/images
apptainer build ~/images/speculor-toolchain.sif toolchain.def
apptainer build ~/images/pure.sif pure.def
```

### 2. Building and Uploading with `apptainer.sh`
From the repository root, run:
```bash
./apptainer.sh <DAS_USER>
```
This script:
1. Creates `~/cargo-registry` and `~/cargo-target` in the `apptainer` Lima VM for build caching.
2. Builds `/tmp/lima/speculor.sif` from `speculor.def` (compiling `node` and `client` with `--release --features benchmark` and copying the stripped binaries into `/root/final-binaries/`).
3. Copies `speculor.sif` to `<DAS_USER>@fs0.das5.cs.vu.nl:~/.apptainer`, removes the temporary local image, and stops the Lima VM.

### 3. Running Benchmarks
1. Create `benchmark/.env` (and/or `benchmark/aws/.env`) with:
   ```text
   DAS_USER=<DAS_USER>
   ```
2. Configure the experiment parameters (committee sizes, transaction rates, `faults`, `byzantine`, `duration`, `oneAhead`, `single`, `grace`, `vrfThreads`, `bulkVerify`, etc.) in `benchmark/aws/manager.py` (which writes `benchmark/aws/nodeParams.json` and `benchmark/aws/bench.json`).
3. Run the benchmark orchestrator from `benchmark/aws/`:
   ```bash
   cd benchmark/aws
   python3 manager.py
   ```
   `manager.py` uploads the Slurm runner scripts (`slurm.py`, `single.py`, `committee.py`, `processJob.py`, `logs.py`, `checker.py`) to the cluster, submits the Slurm job (`slurm.py`), and launches each node/client inside an Apptainer instance (`speculor<idx>`).

### 4. Aggregating Logs and Plotting
- **Per-run log parsing**: After each Slurm job finishes, `manager.py` submits `benchmark/aws/processJob.py <name>` on the cluster. `processJob.py` runs `LogParser.process` (`benchmark/benchmark/logs.py`) over `/var/scratch/<DAS_USER>/<name>/logs` and writes a summary file `bench-<faults>[B]-<nodes>-<rate>-<opt|True|False>.txt` under `results/`. `manager.py` then copies the logs and results locally to `benchmark/logs/<name>/`, appends each result file to `benchmark/results/`, and runs `benchmark/checker.py` to flag any empty `.log` files.
- **Cross-run aggregation & plotting**: From `benchmark/`, use `fab plot` (see `benchmark/plot.sh` for examples):
  ```bash
  cd benchmark
  fab plot --nodes=10 --faults=0
  ```
  This invokes `LogAggregator` (`benchmark/benchmark/aggregate.py`) over `benchmark/results/*.txt` to compute mean and standard deviation for TPS, end-to-end latency, and consensus latency, and writes the aggregated data and charts to `benchmark/plots/`.

## Speculor Algorithm (`one_ahead = true`, `single = true`)

Speculor (`consensus/src/speculor.rs`) accelerates HotStuff by **decoupling cryptographic signature verification from the consensus critical path** and processing blocks, votes, and QCs speculatively while verification runs asynchronously.

### Asynchronous Verification & Dependency Tracking
- **Verification Thread Pool**: Signature checks (`Verifiable::Vote`, `Verifiable::Block`, `Verifiable::QC`, `Verifiable::Forgery`) are dispatched over `flume` channels to a background worker pool (`spawnVerifyPool` with `vrf_threads` threads). Network messages are authenticated with MACs (`MacService`) upon receipt so the sender is known before signature verification completes.
- **Verification States & Obligations**: Every `Dependent` (`Dependent::Block(Digest)` or `Dependent::QC(LightQC)`) tracks a `Status`:
  - `Pending`: signature verification is in flight.
  - `Valid`: signature(s) are valid, but ancestor/QC dependencies may still be unresolved.
  - `Chain` (blocks only): the block's signature, its embedded `QC`, and its entire ancestor chain are `Valid`/`Chain`.
  - `Invalid`: verification failed or an ancestor/QC is `Invalid`.
- **Obligation Graph**: When a block arrives before its embedded `QC` or parent block is `Chain`, Speculor records an entry in `obligations` (`parent -> child`). As background verifications complete, `setVerification` propagates `Chain` or `Invalid` status forward through `notify`.
- **Vote Aggregation (`consensus/src/aggregator.rs`)**: Votes are added to `QCMaker` immediately upon arrival (unless the author is already `blacklist`ed, in which case `verifyBlacklisted` checks the signature synchronously). With `bulk_verify = false`, individual votes are verified asynchronously; if a vote is `Invalid` before quorum, its weight is subtracted, and if `Invalid` after QC assembly, the QC is marked `Invalid`. Once all votes in an assembled QC are verified, the QC becomes `Valid`.
- **Byzantine Fault Handling & Rollback**:
  - In `Mode::Speculor`, `Block::digest(true)` hashes the embedded `QC` votes into the block digest so a block commits to its exact QC signatures.
  - Blocks whose `QC` contains a conflicting vote from `self.name` (`isContradicting`) are immediately marked `Invalid`.
  - Invalid votes, timeouts, direct invalid blocks (`author == sender`), or forged QCs (checked via `Verifiable::Forgery` against `forgeryThreshold`) result in adding the offender to `blacklist`.
  - Whenever an item becomes `Invalid`, `nextbLock`, `nextHighQc`, `nextLastVoted`, and `tryCommit` roll back speculative state (`bLock`, `high_qc`, `last_voted_round`, and deferred commits) to the highest non-invalid alternatives.

### Behavior with `single = true` and `one_ahead = true`
The primary Speculor configuration sets both `single = true` and `one_ahead = true`:
- **`single = true` (Single-Chain Speculation)**:
  - Disables multi-branch speculative vote/lock queues (`votes` and `bLocks` are not used for fallback candidates). Instead, Speculor tracks at most one unresolved speculative vote (`specVote`) and one pending speculative lock (`specLock`).
  - In `handle_proposal`, the block author's signature is verified synchronously, while the embedded `QC` continues to be verified asynchronously in the background pool.
  - In `process_block`, `waitForSpeculation()` blocks until any prior `specVote` and `specLock` settle (`Status::Chain` or `Status::Invalid`) before updating `preferred_round` / `bLock` or casting a new vote. If `specVote` turns out `Invalid`, `last_voted_round` is rolled back via `nextLastVoted()`.
- **`one_ahead = true` (1-Round Bounded Speculation)**:
  - In `make_vote`, before voting for a block at round `r`, the node calls `waitForVerifications(Some(&block.qc), false)` to wait until the parent block (`block.qc.hash` at `block.qc.round`) settles to `Status::Chain` or `Status::Invalid`. If either the parent block or the proposed block is `Invalid`, the node does not vote.
  - Combined with `single = true`, this bounds speculation to **at most one round ahead** of the verified `Chain` tip: verification of round `r - 1` overlaps with proposing and disseminating round `r`, while ensuring a node never votes on round `r` on top of an unverified parent.
- **Committing & Round Advancement**:
  - A `QC` only advances `self.round` (`advance_round`) once the QC is `Valid` and its parent block is `Chain`.
  - Under the 3-chain commit rule (`b0.round + 1 == b1.round && b1.round + 1 == b2.round`), `b0` is only committed once both `b0` and its descendant `block` reach `Status::Chain` (otherwise the commit is deferred to `commits` and retried by `tryCommit` when verification completes).

> **Note to readers:** This codebase is useful to get started with BFT consensus and as baseline when designing your own protocols. If you are looking for state-of-the-art BFT protocols, I recommend [Tusk](https://github.com/asonnino/narwhal) (asynchronous) and [Bullshark](https://github.com/asonnino/narwhal/tree/bullshark) (partially-synchronous) that provide superior performance, robustness, and scalability.

# HotStuff

![build status](https://img.shields.io/github/actions/workflow/status/asonnino/hotstuff/rust.yml?style=flat-square&logo=GitHub&logoColor=white&link=https%3A%2F%2Fgithub.com%2Fasonnino%2Fhotstuff%2Factions)
[![rustc](https://img.shields.io/badge/rustc-1.64+-blue?style=flat-square&logo=rust)](https://www.rust-lang.org)
[![python](https://img.shields.io/badge/python-3.9-blue?style=flat-square&logo=python&logoColor=white)](https://www.python.org/downloads/release/python-390/)
[![license](https://img.shields.io/badge/license-Apache-blue.svg?style=flat-square)](LICENSE)

This repo provides a minimal implementation of the [2-chain variant of the HotStuff consensus protocol](https://arxiv.org/abs/2106.10362) used at the core of [Diem](https://www.diem.com/en-us/). The codebase has been designed to be small, efficient, and easy to benchmark and modify. It has not been designed to run in production but uses real cryptography ([dalek](https://doc.dalek.rs/ed25519_dalek)), networking ([tokio](https://docs.rs/tokio)), and storage ([rocksdb](https://docs.rs/rocksdb)).

## Quick Start

HotStuff is written in Rust, but all benchmarking scripts are written in Python and run with [Fabric](http://www.fabfile.org/).
To deploy and benchmark a testbed of 4 nodes on your local machine, clone the repo and install the python dependencies:

```bash
git clone https://github.com/asonnino/hotstuff.git
cd hotstuff/benchmark
pip install -r requirements.txt
```

You also need to install Clang (required by rocksdb) and [tmux](https://linuxize.com/post/getting-started-with-tmux/#installing-tmux) (which runs all nodes and clients in the background). Finally, run a local benchmark using fabric:

```bash
fab local
```

This command may take a long time the first time you run it (compiling rust code in `release` mode may be slow) and you can customize a number of benchmark parameters in `fabfile.py`. When the benchmark terminates, it displays a summary of the execution similarly to the one below.

```text
-----------------------------------------
 SUMMARY:
-----------------------------------------
 + CONFIG:
 Faults: 0 nodes
 Committee size: 4 nodes
 Input rate: 1,000 tx/s
 Transaction size: 512 B
 Execution time: 20 s

 Consensus timeout delay: 1,000 ms
 Consensus sync retry delay: 10,000 ms
 Mempool GC depth: 50 rounds
 Mempool sync retry delay: 5,000 ms
 Mempool sync retry nodes: 3 nodes
 Mempool batch size: 15,000 B
 Mempool max batch delay: 10 ms

 + RESULTS:
 Consensus TPS: 967 tx/s
 Consensus BPS: 495,294 B/s
 Consensus latency: 2 ms

 End-to-end TPS: 960 tx/s
 End-to-end BPS: 491,519 B/s
 End-to-end latency: 9 ms
-----------------------------------------
```

## Next Steps

The [wiki](https://github.com/asonnino/hotstuff/wiki) documents the codebase, explains its architecture and how to read benchmarks' results, and provides a step-by-step tutorial to run [benchmarks on Amazon Web Services](https://github.com/asonnino/hotstuff/wiki/AWS-Benchmarks) across multiple data centers (WAN).

## License

This software is licensed as [Apache 2.0](LICENSE).
