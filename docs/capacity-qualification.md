# Retained-queue capacity qualification

These are isolated host tests. They do not qualify a Docker CAS process, a Nitro enclave, or ApeChain mainnet end to end. `CapacityReader` supplies synthetic Espresso history without consensus proofs; Nitro payload parsing still verifies every controlled feed signature. The separate existing dev-node tests cover the real consensus-verifying reader at small scale.

## Fixture and workload

`src/rollups/nitro/feed/mainnet_capacity_fixture.json` contains eight representative size quantiles selected from the public unsigned ApeChain mainnet backlog captured on 2026-12-07 (763 messages, sequence 56535229–56535991). The full sample had L2 payload sizes 118–15,777 bytes, median 311, p95 1,236, and mean 458.54 bytes. Cycling the selected quantiles deliberately overweights the tail (2,801.75 bytes/message). Tests assign synthetic sequence numbers and sign using the fixed test-only key `[1; 32]`, trusted only by their isolated configuration. These signatures are not production signer evidence.

The explicit tests retain a full 10,000- or 20,000-entry queue plus 3,000 overflow stubs, fill the real 100-slot downstream channel, verify multiple 1,500-message posted cursors without parent-finality pruning, release finality repeatedly, inject a failed historical read and retry at an equal checkpoint, and reconstruct 1,000 entries after dropping the streamer. Reconstruction models restart state; it does not kill an enclave or exercise a persistent consensus cache.

The WebSocket test replays the entire backlog, reconnects halfway through it, deliberately delays the reader by 250 ms, forces live-ring lag, reconnects from the next required sequence, and confirms the retained backlog away. The maximum-payload variant expands every L2 payload to the observed 15,777-byte maximum. It is a stress scenario, not the observed production distribution.

## Reproduce host tests

```sh
cargo test --locked --lib --no-default-features --features nitro-v3_12_1 test_capacity_
CAS_CAPACITY_ENTRIES=10000 cargo test --locked --lib --no-default-features --features nitro-v3_12_1 test_capacity_signed_ -- --ignored --test-threads=1 --nocapture
CAS_CAPACITY_ENTRIES=20000 cargo test --locked --lib --no-default-features --features nitro-v3_12_1 test_capacity_signed_ -- --ignored --test-threads=1 --nocapture
CAS_CAPACITY_ENTRIES=20000 CAS_CAPACITY_PAYLOAD_BYTES=15777 cargo test --locked --lib --no-default-features --features nitro-v3_12_1 test_capacity_signed_ -- --ignored --test-threads=1 --nocapture
```

For resource measurements, compile once with `--no-run`, then execute the emitted test binary through `/usr/bin/time -l` on macOS (maximum resident set size is bytes). On Linux use `/usr/bin/time -v` and account for its RSS units. Measure the test binary rather than the compiler. The recorded runs use debug-profile host binaries with debug information and incremental compilation disabled. Matrix cases ran concurrently, so elapsed times include host contention; peak RSS is per process. RSS includes retained fixtures and a synthetic history reader, and the queue and WebSocket tests run serially inside each case. It does not measure simultaneous production components or the enclave's memory allocation.

Full library suites contain fixed-port HTTP and Docker tests: run profiles sequentially. The dev-node harness must target a dedicated local compose project, using explicit public test settings and an isolated local Anvil. Do not point it at production resources. The qualification run used cached Espresso dev-node 0.6.3.16 digest `sha256:cda6b6c4757c6fd1e4b2df13bf6202722d791e5fcc75f6a1e3bd196610602fec`, native ARM64, and Foundry Anvil v1.5.1; no repository `.env` was read.

## Boundaries

Replay clones at most 100 messages at a time and targets 512 KiB of serialized JSON. A single larger message is preserved intact, so this is a soft byte budget. Ordinary replay frames remain below the default Rust client's 1 MiB read limit for this fixture. Live broadcasts keep their existing behavior. Individual oversize source messages, sustained real feed bursts, simultaneous production components, persistent verified-reader crash recovery, actual ApeChain fork image compatibility, and enclave CPU/RSS remain separate qualification work.
