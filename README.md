# subshard

## Stress testing

Run the stress harness with the wrapper or Make.

Single-run mode:

```bash
./stress --mode steady --events 50000 --concurrency 64 --sink redis
make stress ARGS="--mode mixed --events 100000 --concurrency 64 --sink null"
```

Per-subshard mode, now across 21 subshards:

```bash
cargo run --release --bin stress -- --per-subshard --mode steady --events 50000 --sink null
cargo run --release --bin stress -- --per-subshard --route-only --mode steady --events 200000 --sink redis --batch-size 32768
```

Use `--sink redis` to include Redis write pressure, and `--route-only` for the fastest routing-only ceiling.
