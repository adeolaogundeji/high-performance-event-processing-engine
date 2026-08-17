# High Performance Event Processing Engine

A modern C++20 event engine that validates JSON events, rejects duplicate or out-of-window input, and processes accepted work concurrently through a configurable worker pool.

## What it provides

- Strict JSON envelope checks and processor-specific payload validation
- Timestamp gates for stale events and excessive future clock skew
- Time-bounded ID deduplication with rollback when backpressure rejects an event
- Bounded queue to prevent unbounded memory growth
- Configurable per-event size limit (1 MiB by default)
- Configurable worker-thread pool with graceful, draining shutdown
- Low-contention worker-local totals with thread-safe combined snapshots
- Operational counters plus average and maximum queue-to-completion latency
- Google Test coverage, a comparative benchmark, CMake presets, and a multi-stage Docker build

The included `SumProcessor` expects `payload.value` to be a finite number and produces counts and sums. Applications can implement `IEventProcessor` to replace that behavior without changing the engine.

## Event format

The CLI consumes newline-delimited JSON (one object per line):

```json
{"id":"evt-1001","type":"payment","timestamp_ms":1786982400000,"payload":{"value":42.50}}
```

Required fields are:

| Field | Type | Rule |
|---|---|---|
| `id` | string | Non-blank, at most 128 bytes, unique during the deduplication window |
| `type` | string | Non-blank, at most 64 bytes |
| `timestamp_ms` | integer | Non-negative Unix epoch time in milliseconds and inside the configured time window |
| `payload` | object | Further checked by the selected processor |

## Build and test

With CMake 3.20+, Ninja, and a C++20 compiler:

```bash
cmake --preset release
cmake --build --preset release
ctest --preset release
```

Dependencies (`nlohmann/json` 3.11.3 and Google Test 1.15.2) are pinned and downloaded by CMake.

The repository can also be built and tested without a host C++ toolchain:

```bash
docker build -t event-engine .
```

## Run

Generate an event with a current timestamp and pipe it into the container:

```bash
printf '{"id":"evt-1","type":"payment","timestamp_ms":%s,"payload":{"value":42.5}}\n' "$(date +%s000)" \
  | docker run --rm -i event-engine --workers 4
```

PowerShell equivalent:

```powershell
$timestamp = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
@{ id = 'evt-1'; type = 'payment'; timestamp_ms = $timestamp; payload = @{ value = 42.5 } } |
  ConvertTo-Json -Compress |
  docker run --rm -i event-engine --workers 4
```

Rejected events are emitted as compact JSON on standard error. After input closes, the engine drains its queue and writes the final aggregate and metrics as JSON on standard output.

Useful CLI settings:

```text
--workers N
--queue-capacity N
--max-event-bytes N
--max-age-ms N
--future-tolerance-ms N
--dedup-retention-ms N
--input PATH
```

## Benchmark

The benchmark runs the same CPU-bound workload with one worker and then with up to eight workers:

```bash
./build/release/event-engine-benchmark [event-count] [work-iterations]
```

It reports throughput, average processing latency, maximum processing latency, and comparative improvement as JSON. Results depend on available CPU cores, container quotas, other system load, and workload size; the benchmark intentionally reports measurements instead of asserting that a particular speedup must occur.

## Embedding and extension

Include `event_engine/event_engine.hpp`, implement the `IEventProcessor` interface, and construct `EventEngine` with a shared processor and `EngineConfig`. Processor implementations must be safe for concurrent `validate` and `process` calls. Processing order is deliberately unspecified; aggregation is safe because the included result operation is commutative.

See [ARCHITECTURE.md](ARCHITECTURE.md) for concurrency guarantees and design details.
