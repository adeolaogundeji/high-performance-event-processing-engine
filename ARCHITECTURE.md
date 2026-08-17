# Architecture

## Data flow

```text
NDJSON / API call
      |
      v
JSON envelope parsing ----> malformed / invalid-payload counters
      |
      v
timestamp + ID admission -> delayed / future / duplicate counters
      |
      v
bounded FIFO queue -------> queue-full counter + dedup rollback
      |
      v
N worker threads ---------> processor-failure containment
      |
      v
worker-local aggregate shards + atomic operational metrics
```

## Concurrency model

Multiple producers may call `submit_json` concurrently. Parsing and processor validation happen outside the admission critical section. A short mutex-protected section makes the timestamp check, deduplication decision, and queue admission consistent with shutdown and with other producers.

Workers block on a condition variable instead of polling. Accepted work increments a pending counter before it becomes visible to workers, so `wait_until_idle` cannot observe a false idle state. Each worker decrements that counter only after processing, aggregation, exception containment, and latency measurement have completed.

Each worker writes to its own locked aggregation shard, avoiding a global result lock on the hot path. A result snapshot briefly locks and combines the shards. `shutdown` prevents new admission, closes the queue, drains already accepted events, joins all workers, and can be called repeatedly. Destroying the engine performs the same shutdown automatically.

## Reliability boundaries

- A malformed envelope never reaches deduplication or a worker.
- Processor payload validation occurs before admission, so invalid payloads cannot change results.
- Stale and future-dated events are rejected before their IDs enter the deduplication index.
- Duplicate checks and queue admission are serialized. If a full queue rejects an otherwise valid event, its ID reservation is rolled back so the producer may retry.
- Processor exceptions are contained within the worker and counted; they do not terminate the process or modify the aggregate.
- The queue has a fixed capacity. Admission is non-blocking and explicitly returns `queue_full`, leaving retry and load-shedding policy to the caller.

## Complexity

Parsing is linear in the JSON input size. Deduplication lookup is expected O(1) through `std::unordered_map`; expiry is amortized O(1) through an ordered `std::deque`. Queue insertion and removal are O(1). Worker aggregation is expected O(1), while a snapshot is linear in the number of worker shards and distinct event types.

## Intentional choices

- **No ordering guarantee:** parallel processing favors throughput. Consumers needing partition ordering can provide multiple engines or add key-based sharding.
- **At-most-once admission within a process:** deduplication is in memory. Durable exactly-once behavior requires an external journal or transactional store.
- **No internal retries:** a processor may have side effects, so automatic retries could be unsafe. Failures are surfaced in metrics for an application-level policy.
- **System and steady clocks:** event validity uses system time; processing latency uses a monotonic steady clock.
