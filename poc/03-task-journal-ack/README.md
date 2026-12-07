# PoC 3 — Task Journal + Lease/ACK + At-least-once

This PoC reuses the POSIX SHM queue and fixed-size SHM Region APIs from PoC 1. It validates the task lifecycle contract without integrating the production Node Scheduler or the real third-party coroutine pools.

## Scope

- Every Task is written to the shared Task Journal before local Pool admission or Task Input publication.
- Task Journal is a fixed-capacity POSIX SHM Region shared by processes.
- Each Task has two journal record copies. Updates write the inactive copy as \`WRITING\` and publish it as \`COMMITTED\`; the prior committed copy remains readable if the writer is killed mid-update.
- Journal transitions are serialized by the shared fcntl lock and guarded by expected-state checks.
- Task Input uses \`Lease → Journal handoff → ACK\`.
- Task Output uses \`Lease → Pool.TryEnqueue → durable ACCEPTED (Admission ACK) → queue ACK\`.
- Worker lifecycle reports \`RUNNING\`, \`COMPLETED\`, and \`FAILED\`.
- Business-process death moves that process's in-flight local and remote Tasks to \`RETRY_PENDING\`.
- Node Scheduler restart reopens the Journal and enumerates recoverable states.
- Duplicate TaskID delivery is deduplicated after durable admission; if the Pool accepted but the Journal did not record it before process death, duplicate execution is allowed by At-least-once.

## Run

From this directory:

\`\`\`bash
go test -count=1 -v ./...
go test -race -count=1 ./...
go vet ./...
\`\`\`

The module uses a local \`replace\` to import \`../01-posix-shm-queue\`; clone the repository with all PoC directories intact.

## Tests

- TaskID idempotency and immutable-payload conflict;
- fixed Journal capacity and configuration mismatch;
- legal state transitions and expected-state conflict;
- multi-process Journal create (4 processes × 100 Tasks);
- copy-on-write Journal update survives a writer killed mid-update;
- Journal survives Node-process exit and re-open;
- local Pool is called only after Journal CREATED exists;
- local Pool rejection leaves the Task journaled for remote fallback;
- Task Input Lease/Journal/ACK order;
- Node crash before Input ACK causes redelivery and TaskID dedupe;
- Output Admission ACK before queue ACK prevents duplicate enqueue;
- process death before Admission ACK commit permits duplicate execution, as expected by At-least-once;
- uncertain Output publication can be resumed; duplicate deliveries are deduped;
- target Pool rejection returns the Task to Node Pending for another target;
- Worker Started/Completed/Failed lifecycle;
- business-process kill recovers local and remote in-flight Tasks but not COMPLETED Tasks;
- Lease ACK/NACK/token validation/expiry;
- consumer-process kill causes lease expiry and redelivery;
- Node recovery enumeration excludes running and terminal Tasks.

## Limits and production follow-ups

- This PoC uses a fixed-size Journal and returns \`ErrJournalFull\`; it does not implement terminal-record retention, compaction, or online resizing. A production retention policy must be designed before enabling an unbounded Task stream.
- Journal record payload is a minimal JSON Task envelope; it is not the final TaskEnvelope schema and stores only an opaque \`DataRef\` string, not a process pointer.
- The fake Pool validates call ordering and duplicate behavior; real four-pool API integration belongs to PoC 4.
- The Queue Process reaper added in PoC 2 checks lease expiry every 25ms and wakes subscribers. A production reaper interval and backlog policy need load testing.
- At-least-once permits duplicate business execution when a process dies after an external side effect but before the durable completion record. Exactly-once is not claimed; business operations need idempotency where required.
- Main-host reboot recovery is not supported.
- Validation uses Debian 13, Go 1.23.2 and Linux kernel 6.18.64. Re-run with Go 1.24.13 and on the actual deployment distribution before production adoption.
