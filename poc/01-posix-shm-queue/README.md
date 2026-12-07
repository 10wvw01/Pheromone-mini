# PoC 1 — POSIX SHM MPSC/SPSC Queue

This is an isolated Linux library proof of concept. It does not modify the production scheduler packages. The exported queue API and fixed-size Region API are reused by PoC 2 and PoC 3 so the later tests exercise the same SHM implementation.

## What it validates

1. A POSIX shared-memory object created with \`shm_open\` can be mapped by independent Go processes.
2. Task Input topology: multiple producer processes and one consumer (MPSC).
3. Task Output topology: one producer process and one consumer process (SPSC).
4. Bounded ring capacity and finite write timeout.
5. Cross-process synchronization with POSIX \`fcntl\` record locks (\`F_SETLKW\`) and an in-process Go mutex (fcntl record locks are process-associated, so the Go mutex serializes goroutines within one process).
6. Process death while holding the record lock releases the kernel lock. Interrupted \`WRITING\`, \`READY-before-tail-commit\`, and \`LEASED-before-head-commit\` states are repaired by scanning queue metadata.
7. A POSIX SHM object remains attachable after the process that created it is killed, provided nobody calls \`shm_unlink\`.

## Explicit limits of this PoC

- \`Read\` remains a destructive pop for PoC 1/2 tests. The queue library now also exposes \`Lease\`, \`Ack\`, \`Nack\`, and \`RecoverExpiredLeases\`; PoC 3 validates their reliable-delivery semantics.
- The shared object is volatile and does not survive host reboot.
- The test validates Debian Linux semantics, not every Linux distribution/kernel.
- \`fcntl\` record locks are process-associated. The implementation therefore maintains a process-local handle registry: all Queue handles for one SHM name share one file descriptor, one mutex, and a reference count. The test verifies that closing one logical handle does not close the shared descriptor or release a lock held by another handle. Do not bypass this registry and independently open/close raw descriptors for the same SHM object; POSIX close semantics can release all process-associated locks on that file.
- \`Region\` provides a fixed-size SHM region with the same cross-process lock/handle lifecycle; PoC 3 uses it for the Task Journal.
- This module uses Go 1.23 syntax for the available validation container. The repository production module remains on Go 1.24.13.

## Run

\`\`\`bash
go test -count=1 -v ./...
go test -race -count=1 ./...
\`\`\`

## Test cases

- \`TestMPSC_MultipleProcessesOneConsumer\`
- \`TestSPSC_OneProducerOneConsumer\`
- \`TestBoundedQueueWriteTimeout\`
- \`TestProducerCrashDuringWriteRecovery\`
- \`TestConsumerCrashAfterLeaseRecovery\`
- \`TestSHMObjectSurvivesCreatorProcessExit\`
- \`TestSameProcessGoroutinesSerializedByLocalMutex\`
- \`TestClosingOneHandleDoesNotReleaseAnotherHandleLock\`
- \`TestUnlinkRequiresAllLocalHandlesClosed\`

The queue layout is version 2 and includes a lease deadline and 128-bit lease token per slot. The Task Journal uses the separate \`Region\` API rather than storing journal records in the task queue.

## Validation record (2026-12-08)

Validated in the available container:

- Debian GNU/Linux 13 (trixie), x86_64, Linux kernel 6.18.64
- Go 1.23.2, GCC 14.2.0, \`/dev/shm\` mounted with 3 GiB available
- \`go build ./...\` — PASS
- \`go vet ./...\` — PASS
- \`go test -race -count=1 ./...\` — PASS
- \`go test -count=25 ./...\` — PASS (all multi-process and crash-injection cases repeated 25 times)
- No test SHM objects left behind in \`/dev/shm\`

The repository production module requires Go 1.24.13; this container only has Go 1.23.2. The PoC module is intentionally isolated and uses a Go 1.23 language baseline. Re-run under Go 1.24.13 and on the actual target Linux distribution before production adoption. PoC 2 and PoC 3 import this module using local Go module replacements.

The queue format is a PoC-only binary layout. Do not treat it as the final TaskEnvelope/Task Journal wire format.
