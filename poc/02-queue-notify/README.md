# PoC 2 — Queue Process Subscribe/Notify

This PoC reuses the POSIX SHM queue library from **../01-posix-shm-queue** and adds a separate Queue Process control plane over Unix Domain Sockets (UDS).

## Scope

- Queue Process opens or creates configured POSIX SHM queues and keeps their handles alive.
- Clients still map and read/write the SHM queue directly; UDS carries only **SUBSCRIBE**, **NOTIFY**, and **WAKE** control messages.
- Multiple subscribers can subscribe to the same queue ID.
- Notify wakeups are coalesced per subscriber; the SHM queue remains the source of truth.
- A watcher subscribes first, then drains SHM, then blocks on the UDS connection. This avoids a lost-wakeup window between checking an empty queue and subscribing.
- A watcher reconnects after Queue Process restart and drains the SHM queue before blocking, so a lost notification does not lose the queued message.
- A Queue Process reaper checks expired consumer leases every 25ms and emits a coalesced WAKE when recovery makes a message visible again.
- Socket permissions are set to **0600**.

## Run

From this directory:

~~~bash
go test -count=1 -v ./...
go test -race -count=1 ./...
go vet ./...
~~~

The module uses a local replace to import the PoC 1 queue package; clone the repository with both PoC directories intact.

## Tests

- multiple subscribers are woken by one queue notification;
- Wait blocks until a wakeup arrives (no polling loop in the subscriber);
- data written before subscription is found by the initial SHM scan even without Notify;
- killing and restarting Queue Process preserves the SHM object and its queued data;
- notification failure while the service is down does not remove the SHM message;
- queue IDs do not cross-notify;
- UDS socket permissions are owner-only;
- a second Queue Process cannot bind an already active socket;
- a watcher blocked on UDS is woken when a consumer lease expires and the Queue Process reaper restores the message.

## Limits

- This is still a PoC, not a production daemon. It does not implement authentication beyond local socket permissions, process supervision, service readiness protocol versioning, or a persistent subscriber registry.
- The legacy WaitForData helper uses the destructive Read API; reliable Task delivery uses the Lease/ACK API validated by PoC 3.
- It validates one Linux environment only; re-run under Go 1.24.13 and the actual target Linux distribution before production adoption.
