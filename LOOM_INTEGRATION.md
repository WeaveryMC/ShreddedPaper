# Loom Region tick-control prototype

**English** | [简体中文](LOOM_INTEGRATION.zh-CN.md)

Loom is an experimental distributed Minecraft server project. This integration is unrelated to the Fabric Loom Gradle plugin.

The optional `loom` configuration in `shreddedpaper.yml` connects ShreddedPaper to a local Loom sidecar. It is disabled by default.

## Implemented scope

- Acquire and renew leases for the complete 3×3 Region footprint of a tick, off tick threads, with no partially published footprint.
- Restrict assigned Region centers through `loom.owned-regions`; ownership failures are isolated per Region instead of crashing the global chunk system.
- Arm each Region's shared authorizer and epoch atomically, using close generations and authorizer ownership to reject stale rearming and foreign cleanup.
- Recheck the exact locked Region set immediately before the real `_tickRegion` body, pin the admitted epochs for all writes created by that tick, and revalidate before successful completion. Restore ShreddedPaperTickThread-worker affinity for track/flush follow-up work after asynchronous tick futures.
- Fence actual Moonrise commits through authorization and `finishWrite`; positive epochs without an authorizer, closed fences, and writes outside the admitted footprint fail closed.
- Stop new tick/probe admissions and tick executors before the final save, but close Loom clients and fences only after the final Moonrise RegionFile I/O flush.
- Support namespaced world IDs such as `minecraft:overworld`; storage paths escape the namespace separator.
- A disabled-by-default, console-only `loom-tick-probe` command for isolated tick integration tests.

Start the development sidecar from the pinned Loom protocol repository, then configure `loom.enabled` and a matching `loom.node-id`. The sidecar must use loopback gRPC.

## Isolated Region checkpoint probe

The separate, default-off `loom.checkpoint-probe-enabled` setting enables a console-only checkpoint experiment without enabling the tick guard or requiring a sidecar. Use it only in a disposable world with no players.

`/loom-checkpoint-probe restore <region-x> <region-z>` loads a complete 8×8 Region, captures chunk/block-entity, entity-slice, and POI NBT with a versioned SHA-256 checkpoint file, changes a deterministic chest/named-entity/POI fixture, and restores through Moonrise's real unload, ordered save, and reload lifecycle. The probe also pauses an injected old-epoch write at the Moonrise commit boundary and requires it to be discarded after the epoch advances. Its explicitly local-probe authorizer cannot satisfy ordinary runtime tick admission or replace a shared/closed fence; ordinary online Regions use separate shared-authority registrations.

The standalone runner is `scripts/test-checkpoint-probe.sh /path/to/shreddedpaper-paperclip.jar /path/to/java`. It creates a temporary server directory, waits for bounded startup/probe results, and removes the process and files on exit.

This experiment does not transfer data between JVMs, restore players or plugin state, provide a shared world-store commit fence, or prove automatic failover. `LastUpdate` and `InhabitedTime` are excluded from chunk comparison because normal ticking can change them. Starlight light arrays/state and light-only sections are normalized because neighboring chunks and load order can recompute them; `Heightmaps`, block states, biomes, structures, and other non-light fields remain strict. Dynamic block-entity configuration is checked through the controlled chest fixture rather than bytewise across the whole Region; entity verification checks type/UUID identity sets, while the named-entity fixture checks its detailed state.

## Ordered two-JVM checkpoint handoff

The default-off `loom.migration-probe-enabled` setting enables a console-only, two-JVM ordered handoff experiment. It requires disposable worlds with no players, one shared coordinator, two sidecars with independent checkpoint stores, and loopback JVM-to-sidecar gRPC. The sidecars exchange checkpoint bytes over authenticated `/loom/checkpoint/0.2.0` libp2p streams; the coordinator remains metadata-only. Both disposable worlds use the same fixed seed because this Region-only slice does not migrate level metadata; structure NBT remains strict instead of being discarded as seed-dependent.

`loom-migration-probe prepare` captures a source-epoch checkpoint, drains Moonrise, prepares the next authority epoch, exports the checkpoint, and injects a uniquely marked old-epoch write. Preparation succeeds only after the real commit boundary reports `STALE_DISCARDED` and the marker is absent from the Region file. `accept` uses the canonical joined authority plan, waits for its drain deadline plus a safety margin, activates the target, and renews the target lease during restore. It restores and verifies chunk/entity/POI state and the controlled fixture, renews once more off the Region thread, then requires a real new-epoch `COMMITTED` result and a unique marker read back from disk before sending a checksum-bound restore receipt. `complete` carries the checkpoint ID; the source sidecar requires the matching persisted target receipt before forwarding completion.

Commit authorization is scoped to the migrating Region. Old-epoch/non-owner writes are stale-discarded. Lease expiry, coordinator outage, identity errors, malformed responses, and other non-stale authorization failures retain the write as failed rather than discarding current data or wedging Moonrise's IO task. Ordinary unregistered Regions do not make authorization RPCs. A failed or completed source remains fenced; cleanup does not silently restore local-only writes.

The disposable runner is:

```bash
scripts/test-migration-probe.sh /path/to/shreddedpaper-paperclip.jar /path/to/loom /path/to/java
scripts/test-migration-probe.sh --corrupt-checkpoint /path/to/shreddedpaper-paperclip.jar /path/to/loom /path/to/java
```

The normal mode also checks premature completion, a retired-source `commit-stale` at the real Moonrise fence, target ownership after completion, and a real `AUTHORIZATION_FAILED` commit with no disk marker after coordinator shutdown. The outage assertion rejects natural lease expiry as evidence. Corruption mode requires target restore and source completion to fail without a restore receipt, then injects a source write that must be stale-discarded without reaching disk. These are loopback, disposable-world integration checks, not public-network or production evidence.

## Online disjoint Region tick prototype

`loom.owned-regions` is an optional list of Region centers in `x,z` form and applies to every dimension. The disposable online runner assigns Region `100,100` to node A and `104,100` to node B; their 3×3 lock footprints and Moonrise `.mca` files do not overlap. Node A is also allowed to attempt `104,100` later so the harness can prove that the shared authority rejects an overlapping acquisition before chunk loading or a tick-start callback.

`loom-tick-probe <region-x> <region-z> [iterations [run-id]]` starts only after the complete lease footprint and local write fences are ready, then loads real chunks on the Level executor. Start/completion records include the run ID, owner, epoch, lease expiry, monotonic timestamp, and wall-clock timestamp. The runner also verifies lease renewal, unassigned-Region isolation, sidecar/coordinator outage behavior, and marked Moonrise writes that must not reach disk after failure.

For deterministic concurrency evidence, the runner sets `LOOM_TICK_PROBE_BARRIER_DIR`, `LOOM_TICK_PROBE_BARRIER_RUN=baseline`, and `LOOM_TICK_PROBE_BARRIER_PARTIES=2` only inside its temporary test environment. Both JVMs must report post-admission arrival in that directory before either baseline tick body continues. This is a test-only rendezvous proving overlapping guarded intervals, not a performance benchmark or a production barrier.

The command is:

```bash
scripts/test-online-region-ticks.sh /path/to/shreddedpaper-paperclip.jar /path/to/loom /path/to/java
```

## Real-player ordinary tick and save slice

The ordinary tick guard can also run a bounded real-player slice without enabling any no-player probe. Before POSTWORLD plugins, player connections, the first world save, and the ready announcement, the server admits each initial dimension's actual spawn Region when that center is locally owned; other configured centers remain on-demand. Admission uses the same lease and fence path as ticks. A join waits for its actual spawn footprint with bounded acquisition and is explicitly disconnected if that Region cannot be admitted. Empty-Region ownership failures remain isolated; losing admission for a Region containing players requests an orderly abnormal stop rather than silently freezing player and quit work.

The disposable acceptance runner starts two JVMs on the same fixed seed. Node A owns Region `100,100` and node B owns `104,100`, with disjoint 3×3 footprints. Two independent Java test-client processes use real loopback TCP handshake/login/configuration/play packets, move, and place a gold block through creative-inventory and item-use packets. They are not embedded-channel mock players and no console command performs the placement. Both players remain online during an ordinary `save-all flush` and then disconnect normally.

```bash
python3 -I scripts/test_real_player_gameplay.py /path/to/shreddedpaper-paperclip.jar /path/to/loom /path/to/java
```

The runner requires Overworld admission before `Done (` and checks persisted player tick statistics, player NBT position/inventory, and the exact target block in the Anvil chunk both online and after a normal stop. The audit waits only for asynchronous player-file writes; it does not retry a missing Region block and hide a Moonrise save failure. Outside the bounded player-session handoff below, player data remains node-local. Region checkpoints still exclude players and do not provide cross-Region consistency.

## WorldStore chunk journal pilot

The opt-in `loom.world-store-probe-enabled` experiment is only for disposable, empty servers with 8×8 Regions. It sends an explicitly selected `CHUNK_DATA` save to the shared primary and requires a durable receipt before finishing that probe write. The target reads the latest stored version under its own lease and materializes the chunk through Moonrise. No normal saves are redirected, and journal recovery does not rely on the source worker's Region files.

Run the isolated crash test with the local pilot build:

```bash
python3 -I scripts/test_worldstore_probe.py /path/to/shreddedpaper-paperclip.jar /path/to/loom /path/to/java
```

The runner uses a shared Region authority configured with a **separate** `--world-store` directory. It checks two fixture versions, abruptly stops the source JVM and the primary, restarts the primary, and checks the latest version in a second disposable world. Neither entity/POI data nor whole-Region restore is part of this pilot. See Loom's ADR 0010 for the save and retry contract.

## Full-Region snapshot pilot

The same isolated WorldStore probe can also save one complete 8×8 Region as a single immutable `moonrise-region-checkpoint-v1` payload. The manifest and all 64 chunk/entity/POI entries share one journal commit and one Region sequence; this is not 192 independent writes. Snapshot predecessors form their own chain while the commit sequence remains shared with the single-chunk journal. Payloads are limited to 64 MiB.

Set `loom.world-store-auto-save-interval-millis` and `loom.world-store-auto-save-regions: ["100,100"]` only in the disposable probe configuration. Both default to disabled. The Region list has the same all-dimensions meaning as `owned-regions`, with independent world/epoch/sequence state per dimension. Each task uses fixed delay and never overlaps itself. Capture and POI loading happen under the Region scheduler lock; checkpoint encoding and the storage RPC happen outside it. A new operation first proves that the local materialized baseline is the latest remote snapshot. An empty or older target must restore instead of capturing over that snapshot. A failed operation retains its original epoch, predecessor and exact bytes.

Restoration requires the exact next authority epoch, an initially empty target on its first materialization, and the real Moonrise unload/save/flush/reload lifecycle. Repeating the same version only verifies it and never appends a journal entry; a different version cannot overwrite an already materialized target. After controlled writes drain, the operation removes only its own armed authorizer and returns the Region to ordinary unfenced writes. An ownership loss still closes the fence instead of disarming it.

The console commands are `save-region`, `restore-region`, `region-status`, and the negative-only `stale-region`. An explicit retry of a completed save replays the same operation ID, predecessor and exact payload over RPC and requires the original receipt. `pause-region-auto-save`, `resume-region-auto-save`, and `stop-region-auto-save` are deterministic test controls, not production administration APIs.

Run the two-recovery acceptance test with Java 25 or newer:

```bash
python3 -I scripts/test_worldstore_region.py /path/to/shreddedpaper-paperclip.jar /path/to/loom /path/to/java
```

This is periodic checkpoint recovery, not continuous WAL, ordinary `save-all` interception, player/plugin-state migration, cross-Region consistency, automatic failover, or zero RPO/RTO. See Loom's ADR 0011 for the journal, lease-renewal, replay, and recovery boundaries.

## Startup Region recovery

On a disposable, no-player server, opt in by listing the Region centers to check at startup:

```yaml
loom:
  world-store-probe-enabled: true
  world-store-auto-restore-regions: ["100,100"]
  world-store-auto-restore-timeout-millis: 60000
```

An empty list disables startup recovery. The configured centers apply to all initial dimensions. The check runs after initial levels load, before POSTWORLD plugins, player connections, and ticking. If periodic auto-save is also enabled, its targets must all pass the startup check, and scheduling begins after the initial world save. This remains an isolated 8×8-Region experiment and must not be combined with other Loom probes or the ordinary tick guard.

- If neither the journal nor the target contains the Region, startup may continue without a restore or a journal append.
- An empty target can materialize a verified checkpoint at the exact next authority epoch and then verify it with Moonrise. Choose targets outside spawn and other preloaded areas.
- A nonempty target is never replaced: it can continue only if its persisted Region data matches the latest checkpoint. This read-only reuse does not append a new version. Entity comparison ignores only Bukkit's two world-UUID metadata fields and Spigot's runtime age; gameplay state remains strict. Attribute and permanent-modifier lists are compared by ID, not hash-map iteration order. A partial, divergent, or uncheckable target stops startup.

The startup budget is shared by all configured Regions, including lease contention and RPC retries. Expiry stops new recovery work but does not forcibly interrupt disk I/O already underway; shutdown waits for cleanup. The barrier is not a multi-Region transaction: a later failure can leave an earlier Region materialized, but the server does not become ready.

Run the acceptance test in disposable loopback worlds with Java 25 or newer:

```bash
python3 -I scripts/test_worldstore_startup_restore.py /path/to/shreddedpaper-paperclip.jar /path/to/loom /path/to/java
```

## Online-save performance notes (M3)

With online WorldStore write-through, the per-chunk local lease/epoch check happens inside the JVM, while the authoritative lease/epoch is still revalidated by the sidecar/authority inside CommitChunk's `WithWritableLease`; an unreachable sidecar must never become a silent local commit. Moonrise's I/O-thread default is conservative: `chunk-system.io-threads: -1` becomes 1, so every chunk save is serialized on that I/O thread. Configure it explicitly for the host in `config/paper-global.yml`:

```yaml
chunk-system:
  io-threads: 4   # recommended 4; 4–8 on larger hosts
  worker-threads: 4
```

- `io-threads` controls chunk save/load I/O concurrency; `worker-threads` controls compression/generation worker tasks. Size both to the host cores and shared-disk capability.
- Raising concurrency does not relax leases, epoch fencing, stale discard, or UNCONFIRMED failure semantics. Check the authority/WorldStore bbolt fsync capacity and RPC timeouts before raising it.
- Unchanged payloads take the local digest shortcut only after an authoritative `ReadRegionHead` lease/epoch/expiry check; an old owner, expired lease, or unreachable sidecar cannot become a silent local commit. The local authorizer also rejects expired leases as defense-in-depth.
- Optional online batching: set `loom.world-store-batch-commit-enabled: true` (default `false`), with `loom.world-store-batch-max-entries` (1–64, default 32) and `loom.world-store-batch-max-delay-millis` (0–100, default 2). It groups only same world/Region/epoch writes into one `CommitBatch` (≤64 entries / 4 MiB, one bbolt transaction and fsync) and requires `chunk-system.io-threads >= 2` (4+ recommended) to collect entries. A leader handles at most one batch per call and then hands leadership to the next waiting caller; it does not hold its `LoomWorldStoreOnline` 256-bucket hash-stripe lock (same-stripe keys serialize, so one batch only collects entries from distinct stripes) and Region read fence across multiple batches. Batch assembly and execution Errors complete every drained/in-flight waiter with an IOException and retire the lane; waiters are never left blocked holding locks. `FAILED_PRECONDITION` stays a stale discard, `ABORTED` falls back to the existing single-chunk conflict recovery, `UNAVAILABLE` retries once with the same operation IDs, and every other failure stays UNCONFIRMED. With the default `false` the single-chunk path is unchanged.
- In the original baseline, a 1232–1236-chunk shutdown save was limited by one I/O thread plus two ordered RPCs per changed chunk. Each chunk now has one CommitChunk, but still pays one bbolt transaction/fsync. JVM-side `CommitBatch` is the next throughput step.
- The startup log prints `Paper is using X worker threads, Y I/O threads`; online WorldStore READY also warns when the Moonrise I/O-thread count is below 4.

### Online WorldStore restore and persistent chunk tickets

- `minecraft:chunk_tickets` stays in the SavedData allowlist and is restored before the level is loaded. When online WorldStore (`loom.world-store-enabled: true`) is active, activation of the restored persistent tickets is deferred from `MinecraftServer.prepareLevel` until after every target Region was restored: `LOOM_WORLDSTORE_ONLINE_PERSISTENT_TICKETS_DEFERRED world=<w>` is logged instead of activating tickets during `Preparing level`, and `LOOM_WORLDSTORE_ONLINE_PERSISTENT_TICKETS_ACTIVATED world=<w>` is logged inside the restore barrier before `LOOM_WORLDSTORE_ONLINE_READY` and gameplay admission.
- Why: a restored forced ticket (for example chunk `800,800` at ticket level 31) loads a 5x5 area of persistent chunks during level preparation, which can make a Loom Region (for example `99,99`) loaded before `startAfterLevels`. `restoreRegion` must rewrite local files from the journal and fails closed with `online WorldStore startup cannot rewrite a loaded Region ...`; a crash during that failure can leave local-only chunks and a retry on the same world directory then fails closed with `local CHUNK_DATA data is missing from WorldStore at <x>,<z>`. Deferring ticket activation lets the restore rewrite local files first; the ticketed chunks then load from the restored files. The loaded-Region guard and the local-vs-journal check stay fail-closed and unchanged.
- Failure semantics: if the Region restore or ticket activation fails, startup sets `abnormalExit`, does not log READY and does not tick/admit players; tickets are not applied to a half-restored world.
- Retry/ops note: a failed startup that has not reached READY/ownership must not be retried on the same derived world directory. Archive each attempt's `server.log` (do not delete/overwrite it), and only for a standby that was never READY/owner clear its derived `world/`, WorldData markers, `session.lock` and activation-token state before a clean retry; never clear a world that was ever READY/owner. Otherwise fail fast instead of looping restarts. Non-online modes keep the vanilla ticket activation point in `prepareLevel`.

### Online WorldStore restore telemetry (t21 Phase 0)

Startup restore and failover measurements now log millisecond durations without changing any
fencing, ordering, or failure semantics. `LOOM_WORLDSTORE_ONLINE_RESTORE_BEGIN targets=<n>
centers=<...>` precedes the serial Region loop; each Region logs `LOOM_WORLDSTORE_ONLINE_RESTORE_REGION
world=<w> region=<x>,<z> duration_ms=<ms> total_ms=<ms>` (including Regions with no history) and Regions
with history log `LOOM_WORLDSTORE_ONLINE_RESTORED ... acquire_ms read_ms chunks_ms rewrite_ms duration_ms`;
`LOOM_WORLDSTORE_ONLINE_RESTORE_EMPTY` covers empty Regions and `LOOM_WORLDSTORE_ONLINE_FORCE_HANDOFF ...
duration_ms=<ms>` records the ForceHandoff RPC latency. `LOOM_WORLDSTORE_ONLINE_READY ... restore_ms=<ms>`
adds the total restore budget and `LOOM_GAMEPLAY_ADMISSION_DONE targets=<n> duration_ms=<ms>` marks
completed startup tick admission. All durations use the JVM monotonic clock; existing key=value fields
are preserved for log parsers. This telemetry is observational: product-side takeover measurements must
use these anchors (and failover-supervisor timing fields) rather than test-orchestration SSH timings.

## WorldData level.dat publish and startup restore

An opt-in slice publishes the single global world `level.dat` through Loom's WorldData journal after ordinary saves and restores the authoritative latest copy before the world data is first read. It is **disabled by default**:

```yaml
loom:
  world-data-enabled: false
  world-data-world: "minecraft:overworld"
  world-data-restore-fallback-enabled: false
  world-data-saveddata-enabled: false
  world-data-saveddata-extra-allowlist: []
  world-data-max-pending-publishes: 64
  world-data-max-pending-bytes: 67108864
  world-data-publish-threads: 4
```

- The local sidecar must be reachable on loopback and started **before** the JVM; `node-id` is required. The WorldStore reads/writes are authorized by the spawn Region `(world-data-world,0,0)` lease, so this node must be able to acquire and hold that anchor lease. A node that is not the anchor owner fails closed by default rather than stealing ownership.
  - The anchor lease is held by a dedicated keeper: startup restore and publish each acquire and immediately renew it (Loom `Acquire` does not extend an existing TTL), and a background heartbeat renews it before `renewal-margin-millis` / `lease-duration-millis` expires. Renewal failures, expiry, owner/state changes or an epoch change mark the anchor lost (`LOOM_WORLD_DATA_ANCHOR_LOST`), drop the local lease and fail closed until a fresh lease is granted. An unexpired previous grant is fenced with `ForceHandoff` only when `Acquire` returns `FAILED_PRECONDITION`/`ABORTED`; Loom authorizes that call only when the coordinator placement designates this node as the anchor owner. `renewal-margin-millis` must be positive and no greater than `lease-duration-millis`, and `renewal-interval-millis` must be no greater than the margin and less than the lease duration. When the Loom Region runtime is present the renewed lease is also adopted into its lease table.
- Upgrade the coordinator and every sidecar to a Loom build with the WorldData RPCs before enabling this switch. The store must be on schema v2 (the WorldData hardening release); do not downgrade those binaries after the store has been upgraded. As with the Loom schema runbook, do not start an old PR53-only binary against an existing v1+feature/manifest library before a new binary has migrated it.
- **Publish:** the save-all hook runs in `DedicatedServer.saveAllChunks` after `super.saveAllChunks` (global `level.dat`, SavedData and chunks already written) and before the save-complete notification. When `super.saveAllChunks` returns `false` (including a failed global/per-dimension SavedData flush publication) no new `level.dat` metadata is published (`LOOM_WORLD_DATA_PUBLISH_SKIPPED reason=save_all_failed`) and the hook returns `false`; `saveAllChunks` returns `savedChunks && worldDataSaved`, so a failed local save cannot be masked by a successful publication. The autosave path in `MinecraftServer.tickServer` writes `level.dat` through `saveGlobalData(false)` without going through `DedicatedServer.saveAllChunks`; that path now publishes the exact successfully written `level.dat` asynchronously (`afterGlobalSave`), while a failed `level.dat` write publishes nothing. The exact on-disk bytes are captured on the caller thread. `flush=true` (`/save-all flush`, initial save and shutdown flush) submits to the bounded publisher pool and waits for the result (including SavedData publications); failure makes `saveAllChunks` return `false` and `/save-all flush` reports failure. `world-data-publish-threads` (default 4, range 1..16) bounds concurrent publisher workers: distinct target files (different world/name) may publish in parallel, while publishes for the same target are strictly ordered; setting 1 reproduces the legacy single-threaded publish order. Flush captures are prioritised over older asynchronous captures and are accepted beyond the normal queue bounds so a full async queue cannot reject a flush; their wait budget scales with the captures queued ahead of them. A queued flush is also a cross-target barrier: while any flush capture is queued or in flight, no new asynchronous capture starts on another target, and a queued flush for a target that still has an earlier publish in flight is dispatched as soon as that publish completes. `flush=false` (automatic saves) captures the same bytes and queues a bounded background publish: repeated saves of the same file coalesce to the latest bytes and share one completion, while new asynchronous keys beyond `world-data-max-pending-publishes` (default 64) or total queued bytes beyond `world-data-max-pending-bytes` are rejected (`LOOM_WORLD_DATA_PUBLISH_QUEUE_REJECTED`) and return `false`; a `flush=true` save waits for the latest coalesced capture. Disk saving is not replaced or blocked by the RPC, and background failures are logged and retained for retry. Shutdown drops queued async captures (reporting the real dropped count), waits boundedly for an in-flight publication, completes dropped captures as failed and closes every anchor keeper independently. Existing player-data save/publication barriers are unchanged. When `world-data-enabled=false`, the legacy `level.dat` write return/exception semantics are preserved; the per-storage write serialisation fix applies in both enabled and disabled modes, while atomic SavedData writes/publication only run when SavedData replication is enabled.
- Every commit uses the SHA-256 checksum, per-`level.dat` CAS `previousSequence` from the authoritative head, the world-wide `version`/`writtenEpoch` receipt, a fresh nonzero 16-byte `operationId`, and the authoritative `(world-data-world,0,0)` epoch. If the remote head already has the same checksum as the local save, no new version is created and the local marker is aligned to that receipt (`LOOM_WORLD_DATA_PUBLISH_SKIPPED reason=already_current`).
- **UNCONFIRMED / conflict semantics:** `DEADLINE_EXCEEDED`, `UNAVAILABLE`, `UNKNOWN`, `CANCELLED`, `INTERNAL` and `RESOURCE_EXHAUSTED` leave the exact operation pending; the marker is not advanced. The next publish first reads the authority: if the operation committed, it resolves from the receipt; if `level.dat` is absent it retries the same `operationId`, `previousSequence` and exact payload (idempotent replay), never generating a replacement operation for an ambiguous write. `ABORTED`/`ALREADY_EXISTS` are version conflicts, `FAILED_PRECONDITION`/`PERMISSION_DENIED` are fencing/lease failures, and other rejections are definitive failures; these clear the pending operation and fail closed. A pending operation that cannot be resolved (for example the authority head moved to different content) blocks publication until operator intervention or restart. On restart, pending state is not persisted; the restore comparison and local checksum decide fail-closed rather than pretending the write succeeded.
- **Restore:** the hook is in `Main` after the level access/lock is created and before `level.dat` is first read (that is earlier than `DedicatedServer.loadLevel`). Through the local sidecar it acquires the same spawn anchor lease, reads `ReadWorldHead` and then `ReadWorldData`, validates the receipt against the head and checksum, and compares it with the local applied marker (`.loom-world-data-level.properties`, format 1: world/name, version, sequence, checksum, writtenEpoch and writerNodeId) and the actual SHA-256 of `level.dat`.
- Restore outcomes:
  - no remote record and no local file/marker: fresh world, skip (`LOOM_WORLD_DATA_RESTORE_SKIPPED reason=no_remote_fresh`);
  - remote present, no marker and no local file: restore; remote present, no marker, local checksum equals remote: initialize the marker and skip; untracked different local bytes are a conflict;
  - valid marker, local checksum equals the marker and remote version is newer with different checksum: restore; if only the world revision advanced with the same checksum, update the marker and skip;
  - same version with different receipt metadata/checksum, local version ahead of remote, a missing local file with a valid marker, local bytes not matching the marker, an invalid marker, or a malformed remote receipt are all fail-closed; an authentication/lease denial is fail-closed too;
  - a marker older than the remote while the local bytes already equal the remote checksum (for example a crash between atomic replacement and marker write) recovers the marker and skips;
  - `world-data-restore-fallback-enabled: true` permits using a preserved local `level.dat` only when the authority is unavailable or has no remote `level.dat`, and only when the marker is absent or valid and matches the local checksum. It never overrides a detected version/content conflict, an invalid marker, corrupt local/remote data or an authorization failure.
- **Atomic local write:** the remote payload is written to a temp file and fsynced; the previous regular `level.dat` is copied to a fsynced temp and atomically moved to `level.dat_old`; the new temp is atomically moved to `level.dat`; the marker is written atomically after the data. `level.dat` is never left partially written. Temporary files are removed on failure. A crash between the data move and marker move is repaired by the marker-recovery branch above; a corrupt or conflicting state fails closed and preserves the local evidence.
- Logs use `LOOM_WORLD_DATA_PUBLISHED`, `LOOM_WORLD_DATA_PUBLISH_SKIPPED`, `LOOM_WORLD_DATA_PUBLISH_UNCONFIRMED`, `LOOM_WORLD_DATA_PUBLISH_CONFLICT`, `LOOM_WORLD_DATA_PUBLISH_FENCED`, `LOOM_WORLD_DATA_PUBLISH_FAILED`, `LOOM_WORLD_DATA_PUBLISH_QUEUE_REJECTED`, `LOOM_WORLD_DATA_PUBLISH_QUEUE_COALESCED`, `LOOM_WORLD_DATA_ANCHOR_LOST`, `LOOM_WORLD_DATA_SHUTDOWN`, `LOOM_WORLD_DATA_RESTORED`/`LOOM_WORLD_DATA_RESTORE_SKIPPED`, `LOOM_WORLD_DATA_RESTORE_FALLBACK` and `LOOM_WORLD_DATA_RESTORE_FAILED` with world/version/sequence/checksum/epoch/operation fields as applicable.

### WorldData level.dat operator runbook

1. Back up the world directory (`level.dat`, `level.dat_old`, `.loom-world-data-level.properties`) and the Loom WorldStore before enabling this slice or upgrading the binaries. A marker is an applied-version record, not a backup.
2. Start the local sidecar (and coordinator/authority) first. Upgrade **all** coordinator and sidecar nodes together to a WorldData-capable Loom build and schema v2 before enabling `world-data-enabled`; never downgrade after upgrade. Do not start a PR53-only binary against an existing v1+feature/manifest library before new-binary migration.
3. Enable only on the node that owns the spawn Region anchor `(world-data-world,0,0)`; do not use force-handoff or placement tricks to steal the anchor. Keep the switch off on probes/isolated tests unless the test supplies an authority.
4. First run with a disposable world: verify `LOOM_WORLD_DATA_PUBLISHED` after `/save-all flush`, stop and restart, verify `LOOM_WORLD_DATA_RESTORE_SKIPPED reason=applied`, then test a newer remote version on a second node and verify `LOOM_WORLD_DATA_RESTORED` and `level.dat_old`.
5. If restore fails with `LOOM_WORLD_DATA_RESTORE_FAILED`, stop and inspect the marker, local bytes, `level.dat_old`, the authority head/read receipt and logs. Do not delete the marker or overwrite `level.dat` blindly. For local-ahead/corrupt/conflict cases, choose a backup or an authority recovery path and record the decision.
6. For `PUBLISH_UNCONFIRMED`, keep the same operation pending (same process) and let the next save read/resolve it; do not edit the marker. On restart, let restore decide: matching remote bytes recover, conflicting content fails closed. For `PUBLISH_SKIPPED`, no new version was needed.
7. `flush=true` failures are reported (including `/save-all flush`); `flush=false` failures are logged and retried on the next save. Monitor both.
8. The base switch covers the global `level.dat`; setting `world-data-saveddata-enabled: true` adds the fixed SavedData allowlist described below. Dynamic maps, command storage, plugin PDC, RecipeManager/migration files, chunk/entity/POI payloads and player data are still **not** covered; back them up separately and do not describe this as whole-world replication. Real 4-node NAS failover/kill-9 validation is a later M3 acceptance step.

### WorldData SavedData allowlist (opt-in)

`world-data-saveddata-enabled: true` (default `false`, and inert when `world-data-enabled` is `false`) publishes a fixed set of SavedData files using the same per-`(world,name)` engine as `level.dat`. Each file has its own WorldData name, marker, sequence, checksum, pending operation and version; **saves are per-file, not a cross-file transaction** (per-file RPO only). Deletes and renames are not replicated (WorldData has no delete/tombstone RPC).

- **World key and name mapping:** the global `world/data` directory uses the `world-data-world` key (default `minecraft:overworld`) with names relative to the world root (for example `data/minecraft/world_clocks.dat`). Each dimension's `dimensions/<ns>/<path>/data` directory uses the **dimension identifier as its world key** (for example `minecraft:the_nether`, `minecraft:the_end`) and names such as `dimensions/minecraft/the_nether/data/minecraft/game_rules.dat`. The `level.dat` marker/name format is unchanged.
- **Built-in allowlist (M2):** global `minecraft:world_clocks`, `minecraft:scoreboard`, `minecraft:custom_boss_events`, `minecraft:random_sequences` and `minecraft:stopwatches` (under `data/minecraft/*.dat`); per dimension `minecraft:game_rules`, `minecraft:weather`, `minecraft:world_clocks`, `minecraft:world_border`, `minecraft:ender_dragon_fight`, `minecraft:raids`, `minecraft:wandering_trader`, `minecraft:scheduled_events`, `minecraft:chunk_tickets`, `minecraft:world_gen_settings`, `paper:level_overrides` and `paper:metadata` (under `dimensions/<dim>/data/<namespace>/<path>.dat`). Dynamic `maps/*`, `command_storage`, plugin `paper:persistent_data_container` (PDC), metadata/migration/non-SavedData files are excluded by default because their names are unbounded/dynamic or are plugin state. `world-data-saveddata-extra-allowlist` may add fixed ids as `global:<namespace>:<path>` or `dimension:<namespace>:<path>`; syntax and path segments are validated at startup, and map-style names are only included when explicitly listed.
- **Anchors:** every world key needs its own `(world,0,0)` anchor lease held and renewed by the keeper. The global key uses `(world-data-world,0,0)`; `minecraft:the_nether` and `minecraft:the_end` SavedData therefore require this node to hold `(minecraft:the_nether,0,0)` and `(minecraft:the_end,0,0)` leases. The Loom protocol hard-codes the `(world,0,0)` anchor, not the dimension spawn Region; production placement must assign those `(0,0)` anchor footprints to the owner node. Dimension identifiers containing `/` cannot be represented as a WorldData world key and fail startup below fail-closed when SavedData is enabled. Missing/denied leases fail restore and publication closed.
- **Restore order:** `level.dat` is restored in `Main` before first read; the **overworld** dimension's allowlisted SavedData (including `world_gen_settings.dat`, which `Main`/`LevelStorageSource.getLevelDataAndDimensions` reads from `dimensions/minecraft/overworld/data` while loading level data) is restored in the same `Main` restore hook right after `level.dat` and **before** any level data read, `WorldFolderMigration` or `getLevelDataAndDimensions` (the later `PaperWorldLoader` restore for the overworld is idempotent, and a fresh node reads back the authoritative remote `world_gen_settings.dat` instead of regenerating it from `server.properties`); allowlisted global SavedData is restored in the `MinecraftServer` constructor **before** the global `SavedDataStorage` is created (and before anything reads it); other dimensions' allowlisted SavedData is restored in `PaperWorldLoader.getWorldInfoAndData` **before** `WorldFolderMigration` / `loadWorldData` / `loadWorldGenSettings`. SavedData never uses the `world-data-restore-fallback-enabled` switch: an unreachable sidecar/authority, missing remote record with a local file, marker-ABSENT local file with different remote content, invalid marker, bad NBT/checksum or conflict refuses startup. A completely fresh file (no local file, no marker, no remote record) is skipped.
- **Validation and local write:** remote payloads must be 1..16 MiB, match the head/receipt checksum and parse as gzip-compressed NBT with a `data` compound (an existing but empty `data: {}` compound is valid); invalid payloads are never written locally and never advance the marker. Restore writes a temp file, fsyncs it, and atomically renames (atomic rename required; no non-atomic fallback), preserving the previous local file as `<file>.loom-backup`; corrupt local files are preserved and additionally copied to `<file>.loom-quarantine-<millis>`. Markers are `.loom-world-data-<filename>.properties` next to each file (`level.dat` keeps `.loom-world-data-level.properties`) and store `format=1`, `world`, `name`, `version`, `sequence`, `checksum`, `writtenEpoch`, `writerNodeId` and `size`; an old `level.dat` marker without `size` is still accepted. Marker `size`/checksum comparison is performed after fetching the remote head: if a crash left a newer local payload (even of a different length) whose checksum equals the remote payload while the marker still records the previous version, the marker is recovered instead of failing `local_corrupt`.
- **Publish:** the patched `SavedDataStorage` serializes the exact bytes, writes atomically, and only calls the publisher after the local write succeeds. Adjacent save cycles are serialized per storage: write tasks are created only after the previous `pendingWriteFuture` completes, so an older snapshot can never overwrite a newer local file (or be committed after it). When SavedData replication is enabled, a write failure, publication failure or queue rejection re-marks the data dirty; asynchronous publication futures are tracked, a failed async publish re-marks the saved data dirty and logs `LOOM_WORLD_DATA_SAVED_ASYNC_FAILED`, and the next save cycle (including `saveAndJoin()`) reapplies a worker-thread failure before collecting dirty data. `saveAndJoin()` now also waits for previously scheduled (still unfinished) write cycles, waits for their in-flight async publications, retries dirty data with `flush=true`, and reports failure if a prior async publication failed. `flush=true` (`saveAndJoin`, `/save-all flush`, shutdown) truly waits for Loom publication (not only local write + enqueue) and propagates failure so save-all reports failure; `flush=false` (automatic saves) uses the bounded coalescing queue. When `world-data-saveddata-enabled=true`, every SavedData written by the patched `SavedDataStorage` — including non-allowlisted local-only files such as `maps/*`, `command_storage` and plugin PDC — goes through the same temp-file + fsync + strict atomic rename path, and a local write failure re-marks that data dirty and makes the save (including `saveAndJoin()` / `/save-all flush`) report failure instead of only logging; publication is still limited to allowlisted ids, so non-allowlisted files never touch the network. When SavedData is disabled the original pre-Loom write path, swallowed IOException, return values and exception semantics are preserved (including the legacy `saveDataTag` return behavior when WorldData is disabled). `UNCONFIRMED`/pending state is tracked per `(world,name)`, so one file's pending operation does not block other files.
- **First enable / baseline:** there is no automatic baseline mode in this slice. Enabling SavedData on an existing world whose allowlisted local files have no matching marker/remote record fails restore closed; use a fresh world (files published as they are first written), pre-seed the Loom WorldData entries, or move the allowlisted files aside after a full backup before first start. Never enable `world-data-restore-fallback-enabled` to work around this for SavedData; that flag only applies to `level.dat`.

## Standby activation gate prototype (t21 Option A)

`loom.standby-enabled: true` (default false) starts a pre-warmed standby JVM that pauses at the beginning of the early `Main` restore hook (`LoomWorldData.restoreBeforeWorldLoad`) **before** `level.dat`/SavedData restore, level-data/`WorldStem` read, `MinecraftServer` construction, level loading, WorldStore restore, authority RPCs and tick/gameplay admission. `LOOM_STANDBY_WAITING` is logged while waiting. Prototype only; do not enable on an existing or public server.

```yaml
loom:
  standby-enabled: false
  standby-activation-file: loom-standby.activation
  standby-poll-millis: 200        # 50..5000
```

- While waiting, the standby performs no authority/WorldStore RPC and no tick/admission. A `session.lock` created by `validateAndCreateAccess` at the call site is the only prototype exemption from zero world-directory writes; it is released when the standby stops.
- Activation is a local token file (atomic write, e.g. tmp + rename; keep it outside the world directory) with `key=value` lines: `protocol_version=1`, `node_id`, `owner_node_id` (both equal `loom.node-id`), `unit`, `placement_generation` (>=1), `expected_lease_epoch` (>=0), `activation_nonce` (32-64 lowercase hex), `issued_at_ms`, `ttl_ms` (1..3600000).
- The gate claims the token atomically (`.claim-<uuid>`), validates it, and consumes it (`.consumed-<nonce>`); consumed nonces are appended to `<token-file>.used` with FileChannel.force(true) plus a best-effort parent-directory fsync; an unreadable existing `.used` file fails activation closed (rather than treating the nonce set as empty) so a standby restart within the TTL rejects a replayed token (`reason=replayed_nonce`). It then logs `LOOM_STANDBY_ACTIVATION_ACCEPTED`/`LOOM_STANDBY_ACTIVATED` and continues with the normal restore and startup path. Invalid/expired/wrong-node/wrong-owner/wrong-unit/replayed tokens log `LOOM_STANDBY_ACTIVATION_REJECTED reason=...` and are moved aside (`.rejected-<millis>`) without activating. The token only opens the gate: placement/epoch authority is still enforced by the existing acquire/ForceHandoff/restore paths, and a non-owner fails closed.
- `loom.standby-unit` (default `main-region`) must match the token `unit`; `loom.standby-wait-timeout-millis` (default 0 = wait until activation/process stop; max 86400000) logs `LOOM_STANDBY_TIMEOUT` and fails when exceeded; `loom.standby-wait-log-interval-millis` (default 30000) emits periodic `LOOM_STANDBY_WAITING`. `loom.standby-activation-file` must be outside the real world directory (`LevelStorageAccess.getLevelPath(ROOT)`, symlinks resolved; validated at startup). After activation a JVM shutdown hook logs `LOOM_STANDBY_ACTIVATION_FAILED stage=post_main exit_before_ready=true` if the process exits before `LoomGameplayAdmission` completes.
- Any restore failure after activation logs `LOOM_STANDBY_ACTIVATION_FAILED stage=main_restore` and propagates (nonzero exit); there is no local tick/write fallback. The gate is not an authenticated agent protocol yet: the prototype harness/operator writes the token. Negative cases (pre-activation zero authority/write checks, stale/duplicate/dual-standby, partition, rollback, final9 ordering, strict SavedData/E1) are listed in `logs/m3-fast-failover-design.md`.


### Signed standby activation tokens (Phase 2b, opt-in)

- `loom.standby-require-signature: true` rejects unsigned `protocol_version=1` tokens (`reason=signature_required`).
- `loom.standby-trust-keys` lists `key_id=<base64 raw 32-byte Ed25519 public key>` entries. Signed `protocol_version=2` tokens carry `coordinator_node_id`, `placement_revision`, `authority_epoch`, `key_id` and `signature` (hex Ed25519 over `loom-standby-activation-v2` + the fixed field order). The gate reports `signature_key_unknown`, `signature_invalid`, `coordinator_node_id`, `coordinator_mismatch` (when `loom.standby-coordinator-id` is set), `placement_revision` or `authority_epoch` for malformed/untrusted tokens.
- For signed v2 tokens the gate persists `<token>.state` (`generation`, `epoch`, `placement_revision`, `coordinator_node_id`, `nonce`) and rejects `stale_generation` (`placement_generation <= last`) and `stale_epoch` (`authority_epoch < last`); an unreadable/corrupt state fails startup closed. Unsigned v1 tokens keep the prototype semantics (TTL, used nonce, claim/consume); they are not subject to the state monotonicity check.
- `expected_lease_epoch` remains advisory (`0` from the supervisor); authority Acquire/ForceHandoff/WorldStore/WorldData still enforce placement/lease/epoch after activation. Signing binds coordinator-authorized placement_revision and generation; a coordinator/authority read-only verification RPC is a later Phase 2b step.
- Defaults/trust boundary: `standby-require-signature` defaults to `false` (unsigned v1 prototype tokens accepted); `standby-coordinator-id` empty accepts any signed coordinator value; `<token>.state` is a local durability/monotonicity file outside the world directory, not a security boundary against a same-user writer (signature prevents token forgery, state prevents stale replay). `authority_epoch` is currently `0` and `placement_revision` is not compared locally against coordinator metadata; do not treat these as authority-verified values. Old gates reject signed v2 tokens with `protocol_version`.

## Limits

This is **not yet a distributed world implementation**. It does not continuously replicate live chunks, entities, block entities, players, bulk SavedData or plugin state; the opt-in WorldData slice covers the global `level.dat` and, when explicitly enabled, the fixed SavedData allowlist above (per file, not atomically across files). Independent world directories do not become a shared world-store merely because two JVMs tick disjoint Regions. Two JVMs must not tick the same Region or overlapping tick footprints concurrently, and cross-Region consistency is not provided. Ownership cleanup can wait for active commit RPCs bounded by the configured RPC timeout; this prototype does not guarantee world-tick latency or production watchdog behavior during outages.

The SavedData publish queue defaults are sized for the built-in allowlist: `world-data-max-pending-publishes: 64` covers 5 global plus 12 per-dimension files for three dimensions (41 keys). `world-data-max-pending-bytes: 67108864` is the memory-safety bound for queued asynchronous payloads (41 files averaging about 1.5 MiB); an asynchronous capture beyond either bound is rejected, re-marked dirty and published by the next flush, while `flush=true` captures bypass both bounds and are prioritised so `/save-all flush` and shutdown cannot be rejected by a full async queue. A single SavedData file larger than 16 MiB cannot be published (it stays dirty and makes flush fail); exclude it from the allowlist or reduce it.

The tick-probe setting is for isolated tests only and must remain disabled on public or production servers.

## Verification

The Loom repository's Go and Java integration tests cover lease acquisition, renewal, release, epoch fencing, concurrent writes, and control-plane transfer state. The ShreddedPaper smoke test launches a real paperclip in a temporary world, executes a real Region tick with nine leases, stops the sidecar, and verifies that a subsequent tick fails without a false completion notification.

Issue #2's inherited registry initialization failure has been fixed at the test bootstrap boundary. The full inherited and Loom suites now run together instead of stopping at the old `max_health` cascade; see the baseline-recovery evidence below. Historical CI records may still mention the previous 107 failures.

### Real-player ordinary gameplay evidence (2026-12-14)

The final acceptance used Loom `1bfe79d77ab6717fb6a4fc3236161b016be44f39`, paperclip SHA-256 `6aa6aed44b57c0d6284805376a8829baaccae8ddfd2b735abf13c5d80ca877a2`, and the paperclip-compatible vanilla jar SHA-256 `d052f14d7a173734fba553711e5b570162e2f2a313267ee31a21b975a679be64`. Both sidecars completed an authenticated acquire/renew/release preflight. A and B then announced Overworld readiness at epoch 1 for Regions `100,100` and `104,100` before `Done (`.

Two independent TCP clients completed login, configuration, PLAY, teleport confirmation, and player-loaded notification, then moved and placed gold through creative-inventory/item-use packets. A was `LoomGameplayA` (`8d7b5c01-dfa4-36a8-9e83-51780610b3ff`) at `12806,101,12806`; B was `LoomGameplayB` (`5868c968-aaae-380b-9b2d-d361c25bffcd`) at `13318,101,12806`. Both stayed online during ordinary `save-all flush` and disconnected normally.

Read-only disk audits passed online and after normal shutdown. A's play time was 107 online and 370 after stop; B's was 149 and 402. Player NBT position and gold inventory, exact target block state, and statistics all matched. No authorization failure, stale discard, closed/unfenced write, off-main failure, tick probe, or WorldStore probe/auto-save was present. Every disposable process and temporary directory was removed.

A separate single-JVM crossing acceptance used one real TCP player from `12926.5,101,12804.5` to `12930,101,12806`. The observer reported membership from `100,100` to `101,100` with `fromCount=0` and `toCount=1`, and both Regions were `node-a` epoch-1 LEADERs. Player Pos in NBT belonged to `101,100`, gold was exact in chunk `808,800`, and play time grew from 107 online to 1470 after normal stop. Exactly one post-disconnect quit record matched the player's UUID and destination and proved absence from both source and destination. No position correction, reverse/duplicate membership, transfer, ownership failure, or forbidden tick/storage condition occurred.

Both final gameplay acceptances ran sequentially on the same host; production lease and RPC deadlines were not relaxed. The final full Java regression passed **10,394 server tests (22 skipped) with zero failures/errors**, and the focused Loom suite passed **102 tests**. The 35 acceptance-harness regression tests passed, including strict quit evidence and process-group cleanup after launcher exit. Loom's Go race suite and vet passed, and the region-client suite passed 23 tests. This proves only the bounded two-player ordinary-tick/save slice and the adjacent same-JVM crossing slice, not player migration, a replicated shared world-store, cross-Region consistency, production performance, public networking, or automatic failover.

### Real-player A→B session handoff evidence (2026-12-14)

The bounded `loom.player-migration-enabled` experiment transfers a player session without moving a Region. It requires synchronous player saves, an operator-only loopback command, an Overworld source in Region `100,100`, and a target in Region `104,100` whose complete 3×3 footprint is already owned and ticking on B. The source respawn point is reset to B's default. Root vehicles and nonempty ender-pearl references are rejected. No production authentication, automatic failover, shared world-store, or arbitrary-Region migration is provided.

Run the acceptance on disposable worlds with Java 25 or newer:

```bash
python3 -I scripts/test_real_player_migration.py --vanilla-jar /path/to/mojang_26.3.jar /path/to/shreddedpaper-paperclip.jar /path/to/loom /path/to/java
```

The runner enables the coordinator's independent player-session store and both sidecar proxies. One real client process, `LoomMigrateA` (`333126e9-7d55-3df5-bdc9-317937ed5bb8`), placed gold on A, remained connected through source quiescence and `SEALED`, then followed the vanilla transfer to B with TRANSFER intent. B validated the original snapshot, mapped its world UUID and destination, restored all three player files, reported `TARGET_READY`, and admitted the committed session. The same client process placed the second gold block on B. No Region ownership was transferred.

Play time grew from 107 on A to 2397 online on B and 2765 after B stopped. B's position, gold inventory, statistics, and exact second block passed online and after-stop disk audits; A had no second block. A's playerdata, stats, and advancements were byte-identical after transfer and after stop. The complete sequence was `SEALED → TARGET_READY → COMMITTED → TRANSFER → ADMITTED`, with one UUID and no ordinary login or client restart. All disposable processes, worlds, and temporary files were removed.

The acceptance used Loom `e25d9969101b5961c8163ad1b8c53ec0f24b1294` and paperclip SHA-256 `3bb5cd938ae4995fc1a6ac95b05a45d0d9bba33d9ead374a0d197c6b370233db`. The full Loom suite passed **149 tests with zero failures/errors/skips**. The 36 existing harness regressions and 67 migration anti-fake/order regressions passed. Loom's Go race suite, vet, and 31 Java bridge tests passed. An ordinary dual-JVM gameplay acceptance also passed with the final build. This is evidence for a same-host, offline-mode, two-JVM player-session handoff only—not physical multi-machine availability, production authentication, seamless HA, or a shared world.

### Startup recovery evidence (2026-12-11)

The startup runner used three disposable dimensions and loopback-only identities. A reported `LOOM_WORLDSTORE_STARTUP_MISSING` in all three dimensions, reached `LOOM_WORLDSTORE_STARTUP_COMPLETE targets=3` before `Done (`, and saved epoch 1/sequence 1. B started before A's lease drained, restored v1 at epoch 2 in every dimension, then saved sequence 2. Fresh A restored v2 at epoch 3, and the same local world restarted with `reused=true` and no `COMMITTED` record. Every restored dimension had exactly 64 occupied Region-file slots.

The divergent and partial target cases exited 70 with `LOOM_WORLDSTORE_STARTUP_FAILED`, no `Done`, no commit, and unchanged target `.mca` hashes. Payload and truncated-database copies were rejected by primary integrity checks. Java startup with unavailable authority used a 5000 ms recovery timeout and exited 70 with no `Done`; these are explicitly reported as unavailable-authority failures, not as an observed RPC `DATA_LOSS`. The final runner reported `PASS` and removed every process and temporary directory.

The final complete Java regression passed **10,362 server tests (22 skipped) and 22 client tests with zero failures/errors**. The focused Loom suite passed **70 tests with zero failures/errors/skips**, including recursive passenger metadata, attribute-map ordering, malformed Anvil inputs and startup policy. Acceptance paperclip SHA-256: `860631b63d4ffa4e3be59b008053a77bbf36d3f7061c44f366d6be0dbe261d85`.

### WorldStore single-chunk crash recovery (2026-12-11)

The local Paperclip build passed the dual-JVM WorldStore runner. A saved stone at epoch 1, sequence 1, then gold at sequence 2. After SIGKILL of A and of the primary, the primary reopened the same journal. B began without the target region file, acquired epoch 2, and verified the gold block twice. Both restores came from epoch 1, sequence 2. B shut down cleanly, and the runner removed the disposable worlds. This covers the explicit chunk probe, not normal automatic saves or whole-world recovery.

### Registry and test-baseline recovery (2026-12-11)

The test bootstrap now initializes the complete ShreddedPaper defaults before Minecraft bootstrap, preventing an interrupted first registry load from cascading into unbound `max_health` holders. `PaperTestPlugin` supplies a valid legacy plugin description for synchronous dependency handling, and `TickThread.isShutdownThread()` returns false when no server exists rather than dereferencing null. These changes preserve production behavior while allowing the inherited tests to exercise their real assertions.

After rebuilding and applying the formal patches, `:loom-control:test` and `:shreddedpaper-server:test` passed together: **10,349 server tests with zero failures/errors and 22 skipped, plus 22 client tests with zero failures/errors**. `createPaperclipJar` also passed; the verification paperclip SHA-256 is `1787b587587f31740f0fbc601573f8e0da6ac5d5f284a5e889e10496c7886c47`. The protocol submodule includes Loom #23's pending-future race fix, which passed its own CI and 100 targeted repetitions.

### Full-Region automatic recovery evidence (2026-12-11)

The local Java 25 acceptance run used paperclip SHA-256 `ec40554ec3f026a50f84296c3b600f9514bbf864fb4e61d0645350fb93540a5c`. Loom passed `go test -race ./...`, `go vet ./...`, and all three command builds; the Java bridge passed 21 tests, and ShreddedPaper passed 57 focused Loom tests. The legacy single-chunk dual-JVM crash runner also passed on this paperclip.

In the full-Region runner, A automatically committed epoch 1, sequence 1. After the primary was killed and restarted on the same authenticated loopback endpoint, two explicit RPC replays of the same operation ID, predecessor and exact payload returned sequence 1. B acquired epoch 2, restored all 64 chunks twice, and verified the unique named entity, the chest containing a diamond, and HOME POI. The first restore wrote the snapshot and the repeat reported `reused=True`; the Overworld `.mca` header contained exactly the expected 64 occupied slots. A's epoch-1 write was rejected with `FAILED_PRECONDITION` and did not advance the sequence.

B then automatically committed epoch 2, sequence 2. Automatic admissions were stopped before the audit, and B was killed without an extra sequence. A fresh recovery JVM acquired epoch 3, restored sequence 2 twice with all 64 chunks and the same fixture checks, and added no snapshot. The final audit contained A={1}, B={2}. Byte-corrupted payload and truncated-database copies were both rejected during primary startup; neither produced a successful restore. Every JVM, sidecar and primary was reaped and the temporary directories were removed.

This verifies the explicit periodic-snapshot pilot on disposable loopback worlds. It does not establish continuous WAL, lost-receipt resolution after an epoch change, player/plugin migration, public/NAT behavior, automatic failover, production performance, or zero RPO/RTO.

### Online disjoint-tick evidence (2026-12-10)

Clean-runner build [48572305237](https://github.com/WeaveryMC/ShreddedPaper/actions/runs/48572305237) completed Apply Patches, Build, and paperclip upload for commit `80f3cd9`. Its inherited suite reported 147 tests with 107 known registry initialization failures; no Loom-focused test failed. The acceptance paperclip had SHA-256 `a78da4942094ba89559e41908f11e9668052f7a0f48f472b6e4bbe7c2f788898`.

The full `scripts/test-online-region-ticks.sh` run matched 24 real post-admission tick pairs across disjoint Regions `100,100` and `104,100`, with a two-process barrier proving overlap. Both nodes extended their lease expiry without changing epoch 1. The contended Region was rejected before loading/start, and the unassigned Region did not crash the chunk system. After sidecar and coordinator outages, real queued-epoch Moonrise writes at chunks 832,800 and 800,800 returned `AUTHORIZATION_FAILED/REGION_CLOSED`, with no disk marker, no stale-metric increase, and `authorization_lease_expired=false`. No main-thread dispatch error or pre-outage epoch-0 closed write was found, and cleanup returned 0 after removing processes and temporary files.

This is disjoint-footprint loopback evidence only. It does not establish a shared world-store, same-Region concurrency, cross-Region consistency, public/NAT behavior, production performance, or automatic failover.

### Checkpoint evidence (2026-12-09)

Clean-runner build [48215958605](https://github.com/WeaveryMC/ShreddedPaper/actions/runs/48215958605) completed Apply Patches, Java compilation, and paperclip packaging. Its inherited suite reported 113 tests with 107 initialization failures from the known unbound `minecraft:max_health` registry value; packaging was kept as a separate successful step rather than hiding those failures.

Two independent runs of `scripts/test-checkpoint-probe.sh` on the resulting paperclip each created a fresh disposable world and reported:

```text
LOOM_CHECKPOINT_RESTORED world=minecraft:overworld region=RegionPos[100, 100] chunks=64 epoch=2 fixture=verified staleWritesDiscarded=1
```

The runs verified chest/block state and contents, named entity restoration, POI, stable chunk data, entity identity sets, and rejection of the injected old-epoch write at the real Moonrise commit boundary. This is single-JVM, isolated-world evidence only, not a cross-JVM world handoff or production readiness claim.

### Ordered two-JVM evidence (2026-12-10)

Clean-runner build [48399501593](https://github.com/WeaveryMC/ShreddedPaper/actions/runs/48399501593) completed Apply Patches, Build, and paperclip Upload for commit `f55dcb8`. The inherited suite reported 114 tests with 107 failures from the known unbound `minecraft:max_health` registry initialization; `loom-control` tests ran, but the inherited suite is not claimed as passing.

Multiple independent normal runs of `scripts/test-migration-probe.sh` on this paperclip completed the full handoff. The final fixed-seed run reported `chunks=64`, `fixture_verified=true`, `commit_outcome=COMMITTED`, and `commit_marker_present=true` on the target, followed by `LOOM_MIGRATION_COMPLETE` with `epoch=2 owner=node-b`. The retired source then reported `LOOM_MIGRATION_STALE_PROBE` with `commit_outcome=STALE_DISCARDED` and `marker_absent=true`. After the coordinator was stopped, the target's real write reported `LOOM_MIGRATION_COMMIT_PROBE` with `commit_outcome=AUTHORIZATION_FAILED`, `marker_absent=true`, and `authorization_lease_expired=false`.

The final `--corrupt-checkpoint` run changed the source payload so its SHA-256 no longer matched metadata. The target rejected it with `DATA_LOSS`; the source could not complete because the target receipt was absent, and its old-epoch authorization failed as stale. A real marked source write was then stale-discarded without reaching disk. No restore, completion, receipt, or successful write was reported.

A later regression using the `85a859b` paperclip repeated the full A→B→A→B sequence. Plans advanced through epochs 2, 3, and 4 with alternating owners; every target restored 64 chunks with `fixture_verified=true` and a real `COMMITTED` marker, checkpoint checksums matched, and each retired source reported `STALE_DISCARDED` with no marker. The independent corruption regression again produced `DATA_LOSS`, no restore receipt, no source completion, and a real stale source write rejection.

These tests used independent temporary worlds with the same fixed seed to model one shared world, plus independent ports, binaries, and checkpoint stores. Processes and temporary files were cleaned on exit. The evidence does not cover public NAT paths, continuous replication, player/plugin state migration, automatic failover, zero RPO/RTO, or production readiness.

### Player-data restore safety and operator runbook (2026-12-21)

Replicated player data now validates a local applied marker against the actual three files (`players/data/<uuid>.dat`, stats and advancements) before skipping a restore. The marker (`world/players/data/.loom-player-replication/<uuid>.properties`) records `version`, `checksum`, `sourceNodeId`, `statsPresent`, `advancementsPresent`, and `pending`. A `pending=true` marker is written when the save path captures new local files and is replaced by the published marker only after the authority `PutPlayerData` succeeds; `pendingMarkerIsNewer` prevents an older in-flight publish from replacing a newer pending capture. The pending marker records the real authority base version (`knownVersion`, which may be `0` for a brand-new player), not a forged `1`; `inspectMarker` accepts version `0` only for pending markers. On login a remote version not newer than the pending base (including the normal crash window where authority is still at that base with old content) is `SKIP_PENDING_LOCAL_AHEAD`; a strictly newer remote with an identical checksum updates the marker; a strictly newer remote with different content (for example base `0` versus another owner's published v1) is `LOCAL_PENDING_CONFLICT` and fails closed.

New/updated configuration under `loom:`:

- `player-data-restore-fallback-enabled` default `false` (production fail-closed). When explicitly enabled, only an explicitly recognized corrupt snapshot (decode/checksum/size failure) is quarantined and may fall back to the authority previous version, preserved local files, or a fresh player start. Permission/fence/ownership errors, unsupported record/snapshot formats, and stale-owner conditions always fail closed.
- `player-data-backup-retention` default `5` (clamped 1-50); old per-player `.loom-player-backups` directories and `.loom-player-quarantine` records are pruned atomically after new records, with failed deletions counted/logged.

Recovery semantics: `restoreFallback` revalidates the current ACTIVE session owner and epoch before every fallback admission (and `handleInvalidRemoteSnapshot` revalidates both `Query` and `QueryPlayerData` current owner/epoch/state). `GetPreviousPlayerData` only downgrades on `NOT_FOUND`; `FAILED_PRECONDITION`, `PERMISSION_DENIED`, `ABORTED`, `UNAUTHENTICATED`, `INVALID_ARGUMENT`, `INTERNAL`, transport and client validation errors stay fail-closed. A valid local marker whose version is at least the remote/previous version is preferred over fallback; a pending local marker is preserved when the remote is not newer than its base, a strictly newer remote with an identical checksum updates the marker, and a strictly newer remote with different content (including base 0 versus remote v1) fails closed for operator review. The client-invalid fallback path also runs `decideRestore` against the authority metadata, so invalid/pending local conflicts are not overwritten by previous/local fallback; a previous snapshot with an unsupported format version/flags fails closed. Replication login restore also remaps the restored player-data NBT from the source world identity to the target level that matches the source `Dimension` (`overworld`/`nether`/`end`/custom by identifier): `Dimension`, `world`, `WorldUUIDMost`/`WorldUUIDLeast` become the target level's values while saved position/rotation, stats, advancements and inventory are preserved. A missing target dimension, invalid source structure, `RootVehicle`, or non-empty `ender_pearls` fails closed without previous/local fallback; when source and target world identity already match, the snapshot bytes are restored unchanged. Because the mapped local NBT differs from the authority snapshot checksum, the marker keeps the authority `checksum` for version decisions and an optional `localChecksum` for validating the restored files; old markers default `localChecksum` to `checksum`. An invalid marker at or ahead of the remote version is treated as local-ahead-or-corrupt and is preserved (fail-closed), never overwritten by an older remote.

Operator/upgrade checklist:

1. Back up `world/players/data` (including `.loom-player-replication`, `.loom-player-backups`, `.loom-player-quarantine`) before changing nodes or rules.
2. Upgrade all ShreddedPaper/Loom components together; old markers without `pending`/presence fields remain valid through the checksum check. Existing `format 1` authority records still require the Loom upgrade runbook; this change does not migrate them.
3. If login is blocked with `LOCAL_AHEAD_OR_CORRUPT`, `LOCAL_PENDING_CONFLICT`, or `LOCAL_CONFLICT`: stop the node, inspect the quarantine/backup copies and local files, and decide whether to keep local data, restore a backup, or recover a previous authority version. Do not delete the marker blindly.
4. `player-data-restore-fallback-enabled: false` (default) is the safe production posture. Enable it only for a controlled recovery window; `local_preserved`/`fresh_start` may carry older or empty progress, and the next save CAS-updates the authority record. `fresh_start` backs up and removes orphan stats/advancements/`.dat_old` before admitting the new player.
5. `local_preserved` validates that the local `.dat` (and optional stats/advancements) can be read before admitting; an unreadable local file fails closed for operator action.
6. Quarantine uses a companion `.properties` committed before the `.snapshot`; an orphan `.properties` without a snapshot is cleaned during pruning. Backups/quarantine remain under `world/players/data` in this slice; they are not a backup substitute.

## Join warmup (t49)

`loom.join-warmup-enabled` (default `false`; enable explicitly for A/B), `loom.join-warmup-radius` (default `2`, 0..4) and `loom.join-warmup-worlds` (default only `minecraft:overworld`) add PLAYER_SPAWN tickets asynchronously after gameplay admission/READY around the spawn chunk of each admitted spawn Region (the same ticket kind PrepareSpawnTask uses for the first joining player; radius 2 = 5x5 = 25 chunks per target), moving initial join chunk loading into the interval while the node waits for entry traffic. Only admitted targets in the configured worlds are warmed (non-owned Regions are never loaded) and READY is not delayed. `LOOM_JOIN_WARMUP_DONE loaded/chunks/waited_ms/completed/reason` reports completion (bounded 15s wait, never fails); players far from those spawn chunks are not warmed (a later player-position/snapshot extension can cover them). Logs: `LOOM_JOIN_WARMUP_SCHEDULED/TICKET/TICKETS/FAILED/SKIPPED/DONE`; `LOOM_PLAYER_DATA_RESTORE_TIMING player=... total_ms=... lock_wait_ms=...` adds sub-second restore timing.
