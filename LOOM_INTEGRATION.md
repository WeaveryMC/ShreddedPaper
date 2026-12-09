# Loom Region tick-control prototype

Loom is an experimental distributed Minecraft server project. This integration is unrelated to the Fabric Loom Gradle plugin.

The optional `loom` configuration in `shreddedpaper.yml` connects ShreddedPaper to a local Loom sidecar. It is disabled by default.

## Implemented scope

- Acquire and renew leases for the complete 3×3 Region footprint of a tick, off tick threads.
- Recheck the exact locked Region set immediately before the real `_tickRegion` body.
- Reject missing, expired, standby, migrating, wrong-owner, and stale-epoch leases.
- Preserve failed tick futures instead of treating them as successful completion.
- Support namespaced world IDs such as `minecraft:overworld`; storage paths escape the namespace separator.
- A disabled-by-default, console-only `loom-tick-probe` command for isolated tick integration tests.

Start the development sidecar from the pinned Loom protocol repository, then configure `loom.enabled` and a matching `loom.node-id`. The sidecar must use loopback gRPC.

## Isolated Region checkpoint probe

The separate, default-off `loom.checkpoint-probe-enabled` setting enables a console-only checkpoint experiment without enabling the tick guard or requiring a sidecar. Use it only in a disposable world with no players.

`/loom-checkpoint-probe restore <region-x> <region-z>` loads a complete 8×8 Region, captures chunk/block-entity, entity-slice, and POI NBT with a versioned SHA-256 checkpoint file, changes a deterministic chest/named-entity/POI fixture, and restores through Moonrise's real unload, ordered save, and reload lifecycle. The probe also pauses an injected old-epoch write at the Moonrise commit boundary and requires it to be discarded after the epoch advances. The commit hook is used only by this explicit probe.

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

## Limits

This is **not yet a distributed world implementation**. It does not replicate live chunks, entities, block entities, players, or plugin state. It does not fence all asynchronous Minecraft storage I/O, and a local Region store is not a cluster-wide authority. Do not tick the same world on two JVMs with this prototype.

The tick-probe setting is for isolated tests only and must remain disabled on public or production servers.

## Verification

The Loom repository's Go and Java integration tests cover lease acquisition, renewal, release, epoch fencing, concurrent writes, and control-plane transfer state. The ShreddedPaper smoke test launches a real paperclip in a temporary world, executes a real Region tick with nine leases, stops the sidecar, and verifies that a subsequent tick fails without a false completion notification.

The inherited Paper registry test suites currently fail during initialization on the unchanged upstream baseline as well. That failure remains visible in CI and is not represented as a Loom test pass.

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

These tests used independent temporary worlds with the same fixed seed to model one shared world, plus independent ports, binaries, and checkpoint stores. Processes and temporary files were cleaned on exit. The evidence does not cover public NAT paths, continuous replication, player/plugin state migration, automatic failover, zero RPO/RTO, or production readiness.
