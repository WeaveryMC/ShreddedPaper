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

This experiment does not transfer data between JVMs, restore players or plugin state, provide a shared world-store commit fence, or prove automatic failover. `LastUpdate` and `InhabitedTime` are excluded from chunk comparison because normal ticking can change them. Dynamic block-entity configuration is checked through the controlled chest fixture rather than bytewise across the whole Region; entity verification checks type/UUID identity sets, while the named-entity fixture checks its detailed state.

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
