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

## Limits

This is **not yet a distributed world implementation**. It does not replicate live chunks, entities, block entities, players, or plugin state. It does not fence all asynchronous Minecraft storage I/O, and a local Region store is not a cluster-wide authority. Do not tick the same world on two JVMs with this prototype.

The tick-probe setting is for isolated tests only and must remain disabled on public or production servers.

## Verification

The Loom repository's Go and Java integration tests cover lease acquisition, renewal, release, epoch fencing, concurrent writes, and control-plane transfer state. The ShreddedPaper smoke test launches a real paperclip in a temporary world, executes a real Region tick with nine leases, stops the sidecar, and verifies that a subsequent tick fails without a false completion notification.

The inherited Paper registry test suites currently fail during initialization on the unchanged upstream baseline as well. That failure remains visible in CI and is not represented as a Loom test pass.
