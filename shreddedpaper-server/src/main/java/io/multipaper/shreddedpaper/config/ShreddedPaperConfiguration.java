package io.multipaper.shreddedpaper.config;

import io.papermc.paper.configuration.ConfigurationPart;
import org.spongepowered.configurate.objectmapping.meta.Comment;

import java.util.List;
import java.util.Set;

@SuppressWarnings({ "InnerClassMayBeStatic" })
public class ShreddedPaperConfiguration extends ConfigurationPart {

    public static final String HEADER = """
            This is the main configuration file for ShreddedPaper.
            There's quite alot to configure. Read the docs for more information.

            Docs: https://github.com/MultiPaper/ShreddedPaper/blob/main/SHREDDEDPAPER_YAML.md\s
            """;

    private static ShreddedPaperConfiguration instance;

    public static ShreddedPaperConfiguration get() {
        return instance;
    }

    static void set(ShreddedPaperConfiguration instance) {
        ShreddedPaperConfiguration.instance = instance;
    }

    public Loom loom;

    public class Loom extends ConfigurationPart {
        @Comment("Experimental local tick guard. This does not replicate chunks or entities between JVMs.")
        public boolean enabled = false;
        @Comment("Operator-only integration-test hook. Never enable on a public or production server.")
        public boolean tickProbeEnabled = false;
        @Comment("Isolated Region checkpoint experiment. Never enable on an existing world.")
        public boolean checkpointProbeEnabled = false;
        @Comment("Two-JVM ordered checkpoint handoff experiment. Never enable on an existing world.")
        public boolean migrationProbeEnabled = false;
        @Comment("Isolated real-player session handoff experiment. Requires synchronous player saves; never enable on a public server.")
        public boolean playerMigrationEnabled = false;
        @Comment("Replicate complete player-data snapshots to the Loom player-session authority on player saves and restore newer snapshots from another source node on join. Requires a --player-sessions sidecar, coordinator --player-session-store plus --coordinator-metadata (Region placement/live-lease authorization for Claim/Takeover/PutPlayerData), and optimizations.writePlayerSavesAsync=false. Cannot be combined with player-migration-enabled; login runs an owner/epoch gate (Query/Claim or Acquire/Takeover) before reading remote data and publishes with expected-version CAS and the player's current Region.")
        public boolean playerDataReplicationEnabled = false;
        @Comment("Opt-in recovery when a replicated player-data snapshot is explicitly corrupt (decode/checksum/size failure): quarantine it and allow the authority previous version, preserved local files, or a fresh start instead of failing login forever. Default false keeps fail-closed behavior for production data safety; enable only with operator awareness of the data rollback tradeoff.")
        public boolean playerDataRestoreFallbackEnabled = false;
        @Comment("Maximum number of restore-backup and quarantined-snapshot records kept per player (clamped to 1-50). Older records are pruned after each new backup or quarantine.")
        public int playerDataBackupRetention = 5;
        @Comment("Isolated single-chunk and full-Region WorldStore crash experiments. Never enable on an existing world.")
        public boolean worldStoreProbeEnabled = false;
        @Comment("""
                Online shared WorldStore for ordinary chunk, entity and POI saves. Requires Loom
                enabled, a non-empty owned-regions allowlist and a reachable sidecar. Existing
                worlds fail closed unless local Region data matches the journal; owned Regions
                must be unloaded at startup (do not include spawn/preloaded Regions in this slice).
                Player data, level metadata, plugin state and automatic ownership handoff are not
                covered yet. Do not combine with the probe auto-save/auto-restore settings.
                """)
        public boolean worldStoreEnabled = false;
        @Comment("""
                Publish world/level.dat to the Loom WorldData journal after save-all, and restore the
                authoritative latest level.dat before the world data is first read. Default false.
                Requires a reachable local sidecar, a non-empty node-id, and the spawn Region
                (world-data-world,0,0) lease for the authorization anchor; the sidecar must start
                before the JVM. The default fail-closed restore refuses conflicts, invalid markers
                and missing local data. SavedData data/*.dat, plugin state and chunk payloads are
                not covered by this switch. Sidecar/coordinator must be upgraded to a Loom build
                with the WorldData RPCs and store schema v2 before enabling this on existing data.
                """)
        public boolean worldDataEnabled = false;
        @Comment("World-data world key for level.dat and its spawn Region (0,0) authorization anchor. Defaults to the overworld dimension.")
        public String worldDataWorld = "minecraft:overworld";
        @Comment("Allow startup to keep a valid preserved local level.dat when the sidecar/authority is unavailable or has no level.dat yet. Default false (fail-closed). Version conflicts, invalid markers, corrupt local data and remote/auth rejection always fail closed regardless of this flag.")
        public boolean worldDataRestoreFallbackEnabled = false;
        @Comment("""
                Also replicate the fixed SavedData allowlist through Loom WorldData. Built-in global
                files (world/data): world_clocks, scoreboard, custom_boss_events, random_sequences,
                stopwatches. Built-in per-dimension files (dimensions/<ns>/<path>/data): game_rules,
                weather, world_clocks, world_border, ender_dragon_fight, raids, wandering_trader,
                scheduled_events, chunk_tickets, world_gen_settings, paper:level_overrides,
                paper:metadata. 5 global + 12 per dimension = 41 queue keys for three dimensions;
                world-data-max-pending-publishes defaults to 64 to cover that set. Default false.
                Requires world-data-enabled=true; when world-data-enabled is false this flag has no
                effect. SavedData restore never uses marker-ABSENT or offline fallback and refuses
                startup on conflicts, bad data or an unreachable sidecar. The overworld dimension's
                SavedData (notably world_gen_settings) is restored during the early Main startup
                restore because it is read while loading level data. Each file is an independent
                (world,name) entry: cross-file saves are not atomic. When enabled, every SavedData
                file written by SavedDataStorage - including non-allowlisted local-only files such
                as maps/*, command_storage and plugin PDC - uses the atomic temp-file+fsync+rename
                write and propagates a local write failure (re-marks dirty and makes the save return
                false); only allowlisted ids are published, and non-allowlisted files stay local.
                """)
        public boolean worldDataSaveddataEnabled = false;
        @Comment("""
                Optional extension of the built-in SavedData allowlist. Each entry is
                'global:<namespace>:<path>' or 'dimension:<namespace>:<path>' and must be a fixed
                SavedData identifier (for example 'dimension:minecraft:raids'). Entries are added to
                the built-in global or per-dimension allowlist; dynamic names such as maps/* are not
                enabled automatically. Default empty.
                """)
        public Set<String> worldDataSaveddataExtraAllowlist = Set.of();
        @Comment("""
                Standby activation gate prototype (t21 Option A). When true the server pauses in the
                early Main restore hook (before level.dat/SavedData restore, level data read,
                MinecraftServer construction, level loading, WorldStore restore and gameplay admission)
                and waits for a local activation token produced after placement/epoch authorization.
                While waiting it performs no authority/WorldStore RPC, no world-directory write (a
                session.lock created by validateAndCreateAccess before the hook is exempt) and no
                tick/admission. Prototype only; default false.
                """)
        public boolean standbyEnabled = false;
        @Comment("Local activation token file for loom.standby-enabled (atomic write recommended; keep it outside the world directory).")
        public String standbyActivationFile = "loom-standby.activation";
        @Comment("Polling interval in milliseconds while waiting for standby activation (50-5000).")
        public int standbyPollMillis = 200;
        @Comment("Unit name that the standby activation token must match.")
        public String standbyUnit = "main-region";
        @Comment("Maximum standby activation wait in milliseconds; 0 waits until activation or process stop (max 86400000).")
        public long standbyWaitTimeoutMillis = 0;
        @Comment("Interval in milliseconds between periodic LOOM_STANDBY_WAITING log lines (1000-3600000).")
        public long standbyWaitLogIntervalMillis = 30000;
        @Comment("Require signed protocol_version=2 standby activation tokens. Unsigned v1 tokens are rejected when true (prototype default false).")
        public boolean standbyRequireSignature = false;
        @Comment("Trusted Ed25519 public keys for signed activation tokens, as key_id=<base64 raw 32-byte public key> entries.")
        public Set<String> standbyTrustKeys = Set.of();
        @Comment("Optional expected coordinator_node_id for signed activation tokens; empty accepts any signed value.")
        public String standbyCoordinatorId = "";
        @Comment("Maximum number of distinct metadata files retained in the asynchronous WorldData publish queue. The built-in SavedData allowlist is 5 global files plus 12 per-dimension files, so 3 dimensions (overworld/nether/end) use 41 keys; the default 64 covers that set. The queue coalesces repeated saves of the same file to the latest exact bytes; new asynchronous keys beyond this bound are rejected/fail-closed. Flush publications are prioritised and wait for drain outside this bound.")
        public int worldDataMaxPendingPublishes = 64;
        @Comment("Maximum total bytes retained in the asynchronous WorldData publish queue (default 64 MiB). Replacing the same file reuses its slot; newly queued files beyond this bound are rejected/fail-closed.")
        public int worldDataMaxPendingBytes = 64 * 1024 * 1024;
        @Comment("""
                Maximum number of concurrent Loom WorldData/SavedData publisher workers (1-16).
                Independent files (distinct world/name targets) may publish in parallel while the same
                target remains strictly ordered. 1 keeps the legacy single-threaded publish order;
                4 is the default and allows save-all flush bursts to overlap their per-file RPCs.
                """)
        public int worldDataPublishThreads = 4;
        @Comment("Enable the read-only loopback PR A GlobalWorldDataReadiness HTTP endpoint. Default false; loopback bind only, bearer token file required, no writes.")
        public boolean readinessEnabled = false;
        @Comment("Loopback listen address for readiness HTTP (host:port, e.g. 127.0.0.1:25100; port 0 for tests). Non-loopback is rejected.")
        public String readinessListen = "127.0.0.1:25100";
        @Comment("Path to a 32+ character bearer token file owned by the current user with no group/other permissions (0600). Rotation requires restart.")
        public String readinessTokenFile = "";
        @Comment("""
                Group online WorldStore chunk writes into per-Region CommitBatch requests (same
                world/Region/epoch, one bbolt transaction/fsync per batch). Default false keeps
                the single-chunk commit path. Effective batching requires chunk-system.io-threads
                >= 2 (4+ recommended); batches are bounded by 64 entries and 4 MiB, wait up to
                world-store-batch-max-delay-millis, and fall back to the existing single-chunk
                path on conflicts. Fail-closed semantics are unchanged.
                """)
        public boolean worldStoreBatchCommitEnabled = false;
        @Comment("Maximum entries per online WorldStore CommitBatch request (1-64; protocol maximum 64).")
        public int worldStoreBatchMaxEntries = 32;
        @Comment("Maximum time in milliseconds a batch leader waits to collect concurrent chunk writes (0-100).")
        public int worldStoreBatchMaxDelayMillis = 2;
        @Comment("""
                Maximum attempts (including the first request) for idempotent retry of
                UNAVAILABLE/DEADLINE_EXCEEDED batch CommitBatch RPCs using the same operation IDs,
                previous sequences and payloads (1-5). Each attempt is bounded by loom.rpc-timeout-millis;
                failures after the final attempt stay UNCONFIRMED/fail-closed.
                """)
        public int worldStoreBatchMaxAttempts = 2;
        @Comment("""
                Asynchronously warm the admitted spawn Region centers with PLAYER_SPAWN tickets
                after gameplay admission/READY, so the first joining player does not pay the
                initial chunk-load cost. Only the spawn centers admitted for this node are warmed
                (non-owned Regions are never loaded); the task never delays READY. Players far
                from those centers are not pre-warmed. Default false (enable explicitly for A/B;
                one overworld radius-2 warmup loads a 5x5 chunk square around the spawn chunk of
                each admitted target, 25 chunks).
                """)
        public boolean joinWarmupEnabled = false;
        @Comment("Radius in chunks (0-4) around the spawn chunk of each admitted target for join warmup. Default 2.")
        public int joinWarmupRadius = 2;
        @Comment("Worlds eligible for join warmup (default only minecraft:overworld). Leave empty to disable warming without disabling the feature.")
        public Set<String> joinWarmupWorlds = Set.of("minecraft:overworld");
        @Comment("Fixed delay between complete Region snapshots in milliseconds. Zero disables automatic snapshots.")
        public long worldStoreAutoSaveIntervalMillis = 0;
        @Comment("Region centers formatted as 'x,z' in every dimension. Empty disables automatic snapshots.")
        public Set<String> worldStoreAutoSaveRegions = Set.of();
        @Comment("Region centers formatted as 'x,z' in every initial dimension. Empty disables startup recovery.")
        public Set<String> worldStoreAutoRestoreRegions = Set.of();
        @Comment("Shared startup recovery budget in milliseconds, including lease retries. In-flight storage cleanup may outlast it.")
        public int worldStoreAutoRestoreTimeoutMillis = 60_000;
        @Comment("""
                Optional Region ownership allowlist. Each entry is a Region center formatted as 'x,z'.
                Empty keeps the default behavior of ticking every Region. When non-empty, only the
                listed Region centers may tick, in every dimension (Overworld, Nether and End), and
                every other Region is treated as not assigned to this node: it never ticks, ticks
                never load or spawn for it, and a direct tick probe for it fails without crashing.
                This is a local tick guard, not a world-store replication mechanism.""")
        public Set<String> ownedRegions = Set.of();
        public String checkpointDirectory = "loom-checkpoints";
        public String nodeId = "";
        public String sidecarAddress = "127.0.0.1:50051";
        public int leaseDurationMillis = 10000;
        public int renewalIntervalMillis = 2000;
        public int renewalMarginMillis = 2000;
        public int tickSafetyMarginMillis = 250;
        public int acquisitionTimeoutMillis = 10000;
        public int rpcTimeoutMillis = 2000;
    }

    public Multithreading multithreading;

    public class Multithreading extends ConfigurationPart {

        public int threadCount = -1;
        public int regionSize = 8;
        public boolean runUnsupportedPluginsInSync = true;
        public boolean allowUnsupportedPluginsToModifyChunksViaGlobalScheduler = true;

    }

    public Optimizations optimizations;

    public class Optimizations extends ConfigurationPart {

        public int entityActivationCheckFrequency = 20;
        public boolean disableVanishApi = false;
        public boolean disableLocatorBar = true;
        public boolean useLazyExecuteWhenNotFlushing = true;
        public boolean processTrackQueueInParallel = true;
        public boolean flushQueueInParallel = true;
        public int maximumTrackersPerEntity = 500;
        public long trackerFullUpdateFrequency = 20;
        public long purgeStaleTicketsFrequency = 20;
        public boolean writePlayerSavesAsync = true;
        public ChunkPacketCaching chunkPacketCaching;

        public class ChunkPacketCaching extends ConfigurationPart {

            public boolean enabled = true;
            public boolean useSoftReferences = true;
            public long expireAfter = 1200;

        }

    }


}
