package io.multipaper.shreddedpaper.loom;

import mc.weavery.loom.region.RegionId;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LoomGameplayAdmissionTest {
    @Test
    void restrictedTargetsContainOnlyOwnedSpawnCenters() {
        List<LoomGameplayAdmission.WorldSpawn> worlds = List.of(
                new LoomGameplayAdmission.WorldSpawn("minecraft:overworld", 100, 100),
                new LoomGameplayAdmission.WorldSpawn("minecraft:the_nether", 104, 100),
                new LoomGameplayAdmission.WorldSpawn("minecraft:the_end", 108, 100));

        List<RegionId> targets = LoomGameplayAdmission.startupTargets(worlds,
                Set.of(new LoomGameplayAdmission.Center(100, 100),
                        new LoomGameplayAdmission.Center(104, 100)));

        assertEquals(List.of(new RegionId("minecraft:overworld", 100, 100),
                new RegionId("minecraft:the_nether", 104, 100)), targets);
    }

    @Test
    void nonSpawnConfiguredCenterRemainsOnDemand() {
        List<RegionId> targets = LoomGameplayAdmission.startupTargets(List.of(
                new LoomGameplayAdmission.WorldSpawn("world", 100, 100)),
                Set.of(new LoomGameplayAdmission.Center(100, 100),
                        new LoomGameplayAdmission.Center(104, 100)));
        List<RegionId> attempted = new ArrayList<>();

        List<LoomGameplayAdmission.Ready> ready = LoomGameplayAdmission.admitAll(targets, "node-a", target -> {
            attempted.add(target);
            return CompletableFuture.completedFuture(7L);
        }, ignored -> { });

        assertEquals(List.of(new RegionId("world", 100, 100)), targets);
        assertEquals(targets, attempted);
        assertEquals(1, ready.size());
    }

    @Test
    void unownedSpawnProducesNoTargetsAndEmptyAdmissionIsNoOp() {
        List<RegionId> targets = LoomGameplayAdmission.startupTargets(List.of(
                new LoomGameplayAdmission.WorldSpawn("minecraft:overworld", 0, 0),
                new LoomGameplayAdmission.WorldSpawn("minecraft:the_nether", 0, 0)),
                Set.of(new LoomGameplayAdmission.Center(100, 100),
                        new LoomGameplayAdmission.Center(104, 100)));
        AtomicInteger acquisitions = new AtomicInteger();
        List<LoomGameplayAdmission.Ready> published = new ArrayList<>();

        List<LoomGameplayAdmission.Ready> ready = LoomGameplayAdmission.admitAll(targets, "node-a", target -> {
            acquisitions.incrementAndGet();
            return CompletableFuture.failedFuture(new IllegalStateException("must not acquire"));
        }, published::add);

        assertTrue(targets.isEmpty());
        assertTrue(ready.isEmpty());
        assertEquals(0, acquisitions.get());
        assertTrue(published.isEmpty());
    }

    @Test
    void unrestrictedTargetsUseEachInitialDimensionsOwnSpawnCenter() {
        List<RegionId> targets = LoomGameplayAdmission.startupTargets(List.of(
                new LoomGameplayAdmission.WorldSpawn("world", 0, 0),
                new LoomGameplayAdmission.WorldSpawn("world_nether", 104, 100),
                new LoomGameplayAdmission.WorldSpawn("world_the_end", -7, 12)), Set.of());

        assertEquals(List.of(new RegionId("world", 0, 0), new RegionId("world_nether", 104, 100),
                new RegionId("world_the_end", -7, 12)), targets);
    }

    @Test
    void duplicateInitialDimensionFailsBeforeAdmission() {
        assertThrows(IllegalStateException.class, () -> LoomGameplayAdmission.startupTargets(List.of(
                new LoomGameplayAdmission.WorldSpawn("world", 0, 0),
                new LoomGameplayAdmission.WorldSpawn("world", 1, 1)), Set.of()));
    }

    @Test
    void footprintOverflowFailsBeforeAnyAcquisitionOrPublication() {
        AtomicInteger acquisitions = new AtomicInteger();
        List<LoomGameplayAdmission.Ready> published = new ArrayList<>();
        List<RegionId> targets = List.of(new RegionId("world", 100, 100),
                new RegionId("world", Integer.MAX_VALUE, 100));

        assertThrows(IllegalArgumentException.class, () -> LoomGameplayAdmission.admitAll(targets, "node-a",
                target -> {
                    acquisitions.incrementAndGet();
                    return CompletableFuture.completedFuture(1L);
                }, published::add));

        assertEquals(0, acquisitions.get());
        assertTrue(published.isEmpty());
    }

    @Test
    void failedTargetPublishesNoPartialReadyRecordsAndDoesNotOpenLaterTargets() {
        List<RegionId> targets = List.of(new RegionId("world", 100, 100),
                new RegionId("world", 104, 100), new RegionId("world", 108, 100));
        List<RegionId> attempted = new ArrayList<>();
        List<LoomGameplayAdmission.Ready> published = new ArrayList<>();

        assertThrows(CompletionException.class, () -> LoomGameplayAdmission.admitAll(targets, "node-a", target -> {
            attempted.add(target);
            if (target.x() == 104) {
                return CompletableFuture.failedFuture(new IllegalStateException("lease denied"));
            }
            return CompletableFuture.completedFuture((long) target.x());
        }, published::add));

        assertEquals(targets.subList(0, 2), attempted);
        assertTrue(published.isEmpty(), "a partial startup must not be visible as gameplay-ready");
    }

    @Test
    void successfulAdmissionPublishesOneMachineReadableRecordPerTarget() {
        List<RegionId> targets = List.of(new RegionId("world", 100, 100),
                new RegionId("world", 104, 100));
        List<String> published = new ArrayList<>();

        List<LoomGameplayAdmission.Ready> ready = LoomGameplayAdmission.admitAll(targets, "node-a",
                target -> CompletableFuture.completedFuture(target.x() == 100 ? 7L : 11L),
                admitted -> published.add(admitted.logRecord()));

        assertEquals(2, ready.size());
        assertEquals(List.of(
                "LOOM_GAMEPLAY_READY world=world region=100,100 owner=node-a epoch=7",
                "LOOM_GAMEPLAY_READY world=world region=104,100 owner=node-a epoch=11"), published);
    }

    @Test
    void joinRejectsMissingRuntimeAndNonOwnedRegionWithExplicitReason() {
        assertEquals(LoomGameplayAdmission.JoinDecision.RUNTIME_MISSING,
                LoomGameplayAdmission.joinDecision(false, false));
        assertEquals(LoomGameplayAdmission.JoinDecision.NOT_OWNED,
                LoomGameplayAdmission.joinDecision(true, false));
        assertTrue(LoomGameplayAdmission.JoinDecision.NOT_OWNED.reason().contains("migration is unsupported"));
        assertEquals(LoomGameplayAdmission.JoinDecision.ADMIT,
                LoomGameplayAdmission.joinDecision(true, true));
    }

    @Test
    void occupiedRegionFailsStopWhileEmptyRegionRemainsIsolated() {
        assertEquals(LoomGameplayAdmission.FailureAction.ISOLATE_EMPTY_REGION,
                LoomGameplayAdmission.failureAction(0));
        assertEquals(LoomGameplayAdmission.FailureAction.FAIL_STOP_PLAYERS,
                LoomGameplayAdmission.failureAction(1));
        assertEquals(LoomGameplayAdmission.FailureAction.FAIL_STOP_PLAYERS,
                LoomGameplayAdmission.failureAction(4));
        assertThrows(IllegalArgumentException.class, () -> LoomGameplayAdmission.failureAction(-1));
    }
}
