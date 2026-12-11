package io.multipaper.shreddedpaper.loom;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BooleanSupplier;

/**
 * Thread-safe local epoch state, deliberately independent of Minecraft objects.
 *
 * <p>Every Region has a dedicated read/write fence. Storage commits take the read lock before
 * validating their captured epoch, and activation takes the write lock before advancing it. The
 * lock therefore closes the check-then-write window: an activation either happens completely
 * before a commit validates (the commit is then stale) or waits until the active commit has
 * finished writing and reported its outcome.</p>
 *
 * <p>Acquisition order is fixed and must be preserved by callers:</p>
 * <ol>
 *     <li>Any probe-gate wait, without holding a Region fence lock.</li>
 *     <li>The Region fence read lock, held through the storage write and its outcome.</li>
 *     <li>The Region fence write lock for activation, only when the calling thread holds no read
 *     fence for the same Region.</li>
 * </ol>
 *
 * <p>Locks are never removed while this table is alive. A Region fence is a small object and a
 * bounded world has a bounded number of Regions, so retaining it avoids unsafe reuse races and
 * keeps activation and commit ordering valid for the lifetime of the process.</p>
 *
 * <p>A Region fence can also be <em>closed</em>. Closing removes the active epoch and marks the
 * Region fail-closed: every commit for it, including an epoch-0 commit captured before any
 * activation, is rejected until a later {@link #activate(String, int, int, long)} installs a new
 * epoch. Ownership loss closes a Region fence so queued writes cannot silently revert to
 * local-only commits. Closing accepts an uninstall callback that runs under the same Region write
 * fence, which makes authorizer removal atomic with the close instead of racing a commit that
 * already acquired the read fence.</p>
 *
 * <p>Every Region also has a monotonic close generation. {@link #close(String, int, int)} bumps it
 * on every call, including repeated closes, and {@link #arm(String, int, int, long, long, Runnable)}
 * only succeeds while the caller's expected generation is still current. A caller that validated a
 * lease before a concurrent close therefore cannot reopen the Region with that stale view. The
 * generation is safe to read without the Region write fence.</p>
 */
public final class LoomEpochTable {
    /** Skip the generation check for the legacy unconditional arm path. */
    private static final long NO_GENERATION_CHECK = Long.MIN_VALUE;

    private final ConcurrentHashMap<Key, Long> epochs = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Key, RegionFence> fences = new ConcurrentHashMap<>();
    private final Set<Key> closed = ConcurrentHashMap.newKeySet();
    /**
     * Monotonic close generation per Region. Updated under the Region write fence but deliberately
     * stored in a concurrent map so {@link #generation(String, int, int)} is readable without it.
     */
    private final ConcurrentHashMap<Key, Long> closeGenerations = new ConcurrentHashMap<>();

    public long activate(String world, int regionX, int regionZ, long epoch) {
        return this.arm(world, regionX, regionZ, epoch, null);
    }

    /**
     * Activates the epoch and runs {@code install} while the Region write fence is held, so a
     * Region authorizer becomes visible atomically with the epoch advance. No commit can execute
     * between the authorizer installation and the new epoch, and no commit can observe the new
     * epoch without the authorizer.
     *
     * <p>The backwards-epoch check runs before {@code install}: a rejected arming must never
     * replace the authorizer of the epoch that is still active. If {@code install} itself throws,
     * the epoch and the closed marker are left untouched.</p>
     *
     * <p>This is the unconditional legacy path. Callers that validated a lease against a possibly
     * closed Region must use {@link #arm(String, int, int, long, long, Runnable)} with the close
     * generation they observed.</p>
     */
    public long arm(String world, int regionX, int regionZ, long epoch, Runnable install) {
        return this.armUnconditional(world, regionX, regionZ, epoch, install);
    }

    /**
     * Activates the epoch only while the Region is still at {@code expectedGeneration}, and runs
     * {@code install} while the Region write fence is held. The generation is checked under the
     * write fence before {@code install}, so an arm that captured its generation before a
     * concurrent close cannot reopen the closed Region or replace its authorizer. A later close
     * bumps the generation again; only a caller that observed the post-close generation may
     * intentionally reopen the Region.
     *
     * <p>The epoch and backwards-epoch rules are unchanged. A generation mismatch throws
     * {@link FenceGenerationException} before any epoch or closed-marker mutation.</p>
     */
    public long arm(String world, int regionX, int regionZ, long epoch, long expectedGeneration, Runnable install) {
        if (expectedGeneration < 0) {
            throw new IllegalArgumentException("expected generation must be non-negative");
        }
        return this.armInternal(world, regionX, regionZ, epoch, expectedGeneration, install);
    }

    private long armUnconditional(String world, int regionX, int regionZ, long epoch, Runnable install) {
        return this.armInternal(world, regionX, regionZ, epoch, NO_GENERATION_CHECK, install);
    }

    private long armInternal(String world, int regionX, int regionZ, long epoch,
                             long expectedGeneration, Runnable install) {
        if (epoch <= 0) {
            throw new IllegalArgumentException("epoch must be positive");
        }
        Key key = new Key(world, regionX, regionZ);
        RegionFence fence = this.fence(key);
        if (fence.readHoldCount() > 0) {
            // ReentrantReadWriteLock cannot upgrade a read lock. Failing fast is safer than a
            // permanent self-deadlock if a caller ever tries to activate from a commit guard.
            throw new IllegalStateException("cannot activate Region epoch while holding its commit read lock");
        }
        Lock writeLock = fence.writeLock();
        writeLock.lock();
        try {
            if (expectedGeneration != NO_GENERATION_CHECK) {
                long currentGeneration = closeGenerations.getOrDefault(key, 0L);
                if (currentGeneration != expectedGeneration) {
                    throw new FenceGenerationException("Region fence generation changed for " + key
                            + ": expected " + expectedGeneration + ", current " + currentGeneration);
                }
            }
            long current = epochs.getOrDefault(key, 0L);
            if (current > epoch) {
                // Reject before install so the live epoch's authorizer is never replaced.
                throw new IllegalArgumentException("epoch cannot go backwards");
            }
            if (install != null) {
                install.run();
            }
            epochs.put(key, epoch);
            // Reopening clears the fail-closed marker only after the epoch and the authorizer are
            // both installed; a reader cannot observe an armed epoch without its authorizer.
            closed.remove(key);
            return epoch;
        } finally {
            writeLock.unlock();
        }
    }

    public long current(String world, int regionX, int regionZ) {
        return epochs.getOrDefault(new Key(world, regionX, regionZ), 0L);
    }

    /**
     * Local consistency check. A closed Region is rejected even for epoch 0, matching the
     * fail-closed behavior of {@link #acquireRead(String, int, int, long)}.
     */
    public void require(String world, int regionX, int regionZ, long epoch) {
        Key key = new Key(world, regionX, regionZ);
        if (closed.contains(key)) {
            throw new RegionClosedException("Region fence is closed for " + key);
        }
        long current = epochs.getOrDefault(key, 0L);
        // Recheck after the epoch read so a close that removed the epoch first cannot let an
        // epoch-0 require pass against a now-closed Region.
        if (closed.contains(key)) {
            throw new RegionClosedException("Region fence is closed for " + key);
        }
        require(epoch, current);
    }

    /** Closes a Region fence: no commit is allowed until a new epoch is activated. */
    public void close(String world, int regionX, int regionZ) {
        this.close(world, regionX, regionZ, null);
    }

    /**
     * Closes the Region and runs {@code uninstall} while the Region write fence is held.
     *
     * <p>Ownership loss must close rather than disarm: a positive-epoch commit that already holds
     * the read fence keeps the authorizer until it releases, and a commit that starts later
     * observes the Region as closed. The epoch is removed and the closed marker is
     * set before {@code uninstall}; a failure inside {@code uninstall} therefore leaves the
     * Region fail-closed, never silently downgraded.</p>
     *
     * <p>Every close, including a repeated close, increments the Region close generation. A
     * failed uninstall still leaves the Region closed and the generation incremented, because
     * both are published before the callback runs.</p>
     */
    public void close(String world, int regionX, int regionZ, Runnable uninstall) {
        Key key = new Key(world, regionX, regionZ);
        RegionFence fence = this.fence(key);
        rejectHeldReadFence(fence);
        Lock writeLock = fence.writeLock();
        writeLock.lock();
        try {
            closeLocked(key, uninstall);
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * Closes the Region only if it is still at {@code expectedEpoch} and {@code condition} (when
     * present) accepts it. Both checks run under the Region write fence before any mutation, so a
     * failed check leaves the epoch, the closed marker, the generation and the uninstall callback
     * untouched. A successful close performs exactly the same state changes as
     * {@link #close(String, int, int, Runnable)}.
     *
     * <p>This method rejects a caller that already holds the Region read fence, matching
     * {@code arm}; upgrading a read fence to the write fence would self-deadlock.</p>
     *
     * @param expectedEpoch the exact current epoch required to close; must be positive
     * @param condition optional additional predicate evaluated under the write fence
     * @return true when the Region was closed, false when the epoch or condition did not match
     */
    public boolean closeIf(String world, int regionX, int regionZ, long expectedEpoch,
                           BooleanSupplier condition, Runnable uninstall) {
        if (expectedEpoch <= 0) {
            throw new IllegalArgumentException("expected epoch must be positive");
        }
        Key key = new Key(world, regionX, regionZ);
        RegionFence fence = this.fence(key);
        rejectHeldReadFence(fence);
        Lock writeLock = fence.writeLock();
        writeLock.lock();
        try {
            long currentEpoch = epochs.getOrDefault(key, 0L);
            if (currentEpoch != expectedEpoch) {
                return false;
            }
            if (condition != null && !condition.getAsBoolean()) {
                return false;
            }
            closeLocked(key, uninstall);
            return true;
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * Removes an exact armed epoch and returns an open Region to the unfenced epoch-0 state.
     * The caller must drain controlled writes first: a late write carrying the old positive epoch
     * will be rejected after this transition. A failed uninstall leaves the positive epoch without
     * its authorizer, which remains fail-closed rather than silently enabling local writes.
     */
    public boolean disarmIf(String world, int regionX, int regionZ, long expectedEpoch,
                            BooleanSupplier condition, Runnable uninstall) {
        if (expectedEpoch <= 0) {
            throw new IllegalArgumentException("expected epoch must be positive");
        }
        Key key = new Key(world, regionX, regionZ);
        RegionFence fence = this.fence(key);
        rejectHeldReadFence(fence);
        Lock writeLock = fence.writeLock();
        writeLock.lock();
        try {
            if (closed.contains(key) || epochs.getOrDefault(key, 0L) != expectedEpoch
                    || condition != null && !condition.getAsBoolean()) {
                return false;
            }
            if (uninstall != null) {
                uninstall.run();
            }
            epochs.remove(key);
            return true;
        } finally {
            writeLock.unlock();
        }
    }

    /** Applies the close state changes; the caller must hold the Region write lock. */
    private void closeLocked(Key key, Runnable uninstall) {
        epochs.remove(key);
        closed.add(key);
        // Publish the generation before uninstall so a stale arm can never win this close, even
        // when the uninstall callback throws.
        closeGenerations.merge(key, 1L, Long::sum);
        if (uninstall != null) {
            uninstall.run();
        }
    }

    /** Fail fast instead of self-deadlocking when a caller holds the Region read fence. */
    private static void rejectHeldReadFence(RegionFence fence) {
        if (fence.readHoldCount() > 0) {
            throw new IllegalStateException("cannot close Region fence while holding its commit read lock");
        }
    }

    /**
     * Returns the current close generation for the Region. A Region that has never been closed
     * starts at generation 0; every {@link #close(String, int, int)} increments it. The value is
     * safe to read without the Region write fence.
     */
    public long generation(String world, int regionX, int regionZ) {
        return closeGenerations.getOrDefault(new Key(world, regionX, regionZ), 0L);
    }

    public boolean isClosed(String world, int regionX, int regionZ) {
        return closed.contains(new Key(world, regionX, regionZ));
    }

    private static void require(long epoch, long current) {
        boolean valid = epoch == 0 ? current == 0 : current == epoch;
        if (!valid) {
            throw new StaleWriteException("stale write epoch " + epoch + " (current " + current + ")");
        }
    }

    /**
     * Takes the Region fence read lock and validates the captured epoch while holding it.
     *
     * <p>An already closed Region is rejected before waiting for the read lock, and the closed
     * state is rechecked under the lock. This keeps a close from being starved by commits that
     * arrive after the Region is closed, and a reader that races the close still observes it.</p>
     *
     * <p>The returned fence must be closed after the storage write and its outcome have been
     * recorded. Validation failures release the lock before throwing, so callers never leak it.</p>
     */
    public ReadFence acquireRead(String world, int regionX, int regionZ, long epoch) {
        Key key = new Key(world, regionX, regionZ);
        if (closed.contains(key)) {
            throw new RegionClosedException("Region fence is closed for " + key);
        }
        Lock readLock = this.fence(key).readLock();
        readLock.lock();
        try {
            if (closed.contains(key)) {
                throw new RegionClosedException("Region fence is closed for " + key);
            }
            long current = epochs.getOrDefault(key, 0L);
            if (epoch == 0 && current > 0) {
                // An untagged write was captured before this Region was fenced. It is not a
                // superseded epoch that may be dropped: retain its data and fail the write.
                throw new UnfencedWriteException(
                        "untagged write reached a fenced Region (current epoch " + current + ")");
            }
            require(epoch, current);
            return new ReadFence(readLock);
        } catch (RuntimeException | Error throwable) {
            readLock.unlock();
            throw throwable;
        }
    }

    private RegionFence fence(Key key) {
        return this.fences.computeIfAbsent(key, ignored -> new RegionFence());
    }

    /**
     * A single-use read fence. Closing more than once is safe and releases the lock exactly once.
     */
    public static final class ReadFence implements AutoCloseable {
        private final Lock lock;
        private final AtomicBoolean closed = new AtomicBoolean();

        private ReadFence(Lock lock) {
            this.lock = lock;
        }

        @Override
        public void close() {
            if (this.closed.compareAndSet(false, true)) {
                this.lock.unlock();
            }
        }
    }

    private static final class RegionFence {
        // Fair mode: a queued close/arm must not be starved by a continuous stream of commits.
        private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock(true);
        private final Lock readLock = this.lock.readLock();
        private final Lock writeLock = this.lock.writeLock();

        private Lock readLock() {
            return this.readLock;
        }

        private Lock writeLock() {
            return this.writeLock;
        }

        private int readHoldCount() {
            return this.lock.getReadHoldCount();
        }
    }

    private record Key(String world, int regionX, int regionZ) {
        private Key {
            if (world == null || world.isBlank()) {
                throw new IllegalArgumentException("world is required");
            }
        }
    }

    public static final class StaleWriteException extends IllegalStateException {
        public StaleWriteException(String message) {
            super(message);
        }
    }

    /**
     * An epoch-0 write captured before the Region was fenced reached the commit boundary. It is
     * rejected and its data is retained, never treated as a superseded epoch.
     */
    public static final class UnfencedWriteException extends IllegalStateException {
        public UnfencedWriteException(String message) {
            super(message);
        }
    }

    /**
     * The Region close generation changed after the caller captured it. Another close happened
     * first, so this arm is based on a stale view and must not reopen or replace the Region.
     */
    public static final class FenceGenerationException extends IllegalStateException {
        public FenceGenerationException(String message) {
            super(message);
        }
    }

    /**
     * The Region fence was closed by an ownership loss or runtime shutdown. This is deliberately
     * not a {@link StaleWriteException}: a closed fence must retain the queued data and fail the
     * write, not discard it as a superseded epoch.
     */
    public static final class RegionClosedException extends IllegalStateException {
        public RegionClosedException(String message) {
            super(message);
        }
    }
}
