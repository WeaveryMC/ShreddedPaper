package io.multipaper.shreddedpaper.loom;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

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
 */
public final class LoomEpochTable {
    private final ConcurrentHashMap<Key, Long> epochs = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Key, RegionFence> fences = new ConcurrentHashMap<>();
    private final Set<Key> closed = ConcurrentHashMap.newKeySet();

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
     */
    public long arm(String world, int regionX, int regionZ, long epoch, Runnable install) {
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

    public void require(String world, int regionX, int regionZ, long epoch) {
        Key key = new Key(world, regionX, regionZ);
        require(epoch, epochs.getOrDefault(key, 0L));
    }

    /** Closes a Region fence: no commit is allowed until a new epoch is activated. */
    public void close(String world, int regionX, int regionZ) {
        this.close(world, regionX, regionZ, null);
    }

    /**
     * Closes the Region and runs {@code uninstall} while the Region write fence is held.
     *
     * <p>This is the only safe way to remove a Region authorizer: a positive-epoch commit that
     * already holds the read fence keeps the authorizer until it releases, and a commit that
     * starts later observes the Region as closed. The epoch is removed and the closed marker is
     * set before {@code uninstall}; a failure inside {@code uninstall} therefore leaves the
     * Region fail-closed, never silently downgraded.</p>
     */
    public void close(String world, int regionX, int regionZ, Runnable uninstall) {
        Key key = new Key(world, regionX, regionZ);
        Lock writeLock = this.fence(key).writeLock();
        writeLock.lock();
        try {
            epochs.remove(key);
            closed.add(key);
            if (uninstall != null) {
                uninstall.run();
            }
        } finally {
            writeLock.unlock();
        }
    }

    /** Closes every Region that has ever been fenced by this table. */
    public void closeAll() {
        Set<Key> keys = new HashSet<>(this.epochs.keySet());
        keys.addAll(this.closed);
        for (Key key : keys) {
            this.close(key.world(), key.regionX(), key.regionZ());
        }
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
     * <p>The returned fence must be closed after the storage write and its outcome have been
     * recorded. Validation failures release the lock before throwing, so callers never leak it.</p>
     */
    public ReadFence acquireRead(String world, int regionX, int regionZ, long epoch) {
        Key key = new Key(world, regionX, regionZ);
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

    public void remove(String world, int regionX, int regionZ) {
        Key key = new Key(world, regionX, regionZ);
        Lock writeLock = this.fence(key).writeLock();
        writeLock.lock();
        try {
            epochs.remove(key);
            closed.remove(key);
        } finally {
            writeLock.unlock();
        }
    }

    public void clear() {
        epochs.clear();
        closed.clear();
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
        private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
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
