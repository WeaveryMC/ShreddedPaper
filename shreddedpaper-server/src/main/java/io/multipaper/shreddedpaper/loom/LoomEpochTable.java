package io.multipaper.shreddedpaper.loom;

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
 */
public final class LoomEpochTable {
    private final ConcurrentHashMap<Key, Long> epochs = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Key, RegionFence> fences = new ConcurrentHashMap<>();

    public long activate(String world, int regionX, int regionZ, long epoch) {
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
            return epochs.compute(key, (ignored, current) -> {
                if (current != null && current > epoch) {
                    throw new IllegalArgumentException("epoch cannot go backwards");
                }
                return epoch;
            });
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
            require(epoch, epochs.getOrDefault(key, 0L));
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
        } finally {
            writeLock.unlock();
        }
    }

    public void clear() {
        epochs.clear();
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
}
