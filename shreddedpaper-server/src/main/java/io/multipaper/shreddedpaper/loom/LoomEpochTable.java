package io.multipaper.shreddedpaper.loom;

import java.util.concurrent.ConcurrentHashMap;

/** Thread-safe local epoch state, deliberately independent of Minecraft objects. */
public final class LoomEpochTable {
    private final ConcurrentHashMap<Key, Long> epochs = new ConcurrentHashMap<>();

    public long activate(String world, int regionX, int regionZ, long epoch) {
        if (epoch <= 0) {
            throw new IllegalArgumentException("epoch must be positive");
        }
        Key key = new Key(world, regionX, regionZ);
        return epochs.compute(key, (ignored, current) -> {
            if (current != null && current > epoch) {
                throw new IllegalArgumentException("epoch cannot go backwards");
            }
            return epoch;
        });
    }

    public long current(String world, int regionX, int regionZ) {
        return epochs.getOrDefault(new Key(world, regionX, regionZ), 0L);
    }

    public void require(String world, int regionX, int regionZ, long epoch) {
        long current = current(world, regionX, regionZ);
        boolean valid = epoch == 0 ? current == 0 : current == epoch;
        if (!valid) {
            throw new StaleWriteException("stale write epoch " + epoch + " (current " + current + ")");
        }
    }

    public void remove(String world, int regionX, int regionZ) {
        epochs.remove(new Key(world, regionX, regionZ));
    }

    public void clear() {
        epochs.clear();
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
