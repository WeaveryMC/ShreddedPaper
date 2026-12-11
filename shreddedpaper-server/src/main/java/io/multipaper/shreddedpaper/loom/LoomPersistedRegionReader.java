package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.patches.chunk_system.io.MoonriseRegionFileIO;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.NbtAccounter;
import net.minecraft.nbt.NbtIo;
import net.minecraft.server.level.ServerLevel;
import net.minecraft.world.level.ChunkPos;
import net.minecraft.world.level.chunk.storage.RegionFileVersion;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;

/**
 * Read-only Anvil access for startup preverification. Deliberately bypasses RegionFile construction
 * and reads no Moonrise tasks: those APIs may recalculate or flush storage, which is not read-only.
 */
final class LoomPersistedRegionReader {
    private static final int SECTOR_BYTES = 4096;
    private static final int HEADER_BYTES = SECTOR_BYTES * 2;
    private static final int EXTERNAL_STREAM_FLAG = 0x80;
    private static final int MAX_READ_BYTES = 256 * 1024 * 1024;

    private LoomPersistedRegionReader() {
    }

    static boolean hasPersistedData(ServerLevel level, int chunkX, int chunkZ,
                                    MoonriseRegionFileIO.RegionFileType type) throws IOException {
        Path directory = directory(level, type);
        return regularFileExists(regionFile(directory, chunkX, chunkZ))
                || regularFileExists(externalFile(directory, chunkX, chunkZ));
    }

    static CompoundTag read(ServerLevel level, int chunkX, int chunkZ,
                            MoonriseRegionFileIO.RegionFileType type) throws IOException {
        return read(directory(level, type), chunkX, chunkZ);
    }

    /** Package-visible for isolated malformed/read-only fixture tests. */
    static CompoundTag read(Path directory, int chunkX, int chunkZ) throws IOException {
        Path regionPath = regionFile(directory, chunkX, chunkZ);
        if (!regularFileExists(regionPath)) {
            return null;
        }
        try (FileChannel file = FileChannel.open(regionPath, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)) {
            int index = (chunkX & 31) + (chunkZ & 31) * 32;
            ByteBuffer location = ByteBuffer.allocate(4);
            readFully(file, location, index * 4L);
            int offset = location.getInt();
            if (offset == 0) {
                return null;
            }
            int sector = offset >>> 8;
            int sectors = offset & 0xff;
            if (sector < HEADER_BYTES / SECTOR_BYTES || sectors <= 0 || sectors == 0xff) {
                throw new IOException("invalid or unsupported Anvil sector location for " + chunkX + "," + chunkZ);
            }
            long streamPosition = (long) sector * SECTOR_BYTES;
            if (streamPosition > file.size() || file.size() - streamPosition < 5L) {
                throw new IOException("truncated Anvil chunk header for " + chunkX + "," + chunkZ);
            }
            ByteBuffer header = ByteBuffer.allocate(5);
            readFully(file, header, streamPosition);
            int length = header.getInt();
            int storedVersion = header.get() & 0xff;
            boolean external = (storedVersion & EXTERNAL_STREAM_FLAG) != 0;
            int versionId = storedVersion & ~EXTERNAL_STREAM_FLAG;
            RegionFileVersion version = RegionFileVersion.fromId(versionId);
            if (version == null || version == RegionFileVersion.VERSION_CUSTOM || length <= 0) {
                throw new IOException("unsupported Anvil chunk encoding for " + chunkX + "," + chunkZ);
            }
            int streamLength = length - 1;
            if (external) {
                if (streamLength != 0) {
                    throw new IOException("invalid external Anvil chunk marker for " + chunkX + "," + chunkZ);
                }
                Path externalPath = externalFile(directory, chunkX, chunkZ);
                if (!regularFileExists(externalPath)) {
                    throw new IOException("missing external Anvil chunk for " + chunkX + "," + chunkZ);
                }
                long size = Files.size(externalPath);
                if (size <= 0L || size > MAX_READ_BYTES) {
                    throw new IOException("invalid external Anvil chunk size for " + chunkX + "," + chunkZ);
                }
                try (InputStream input = Files.newInputStream(externalPath, LinkOption.NOFOLLOW_LINKS)) {
                    return readNbt(version, input.readNBytes((int) size + 1), chunkX, chunkZ);
                }
            }
            long capacity = (long) sectors * SECTOR_BYTES - 5L;
            if (streamLength <= 0 || streamLength > capacity || streamLength > MAX_READ_BYTES
                    || streamPosition + 5L + streamLength > file.size()) {
                throw new IOException("invalid Anvil chunk length for " + chunkX + "," + chunkZ);
            }
            ByteBuffer data = ByteBuffer.allocate(streamLength);
            readFully(file, data, streamPosition + 5L);
            return readNbt(version, new ByteArrayInputStream(data.array()), chunkX, chunkZ);
        }
    }

    private static CompoundTag readNbt(RegionFileVersion version, byte[] encoded,
                                       int chunkX, int chunkZ) throws IOException {
        if (encoded.length == 0 || encoded.length > MAX_READ_BYTES) {
            throw new IOException("invalid encoded Anvil chunk size for " + chunkX + "," + chunkZ);
        }
        return readNbt(version, new ByteArrayInputStream(encoded), chunkX, chunkZ);
    }

    private static CompoundTag readNbt(RegionFileVersion version, InputStream encoded,
                                       int chunkX, int chunkZ) throws IOException {
        try (DataInputStream input = new DataInputStream(version.wrap(encoded))) {
            CompoundTag result = NbtIo.read(input, NbtAccounter.create(MAX_READ_BYTES));
            if (result.contains("xPos") && result.getIntOr("xPos", Integer.MIN_VALUE) != chunkX
                    || result.contains("zPos") && result.getIntOr("zPos", Integer.MIN_VALUE) != chunkZ) {
                throw new IOException("Anvil chunk coordinates do not match its location");
            }
            // Entity and POI roots use Position instead of xPos/zPos. Strict checkpoint equality
            // remains authoritative, but reject every present, contradictory coordinate immediately.
            ChunkPos stored = result.read("Position", ChunkPos.CODEC).orElse(null);
            if (stored != null && !stored.equals(new ChunkPos(chunkX, chunkZ))) {
                throw new IOException("Anvil chunk coordinates do not match its location");
            }
            return result;
        } catch (RuntimeException exception) {
            throw new IOException("cannot decode Anvil chunk " + chunkX + "," + chunkZ, exception);
        }
    }

    private static void readFully(FileChannel file, ByteBuffer target, long position) throws IOException {
        long current = position;
        while (target.hasRemaining()) {
            int read = file.read(target, current);
            if (read < 0) {
                throw new EOFException("truncated Anvil data");
            }
            if (read == 0) {
                continue;
            }
            current += read;
        }
        target.flip();
    }

    private static boolean regularFileExists(Path path) throws IOException {
        final BasicFileAttributes attributes;
        try {
            attributes = Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        } catch (NoSuchFileException exception) {
            return false;
        }
        if (!attributes.isRegularFile()) {
            throw new IOException("persisted Anvil path is not a regular, non-symlink file: " + path);
        }
        return true;
    }

    private static Path directory(ServerLevel level, MoonriseRegionFileIO.RegionFileType type) {
        Path dimension = level.getServer().storageSource.getDimensionPath(level.dimension());
        return switch (type) {
            case CHUNK_DATA -> dimension.resolve("region");
            case ENTITY_DATA -> dimension.resolve("entities");
            case POI_DATA -> dimension.resolve("poi");
        };
    }

    private static Path regionFile(Path directory, int chunkX, int chunkZ) {
        return directory.resolve("r." + (chunkX >> 5) + "." + (chunkZ >> 5) + ".mca");
    }

    private static Path externalFile(Path directory, int chunkX, int chunkZ) {
        return directory.resolve("c." + chunkX + "." + chunkZ + ".mcc");
    }
}
