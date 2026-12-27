package gr.uop.ds.raft;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SnapshotStorageTest {

    @TempDir
    Path dir;

    private static final byte[] DATA = "the whole store".getBytes();

    @Test
    void nodeWithoutASnapshotLoadsNull() throws IOException {
        assertNull(new SnapshotStorage(dir).load());
    }

    @Test
    void saveThenLoadGivesTheSameSnapshot() throws IOException {
        new SnapshotStorage(dir).save(new Snapshot(100, 3, DATA));
        Snapshot s = new SnapshotStorage(dir).load();
        assertEquals(100, s.lastIndex());
        assertEquals(3, s.lastTerm());
        assertArrayEquals(DATA, s.data());
    }

    @Test
    void newSnapshotReplacesTheOld() throws IOException {
        SnapshotStorage storage = new SnapshotStorage(dir);
        storage.save(new Snapshot(100, 3, DATA));
        storage.save(new Snapshot(200, 4, new byte[] { 1 }));
        assertEquals(200, storage.load().lastIndex());
    }

    @Test
    void everyChangedByteStopsTheNode() throws IOException {
        new SnapshotStorage(dir).save(new Snapshot(100, 3, DATA));
        Path file = dir.resolve("snapshot.bin");
        byte[] good = Files.readAllBytes(file);
        for (int i = 0; i < good.length; i++) {
            byte[] bad = good.clone();
            bad[i] ^= 1;
            Files.write(file, bad);
            assertThrows(IOException.class, () -> new SnapshotStorage(dir).load(), "byte " + i + " changed and nobody noticed");
        }
    }

    @Test
    void cutFileStopsTheNode() throws IOException {
        new SnapshotStorage(dir).save(new Snapshot(100, 3, DATA));
        Path file = dir.resolve("snapshot.bin");
        byte[] good = Files.readAllBytes(file);
        for (int length = 0; length < good.length; length++) {
            Files.write(file, Arrays.copyOf(good, length));
            assertThrows(IOException.class, () -> new SnapshotStorage(dir).load());
        }
    }

    @Test
    void halfWrittenNewSnapshotDoesNotTouchTheOldOne() throws IOException {
        SnapshotStorage storage = new SnapshotStorage(dir);
        storage.save(new Snapshot(100, 3, DATA));
        // a crash while the next one was being written leaves only a part of the tmp file
        Files.write(dir.resolve("snapshot.bin.tmp"), new byte[] { 'R', 'S', 'N' });
        assertEquals(100, storage.load().lastIndex());
        storage.save(new Snapshot(200, 4, DATA));
        assertTrue(storage.load().lastIndex() == 200);
    }
}
