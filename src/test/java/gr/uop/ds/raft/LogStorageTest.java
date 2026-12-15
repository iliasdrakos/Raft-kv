package gr.uop.ds.raft;

import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import gr.uop.ds.raft.proto.LogEntry;

class LogStorageTest {

    @TempDir
    Path dir;   // JUnit gives every test a new empty folder and deletes it afterwards

    private static LogEntry entry(long index, long term, String cmd) {
        return LogEntry.newBuilder().setIndex(index).setTerm(term).setCommand(cmd).build();
    }

    @Test
    void appendThenLoadReturnsTheSameEntries() throws Exception {
        LogStorage storage = new LogStorage(dir);
        storage.append(List.of(entry(1, 1, "PUT x 1"), entry(2, 1, "PUT y 2")));
        storage.append(List.of(entry(3, 2, "DEL x")));

        List<LogEntry> loaded = new LogStorage(dir).load();   // a NEW object, like after a restart

        assertEquals(3, loaded.size());
        assertEquals("DEL x", loaded.get(2).getCommand());
        assertEquals(2, loaded.get(2).getTerm());
    }

    @Test
    void loadWithoutFileReturnsEmptyList() throws Exception {
        List<LogEntry> loaded = new LogStorage(dir).load(); // must return an empty list
        assertEquals(0, loaded.size());
    }

    @Test
    void brokenTailIsDropped() throws Exception {
        LogStorage storage = new LogStorage(dir);
        storage.append(List.of(entry(1, 1, "PUT x 1"), entry(2, 1, "PUT y 2")));
        // simulate a crash in the middle of an append: garbage bytes at the end of the file
        Files.write(dir.resolve("log.bin"), new byte[] {50, 1, 2, 3}, StandardOpenOption.APPEND);

        List<LogEntry> loaded = storage.load(); // must return only the 2 good entries
        assertEquals(2, loaded.size());
        storage.append(List.of(entry(3, 1, "PUT z 3")));
        List<LogEntry> reloaded = new LogStorage(dir).load();
        assertEquals(3, reloaded.size());
        assertEquals("PUT z 3", reloaded.get(2).getCommand());
    }

    // the position in log.bin of the LAST byte of entry number n (1, 2, 3...)
    private static int lastByteOf(List<LogEntry> written, int n) {
        int pos = LogStorage.HEADER;
        for (int i = 0; i < n; i++) {
            int len = written.get(i).getSerializedSize();
            pos += 4 + len + (i < n - 1 ? 4 : 0);
        }
        return pos - 1;
    }

    private void flipByte(int pos) throws IOException {
        Path f = dir.resolve("log.bin");
        byte[] all = Files.readAllBytes(f);
        all[pos] ^= 1;   // one bit, "x" becomes "y"
        Files.write(f, all);
    }

    @Test
    void newFileStartsWithTheHeader() throws Exception {
        new LogStorage(dir).append(List.of(entry(1, 1, "PUT x 1")));
        ByteBuffer head = ByteBuffer.wrap(Files.readAllBytes(dir.resolve("log.bin")));
        assertEquals(LogStorage.MAGIC, head.getInt());
        assertEquals(LogStorage.VERSION, head.getInt());
    }

    @Test
    void changedByteInAnOlderEntryStopsTheNode() throws Exception {
        List<LogEntry> written = List.of(entry(1, 1, "PUT x 1"), entry(2, 1, "PUT x 2"), entry(3, 1, "PUT x 3"));
        new LogStorage(dir).append(written);
        flipByte(lastByteOf(written, 2) - 2);   // "PUT x 2" becomes "PUT y 2", still a good protobuf entry

        IOException e = assertThrows(IOException.class, () -> new LogStorage(dir).load());
        assertTrue(e.getMessage().contains("CRC"), e.getMessage());
    }

    @Test
    void changedByteInTheLastEntryIsDropped() throws Exception {
        List<LogEntry> written = List.of(entry(1, 1, "PUT x 1"), entry(2, 1, "PUT x 2"));
        new LogStorage(dir).append(written);
        flipByte(lastByteOf(written, 2));   // nothing follows it, so it looks like a cut append

        assertEquals(1, new LogStorage(dir).load().size());
        assertEquals(1, new LogStorage(dir).load().size());   // the file was written again without it
    }

    @Test
    void zerosAtTheEndAreDropped() throws Exception {
        LogStorage storage = new LogStorage(dir);
        storage.append(List.of(entry(1, 1, "PUT x 1"), entry(2, 1, "PUT y 2")));
        // after a crash some file systems show the new length of the file but zeros instead of the data
        Files.write(dir.resolve("log.bin"), new byte[16], StandardOpenOption.APPEND);

        assertEquals(2, storage.load().size());
        storage.append(List.of(entry(3, 1, "PUT z 3")));
        assertEquals(3, new LogStorage(dir).load().size());
    }

    @Test
    void cutHeaderStartsAnEmptyLog() throws Exception {
        new LogStorage(dir).append(List.of(entry(1, 1, "PUT x 1")));
        Path f = dir.resolve("log.bin");
        Files.write(f, Arrays.copyOf(Files.readAllBytes(f), 3));   // a crash while we wrote the header

        LogStorage storage = new LogStorage(dir);
        assertEquals(0, storage.load().size());
        storage.append(List.of(entry(1, 1, "PUT x 1")));
        assertEquals(1, new LogStorage(dir).load().size());
    }

    @Test
    void oldFormatIsReadAndWrittenAgainWithCrc() throws Exception {
        // a log.bin from before the CRC, with writeDelimitedTo
        try (FileOutputStream out = new FileOutputStream(dir.resolve("log.bin").toFile())) {
            entry(1, 1, "PUT x 1").writeDelimitedTo(out);
            entry(2, 2, "DEL x").writeDelimitedTo(out);
        }

        List<LogEntry> loaded = new LogStorage(dir).load();
        assertEquals(2, loaded.size());
        assertEquals("DEL x", loaded.get(1).getCommand());
        assertEquals(LogStorage.MAGIC, ByteBuffer.wrap(Files.readAllBytes(dir.resolve("log.bin"))).getInt());
        assertEquals(2, new LogStorage(dir).load().size());   // and it reads the new format too
    }
}