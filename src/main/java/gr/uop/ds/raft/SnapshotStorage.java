package gr.uop.ds.raft;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;

/**
 * The newest snapshot of one node on disk, in data/<node>/snapshot.bin
 *
 * [RSNP][version][last index][last term][length][the KvStore][CRC32C of everything after the version]
 *
 * There is only one snapshot, the new one replaces the old one with a rename.
 * A crash in the middle leaves the old file or the new file and never half of one,
 * so a wrong CRC here always means that the disk changed the file, and the node does not start.
 */
public class SnapshotStorage {

    private static final int MAGIC = 0x52534E50;   // the bytes "RSNP"
    private static final int VERSION = 1;
    private static final int BEFORE_DATA = 28;     // MAGIC, VERSION, last index, last term, length

    private final Path dir;
    private final Path file;
    private final Path tmp;

    public SnapshotStorage(Path dir) throws IOException {
        Files.createDirectories(dir);
        this.dir = dir;
        this.file = dir.resolve("snapshot.bin");
        this.tmp = dir.resolve("snapshot.bin.tmp");
    }

    /** When this returns the snapshot is really on disk, so the log may forget its entries. */
    public void save(Snapshot s) {
        ByteBuffer buf = ByteBuffer.allocate(BEFORE_DATA + s.data().length + 4);
        buf.putInt(MAGIC).putInt(VERSION);
        buf.putLong(s.lastIndex()).putLong(s.lastTerm()).putInt(s.data().length).put(s.data());
        buf.putInt(LogStorage.crc(buf.array(), 8, buf.position() - 8));
        buf.flip();
        try (FileChannel ch = FileChannel.open(tmp,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            while (buf.hasRemaining()) ch.write(buf);
            ch.force(true);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        try {
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        syncFolder();
    }

    // The rename is a change of the folder, and after a power cut it could be lost
    // while the shorter log.bin that we write next is not. Then the entries would be nowhere
    private void syncFolder() {
        try (FileChannel ch = FileChannel.open(dir, StandardOpenOption.READ)) {
            ch.force(true);
        } catch (IOException e) {
            // Windows cannot open a folder like this, there we trust the file system
        }
    }

    /** The saved snapshot, or null if this node never took one. */
    public Snapshot load() throws IOException {
        if (!Files.exists(file)) return null;
        byte[] all = Files.readAllBytes(file);
        ByteBuffer buf = ByteBuffer.wrap(all);
        if (all.length < BEFORE_DATA + 4 || buf.getInt() != MAGIC) throw damaged("it does not start like a snapshot");
        int version = buf.getInt();
        if (version != VERSION) {
            throw new IOException(file + " has format " + version + " but this code reads format " + VERSION);
        }
        long index = buf.getLong();
        long term = buf.getLong();
        int length = buf.getInt();
        if (length != all.length - BEFORE_DATA - 4) throw damaged("the length is wrong");
        if (ByteBuffer.wrap(all).getInt(all.length - 4) != LogStorage.crc(all, 8, all.length - 12)) {
            throw damaged("the CRC does not match");
        }
        byte[] data = new byte[length];
        buf.get(data);
        return new Snapshot(index, term, data);
    }

    private IOException damaged(String why) {
        return new IOException(file + " is damaged, " + why + ". The entries in it are no longer in log.bin,"
                + " so the node does not start. If the other nodes are fine, move snapshot.bin and log.bin away"
                + " (reset-log does it) and the node gets everything again from the leader.");
    }
}
