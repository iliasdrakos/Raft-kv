package gr.uop.ds.raft;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

import com.google.protobuf.InvalidProtocolBufferException;

import gr.uop.ds.raft.proto.LogEntry;

/**
 * The log of one node on disk, in data/<node>/log.bin
 *
 * Format 2 starts with a header of 8 bytes, "RLOG" and the number 2.
 * Then every entry is one record [length, 4 bytes][the entry][CRC32C of the entry, 4 bytes]
 *
 * The CRC tells us if the bytes of an entry are still the bytes we wrote.
 * Without it one changed byte can turn "PUT x 1" into "PUT y 1",
 * protobuf reads it as a good entry and nobody notices.
 *
 * When we load the file
 * - the last record is cut, or its CRC is wrong and nothing follows it, or the file ends with zeros
 *   then the node stopped in the middle of an append, before it answered anyone, so we drop that part
 * - a CRC is wrong and more records follow
 *   then the disk changed an older entry, maybe a committed one, so the node does not start
 */
public class LogStorage {

    static final int MAGIC = 0x524C4F47;   // the bytes "RLOG"
    static final int VERSION = 2;
    static final int HEADER = 8;           // MAGIC and VERSION

    private final Path file;
    private final Path tmp;

    public LogStorage(Path dir) throws IOException {
        Files.createDirectories(dir);
        this.file = dir.resolve("log.bin");
        this.tmp = dir.resolve("log.bin.tmp");
    }

    public void append(List<LogEntry> newEntries) {
        try (FileOutputStream out = new FileOutputStream(file.toFile(), true)) {
            if (out.getChannel().size() == 0) writeHeader(out);   // a new file starts with the header
            writeAll(out, newEntries);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public List<LogEntry> load() throws IOException {
        List<LogEntry> result = new ArrayList<>();
        if (!Files.exists(file)) return result;
        byte[] all = Files.readAllBytes(file);   // the snapshots keep the log small
        if (all.length == 0) return result;
        if (!startsWithMagic(all)) {
            if (all.length < 4 && isStartOfMagic(all)) {
                System.out.println("[WARNING] log.bin has only " + all.length + " bytes of its header, we start it again");
                rewrite(result);
                return result;
            }
            return loadOldFormat();
        }
        ByteBuffer buf = ByteBuffer.wrap(all);
        if (all.length < HEADER) {
            System.out.println("[WARNING] log.bin has only " + all.length + " bytes of its header, we start it again");
            rewrite(result);
            return result;
        }
        buf.getInt();
        int version = buf.getInt();
        if (version != VERSION) {
            throw new IOException(file + " has format " + version + " but this code reads format " + VERSION);
        }

        while (buf.hasRemaining()) {
            int start = buf.position();
            String problem = null;   // why we drop the end of the file, if we do
            if (buf.remaining() < 4) {
                problem = "the length of the last entry is cut";
            } else {
                int len = buf.getInt();
                if (len == 0 && onlyZeros(all, start)) {
                    // the file got longer but the data never reached the disk
                    problem = "the file ends with " + (all.length - start) + " zero bytes";
                } else if (len <= 0) {
                    throw damaged(start, result.size(), "the length is " + len, all.length - start);
                } else if (len > buf.remaining() - 4) {
                    problem = "the last entry is cut";
                } else {
                    byte[] data = new byte[len];
                    buf.get(data);
                    int saved = buf.getInt();
                    if (saved != crc(data)) {
                        if (buf.hasRemaining()) {
                            throw damaged(start, result.size(), "the CRC does not match", all.length - start);
                        }
                        problem = "the CRC of the last entry does not match";
                    } else {
                        result.add(LogEntry.parseFrom(data));   // the CRC is right, so these are the bytes we wrote
                    }
                }
            }
            if (problem != null) {
                System.out.println("[WARNING] log.bin " + problem + "."
                        + " We dropped " + (all.length - start) + " bytes and kept " + result.size() + " good entries");
                rewrite(result);
                break;
            }
        }
        return result;
    }

    // Format 1, before the CRC. We read it once and write it again in format 2
    private List<LogEntry> loadOldFormat() throws IOException {
        List<LogEntry> result = new ArrayList<>();
        try (InputStream in = new ByteArrayInputStream(Files.readAllBytes(file))) {
            while (true) {
                // format 1 was written like this
                // using the writeDelimitedTo method so we can have this in our file [length][entry 1][length][entry 2][length][entry 3] and so on
                LogEntry entry = LogEntry.parseDelimitedFrom(in);
                if(entry == null) break;
                else result.add(entry);
            }
        } catch (InvalidProtocolBufferException e) {
            System.out.println("[WARNING] We kept " + result.size() + " good entries");
        }
        rewrite(result);
        System.out.println("[DISK] log.bin had the old format without CRC, we wrote its " + result.size()
                + " entries again in format " + VERSION);
        return result;
    }

    public void rewrite(List<LogEntry> all) {
        try (FileOutputStream out = new FileOutputStream(tmp.toFile())) {
            writeHeader(out);
            writeAll(out, all);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }

        // here the tmp file is closed, so we can move it
        try {
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }

    }

    private void writeHeader(FileOutputStream out) throws IOException {
        out.write(ByteBuffer.allocate(HEADER).putInt(MAGIC).putInt(VERSION).array());
    }

    private void writeAll(FileOutputStream out, List<LogEntry> entries) {
        try {
            // all the records in one buffer, then one write and one fsync
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream records = new DataOutputStream(bytes);
            for(LogEntry entry : entries) {
                byte[] data = entry.toByteArray();
                records.writeInt(data.length);
                records.write(data);
                records.writeInt(crc(data));
            }
            out.write(bytes.toByteArray());
            out.getChannel().force(true);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static int crc(byte[] data) {
        return crc(data, 0, data.length);
    }

    static int crc(byte[] data, int from, int length) {
        CRC32C c = new CRC32C();   // the same CRC as etcd and Kafka use, and the CPU can compute it fast
        c.update(data, from, length);
        return (int) c.getValue();
    }

    private static boolean startsWithMagic(byte[] all) {
        return all.length >= 4 && ByteBuffer.wrap(all).getInt() == MAGIC;
    }

    // the first bytes of "RLOG", so a crash came while we wrote the header
    private static boolean isStartOfMagic(byte[] all) {
        byte[] magic = ByteBuffer.allocate(4).putInt(MAGIC).array();
        for (int i = 0; i < all.length; i++) {
            if (all[i] != magic[i]) return false;
        }
        return true;
    }

    private static boolean onlyZeros(byte[] all, int from) {
        for (int i = from; i < all.length; i++) {
            if (all[i] != 0) return false;
        }
        return true;
    }

    private IOException damaged(int at, int goodEntries, String why, int bytesLeft) {
        return new IOException(file + " is damaged at byte " + at + " (after " + goodEntries + " good entries): "
                + why + ", and " + bytesLeft + " bytes follow. These may be committed entries, so the node does not start."
                + " If the other nodes are fine, move this file away: the node starts with an empty log"
                + " and gets the entries again from the leader.");
    }
}