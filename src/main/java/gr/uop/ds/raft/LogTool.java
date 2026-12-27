package gr.uop.ds.raft;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import com.google.protobuf.InvalidProtocolBufferException;

import gr.uop.ds.raft.proto.LogEntry;

/**
 * Looks inside the log.bin of a node, to test and show the CRC.
 *
 *   LogTool show   data/tripoli/log.bin          every entry, the byte where it starts and if its CRC is right,
 *                                                and the snapshot.bin of the same folder
 *   LogTool damage data/tripoli/log.bin 3        change one bit in the command of entry 3
 *   LogTool damage data/tripoli/log.bin last     the same for the last entry
 *
 * The node reads log.bin only when it starts, so stop it before damage and start it after.
 * The scripts call it for us with ./cluster.sh entries|damage and ./docker.sh entries|damage.
 */
public class LogTool {

    // one record of the file, entry is null when its bytes are no longer a valid entry
    private record Rec(int number, int at, int len, int dataAt, boolean crcOk, LogEntry entry) { }

    // the records we could read, and what is wrong at the end of the file (null if nothing)
    private record Scan(List<Rec> records, String tail, boolean tailStopsTheNode) { }

    public static void main(String[] args) throws IOException {
        if (args.length >= 2 && args[0].equals("show")) {
            show(Path.of(args[1]));
        } else if (args.length >= 3 && args[0].equals("damage")) {
            damage(Path.of(args[1]), args[2]);
        } else {
            System.out.println("usage: LogTool show <log.bin>   or   LogTool damage <log.bin> <entry number|last>");
            System.exit(2);
        }
    }

    static void show(Path file) throws IOException {
        showSnapshot(file.resolveSibling("snapshot.bin"));
        if (!Files.exists(file)) {
            System.out.println(file + " does not exist yet, the node has not written any entry");
            return;
        }
        byte[] all = Files.readAllBytes(file);
        if (!hasHeader(all)) {
            System.out.println(file + ": " + all.length + " bytes without the RLOG header. This is the old format without CRC,"
                    + " the node writes it again with CRC the next time it starts");
            return;
        }
        Scan s = scan(all);
        System.out.printf("%s: %d bytes, %d entries, format %d with CRC32C%n",
                file, all.length, s.records().size(), ByteBuffer.wrap(all).getInt(4));
        System.out.println("  entry   byte  CRC   term  index  command");
        for (Rec r : s.records()) {
            String term = r.entry() == null ? "?" : String.valueOf(r.entry().getTerm());
            String index = r.entry() == null ? "?" : String.valueOf(r.entry().getIndex());
            String command = r.entry() == null ? "(these bytes are not an entry any more)" : r.entry().getCommand();
            System.out.printf("  %5d %6d  %-4s %5s %6s  %s%n", r.number(), r.at(), r.crcOk() ? "ok" : "BAD", term, index, command);
        }
        if (s.tail() != null) System.out.println("  the end of the file is not a whole entry, " + s.tail());
        System.out.println(verdict(s));
    }

    private static void showSnapshot(Path file) {
        if (!Files.exists(file)) return;
        try {
            Snapshot s = new SnapshotStorage(file.toAbsolutePath().getParent()).load();
            KvStore kv = new KvStore();
            kv.restore(s.data());
            System.out.printf("%s: CRC ok, the result of entries 1 to %d (last term %d), %d keys, %d bytes%n",
                    file, s.lastIndex(), s.lastTerm(), kv.size(), Files.size(file));
        } catch (IOException e) {
            System.out.println(e.getMessage());
        }
    }

    static void damage(Path file, String which) throws IOException {
        byte[] all = Files.exists(file) ? Files.readAllBytes(file) : new byte[0];
        if (!hasHeader(all)) {
            fail(file + " is missing or has the old format without CRC. Start the node once, write something (PUT x 5) and try again");
        }
        List<Rec> records = scan(all).records();
        if (records.isEmpty()) fail(file + " has no entries yet. Write something first, e.g. PUT x 5");
        Rec r = null;
        if (which.equals("last")) {
            r = records.get(records.size() - 1);
        } else {
            try {
                int n = Integer.parseInt(which);
                if (n >= 1 && n <= records.size()) r = records.get(n - 1);
            } catch (NumberFormatException e) {
                // r stays null and we say what we accept
            }
        }
        if (r == null) fail("the entry must be a number from 1 to " + records.size() + ", or last");

        // we change the last byte of the command, e.g. the 5 of "PUT x 5", so the change is easy to see
        int target = r.dataAt() + r.len() / 2;   // the middle of the entry, if we cannot find its command
        String before = r.entry() == null ? null : r.entry().getCommand();
        if (before != null && !before.isEmpty()) {
            int pos = indexOf(all, r.dataAt(), r.dataAt() + r.len(), before.getBytes(StandardCharsets.UTF_8));
            if (pos >= 0) target = pos + before.getBytes(StandardCharsets.UTF_8).length - 1;
        }
        byte old = all[target];
        all[target] ^= 1;   // one bit, like a bad sector or a bit flip in memory
        try (RandomAccessFile f = new RandomAccessFile(file.toFile(), "rw")) {
            f.seek(target);
            f.write(all[target]);   // only this byte, the rest of the file stays as it was
        }

        byte[] data = new byte[r.len()];
        System.arraycopy(all, r.dataAt(), data, 0, r.len());
        LogEntry after = read(data);
        System.out.printf("entry %d of %d, byte %d of the file, 0x%02x became 0x%02x%n",
                r.number(), records.size(), target, old & 0xff, all[target] & 0xff);
        if (before != null && after != null) {
            System.out.println("the command \"" + before + "\" now reads \"" + after.getCommand() + "\"."
                    + " Without the CRC the node would load it as a good entry");
        }
        System.out.println();
        show(file);
    }

    // the same walk as LogStorage.load, but it goes on after a bad CRC so we can see every entry
    private static Scan scan(byte[] all) {
        List<Rec> records = new ArrayList<>();
        ByteBuffer buf = ByteBuffer.wrap(all);
        buf.position(LogStorage.HEADER);
        while (buf.hasRemaining()) {
            int at = buf.position();
            int left = all.length - at;
            if (buf.remaining() < 4) {
                return new Scan(records, "only " + left + " bytes are left at byte " + at, false);
            }
            int len = buf.getInt();
            if (len == 0 && onlyZeros(all, at)) {
                return new Scan(records, "it ends with " + left + " zero bytes", false);
            }
            if (len <= 0) {
                return new Scan(records, "at byte " + at + " the length is " + len, true);
            }
            if (len > buf.remaining() - 4) {
                return new Scan(records, "at byte " + at + " the length is " + len + " but only " + left + " bytes are left", false);
            }
            int dataAt = buf.position();
            byte[] data = new byte[len];
            buf.get(data);
            boolean ok = buf.getInt() == LogStorage.crc(data);
            records.add(new Rec(records.size() + 1, at, len, dataAt, ok, read(data)));
        }
        return new Scan(records, null, false);
    }

    // what LogStorage.load will do with this file when the node starts
    private static String verdict(Scan s) {
        List<Rec> records = s.records();
        for (Rec r : records) {
            if (r.crcOk()) continue;
            boolean last = r.number() == records.size() && s.tail() == null;
            if (last) {
                return "When it starts, the node drops the last entry with a WARNING, keeps " + (records.size() - 1)
                        + " entries and gets the last one again from the leader";
            }
            return "The CRC of entry " + r.number() + " is wrong and more data follows, so the node will NOT start."
                    + " These may be committed entries, and it must not lose them";
        }
        if (s.tail() == null) return "When it starts, the node loads all " + records.size() + " entries";
        if (s.tailStopsTheNode()) return "The node will NOT start, the file is damaged before its end";
        return "When it starts, the node drops the end of the file with a WARNING and keeps " + records.size() + " entries";
    }

    private static LogEntry read(byte[] data) {
        try {
            return LogEntry.parseFrom(data);
        } catch (InvalidProtocolBufferException e) {
            return null;
        }
    }

    private static boolean hasHeader(byte[] all) {
        return all.length >= LogStorage.HEADER && ByteBuffer.wrap(all).getInt() == LogStorage.MAGIC;
    }

    private static boolean onlyZeros(byte[] all, int from) {
        for (int i = from; i < all.length; i++) {
            if (all[i] != 0) return false;
        }
        return true;
    }

    private static int indexOf(byte[] all, int from, int to, byte[] what) {
        for (int i = from; i + what.length <= to; i++) {
            int j = 0;
            while (j < what.length && all[i + j] == what[j]) j++;
            if (j == what.length) return i;
        }
        return -1;
    }

    private static void fail(String why) {
        System.out.println(why);
        System.exit(1);
    }
}
