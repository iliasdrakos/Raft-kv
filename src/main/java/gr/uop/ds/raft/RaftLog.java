package gr.uop.ds.raft;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import gr.uop.ds.raft.proto.LogEntry;


/**
 * The replicated log of a Raft node.
 * Indexes start at 1; index 0 is a virtual entry with term 0, so that
 * prevLogIndex = 0 always matches (no special case for an empty log).
 * After a snapshot the first entries are gone. baseIndex and baseTerm remember the last one
 * we threw away, and it plays the role that the virtual entry 0 had before.
 * Not thread-safe: always used while holding the RaftNode lock.
 */
public class RaftLog {

    private final List<LogEntry> entries; // entry with index i is stored at position i - 1
    private final LogStorage storage; // so we can save our entries. null = memory only
    private long baseIndex = 0; // the last entry we threw away, 0 if we still have all of them
    private long baseTerm = 0;

    public RaftLog() {
        this.storage = null;
        this.entries = new ArrayList<>();
    }

    public RaftLog(LogStorage storage) throws IOException {
        this(storage, 0, 0);
    }

    /**
     * The log of a node that has a snapshot up to snapshotIndex
     * @throws IOException if there are entries missing between the snapshot and the log
     */
    public RaftLog(LogStorage storage, long snapshotIndex, long snapshotTerm) throws IOException {
        this.storage = storage;
        this.entries = this.storage.load();
        if (!entries.isEmpty() && entries.getFirst().getIndex() > snapshotIndex + 1) {
            throw new IOException("log.bin starts at entry " + entries.getFirst().getIndex() + " but "
                    + (snapshotIndex == 0 ? "there is no snapshot.bin" : "snapshot.bin ends at " + snapshotIndex)
                    + ", so entries are missing and the node does not start. If the other nodes are fine,"
                    + " use reset-log and it gets everything again from the leader.");
        }
        startAfter(snapshotIndex, snapshotTerm);
    }

    /**
     * Keeps only the entries after the snapshot. It is the rule of the paper for InstallSnapshot
     * - we have the last entry of the snapshot with the same term, then what follows it is still good
     * - we do not have it or its term is different, then nothing of our log is useful
     * The same rule fixes a crash that came after we saved snapshot.bin and before we made log.bin shorter.
     */
    public void startAfter(long snapshotIndex, long snapshotTerm) {
        if (snapshotIndex <= baseIndex) return;
        int before = entries.size();
        boolean goesOn = !entries.isEmpty() && entries.getFirst().getIndex() == snapshotIndex + 1;
        for (LogEntry e : entries) {
            if (e.getIndex() == snapshotIndex && e.getTerm() == snapshotTerm) goesOn = true;
        }
        if (goesOn) entries.removeIf(e -> e.getIndex() <= snapshotIndex);
        else entries.clear();
        baseIndex = snapshotIndex;
        baseTerm = snapshotTerm;
        if (this.storage != null && entries.size() != before) this.storage.rewrite(entries);
    }

    /**
     * Throws away every entry up to index, a snapshot on disk already has their result.
     */
    public void compactTo(long index) {
        if (index <= baseIndex) return;
        baseTerm = termAt(index);
        entries.subList(0, position(index) + 1).clear();
        baseIndex = index;
        if (this.storage != null) this.storage.rewrite(entries);
    }

    /** The last entry we threw away, 0 if none. The leader cannot send this one or an older one. */
    public long baseIndex() {
        return baseIndex;
    }

    // where the entry with this index is in the list
    private int position(long index) {
        return Math.toIntExact(index - baseIndex - 1);
    }

    /** Index of the last entry, or 0 if the log is empty. */
    public long lastIndex() {
        if(!entries.isEmpty()) {
            return entries.getLast().getIndex();
        } else {
            return baseIndex;
        }
    }

    /** Term of the last entry, or 0 if the log is empty. */
    public long lastTerm() {
        if(!entries.isEmpty()) {
            return entries.getLast().getTerm();
        } else {
            return baseTerm;
        }
    }

    /** Term of the entry at index, 
     * 0 for the virtual entry 0, 
     * -1 if we don't have it. */
    public long termAt(long index) {
        if (index == 0) return 0;
        if (index == baseIndex) return baseTerm;
        if (index < baseIndex) return -1;   // it is in the snapshot, we do not remember its term
        if (index > lastIndex()) return -1;
        return entries.get(position(index)).getTerm();
    }

    /**
     * @param index to get the LogEntry
     * @return the log entry if found else null 
     */
    public LogEntry get(long index) {
        if (index <= baseIndex) return null;
        if (index > lastIndex()) return null;
        return entries.get(position(index));
    }

    
    /**
     * 
     * Checks the index and adds the entry in memory only
     */
    private void addEntry(LogEntry e) {
        if(e.getIndex() != lastIndex() + 1) {
              throw new IllegalArgumentException("expected index " + (lastIndex() + 1) + " but got " + e.getIndex());
        } else {
            entries.add(e);
        }
    }

    /**
     * @param e is the Log entry that we save in our list IF it has the same index as the lastIndex + 1 (the next one)
     * @throws IllegalArgumentException if the index is not lastIndex() + 1
     */
    public void append(LogEntry e) {
        addEntry(e); // check and add the entry
        if(this.storage != null) this.storage.append(List.of(e)); //  save this one entry
    }

    /**
     * Many entries together with one fsync, so 50 commands that wait cost as much as one.
     */
    public void appendAll(List<LogEntry> newEntries) {
        for (LogEntry e : newEntries) addEntry(e);
        if (this.storage != null) this.storage.append(newEntries);
    }

    /**
     * Follower side of AppendEntries.
     * First checks that our log has an entry at prevLogIndex with prevLogTerm.
     * This means our logs are identical up to prevLogIndex.
     * Then, for each new entry:
     *  - missing here: append it
     *  - same index, different term (conflict): delete it and everything after, then append
     *  - identical: do nothing. A late or duplicate message must NOT delete newer entries,
     *    because they may already be committed.
     * @param prevLogIndex index of the entry just before the new ones, in the leader's log
     * @param prevLogTerm  term of that entry
     * @param newEntries      the new entries (empty for a heartbeat)
     * @return false if the consistency check fails, true otherwise
     */
    public boolean tryAppend(long prevLogIndex, long prevLogTerm, List<LogEntry> newEntries) {
        if (prevLogIndex < baseIndex) {
            // a late message about entries that are in our snapshot. They are committed,
            // so they are the same as the leader's and we look only at what comes after them
            newEntries = newEntries.stream().filter(e -> e.getIndex() > baseIndex).toList();
            prevLogIndex = baseIndex;
            prevLogTerm = baseTerm;
        }
        if(termAt(prevLogIndex) != prevLogTerm) return false; // if the terms don't match return 

        List<LogEntry> added = new ArrayList<>();
        for(LogEntry element: newEntries) { // for every entry
            long existingTerm = termAt(element.getIndex());
            if (existingTerm == -1) {                          // we don't have this position yet, append it
                addEntry(element);
                added.add(element);
            } else if(existingTerm != element.getTerm()) { // if the terms don't match
                truncateFrom(element.getIndex()); // used when our entries conflict with the leader's
                addEntry(element); // then append the new ones
                added.add(element);
            }
        }
        if(this.storage != null && !added.isEmpty()) this.storage.append(added); // one fsync for all
        return true;
    }

    // this method deletes the entries from a specific index until the end of the list
    public void truncateFrom(long index) {
        Iterator<LogEntry> it = entries.iterator();

        while(it.hasNext()) {
            LogEntry element = it.next(); 
            if(element.getIndex() >= index) {
                it.remove();
            }
        }
        if(this.storage != null) this.storage.rewrite(entries); // rewrite the file with what is left
    }

    // returns a copy used by the leader to send entries to a follower
    public List<LogEntry> entriesFrom(long index) {
        return entriesFrom(index, Integer.MAX_VALUE, Long.MAX_VALUE);
    }

    /**
     * The entries from index on, but at most maxEntries of them and about maxBytes in total.
     * There is always at least one if we have it, so a very big entry can still leave.
     */
    public List<LogEntry> entriesFrom(long index, int maxEntries, long maxBytes) {
        List<LogEntry> temp_logs = new ArrayList<>();
        long bytes = 0;
        // we go straight to the position of index, a walk over the whole log gets slower as the log grows
        for (int i = Math.max(0, position(index)); i < entries.size() && temp_logs.size() < maxEntries; i++) {
            LogEntry element = entries.get(i);
            bytes += element.getSerializedSize();
            if (bytes > maxBytes && !temp_logs.isEmpty()) break;
            temp_logs.add(element);
        }
        return temp_logs;
    }

    /**
     * Election restriction.
     * A candidate's log is at least as up-to-date as ours if its last entry has a higher term,
     * or the same term and an index at least as large.
     * Voting only for such candidates guarantees Leader Completeness:
     * every new leader already has all committed entries.
     */
    public boolean isUpToDate(long candidateLastTerm, long candidateLastIndex) {
        long lastTerm = lastTerm();
        if (candidateLastTerm > lastTerm) {
            return true;
        } else if (candidateLastTerm == lastTerm) {
            return candidateLastIndex >= lastIndex();
        } else {
            return false;
        }
    }

}
