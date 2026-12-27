package gr.uop.ds.raft;

import gr.uop.ds.raft.proto.LogEntry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class RaftLogTest {

    private static LogEntry entry(long index, long term, String cmd) {
        return LogEntry.newBuilder().setIndex(index).setTerm(term).setCommand(cmd).build();
    }

    @Test
    void emptyLog() {
        RaftLog log = new RaftLog();
        assertEquals(0, log.lastIndex());
        assertEquals(0, log.lastTerm());
        assertEquals(0, log.termAt(0));    // the virtual entry before the first one
        assertEquals(-1, log.termAt(1));   // we don't have index 1
    }

    @Test
    void appendAndRead() {
        RaftLog log = new RaftLog();
        log.append(entry(1, 1, "PUT x 1"));
        log.append(entry(2, 1, "PUT y 2"));
        log.append(entry(3, 2, "DEL x"));
        assertEquals(3, log.lastIndex());
        assertEquals(2, log.lastTerm());
        assertEquals(1, log.termAt(2));
        assertEquals("DEL x", log.get(3).getCommand());
    }

    @Test
    void appendWithWrongIndexIsRejected() {
        RaftLog log = new RaftLog();
        assertThrows(IllegalArgumentException.class, () -> log.append(entry(2, 1, "PUT x 1")));
    }

    @Test
    void truncateRemovesFromIndexToEnd() {
        RaftLog log = new RaftLog();
        log.append(entry(1, 1, "a"));
        log.append(entry(2, 1, "b"));
        log.append(entry(3, 1, "c"));
        log.truncateFrom(2);
        assertEquals(1, log.lastIndex());
        assertEquals(-1, log.termAt(2));
        log.append(entry(2, 3, "b2"));      // after truncation, index 2 is free again
        assertEquals(3, log.termAt(2));
    }

    @Test
    void entriesFromReturnsTheTail() {
        RaftLog log = new RaftLog();
        log.append(entry(1, 1, "a"));
        log.append(entry(2, 1, "b"));
        log.append(entry(3, 2, "c"));
        assertEquals(2, log.entriesFrom(2).size());
        assertEquals("b", log.entriesFrom(2).get(0).getCommand());
        assertTrue(log.entriesFrom(4).isEmpty());
    }

        @Test
    void tryAppendRejectsWhenPrevDoesNotMatch() {
        RaftLog log = new RaftLog();
        log.append(entry(1, 1, "a"));
        assertFalse(log.tryAppend(2, 1, List.of(entry(3, 1, "c"))));   // we don't have index 2
        assertFalse(log.tryAppend(1, 2, List.of(entry(2, 2, "b"))));   // index 1 has term 1, not 2
        assertEquals(1, log.lastIndex());                               // nothing changed
    }

    @Test
    void tryAppendOnEmptyLogWithPrevZero() {
        RaftLog log = new RaftLog();
        assertTrue(log.tryAppend(0, 0, List.of(entry(1, 1, "a"), entry(2, 1, "b"))));
        assertEquals(2, log.lastIndex());
    }

    @Test
    void tryAppendHeartbeatWithNoEntries() {
        RaftLog log = new RaftLog();
        log.append(entry(1, 1, "a"));
        assertTrue(log.tryAppend(1, 1, List.of()));
        assertEquals(1, log.lastIndex());
    }

    @Test
    void tryAppendReplacesConflictingTail() {
        RaftLog log = new RaftLog();
        log.append(entry(1, 1, "a"));
        log.append(entry(2, 1, "b"));   // 2 and 3 came from an old leader
        log.append(entry(3, 1, "c"));   // and were never committed
        assertTrue(log.tryAppend(1, 1, List.of(entry(2, 2, "B"))));
        assertEquals(2, log.lastIndex());               // old 2 and 3 are gone
        assertEquals("B", log.get(2).getCommand());
    }

    @Test
    void tryAppendDoesNotDeleteOnLateDuplicate() {
        RaftLog log = new RaftLog();
        log.append(entry(1, 1, "a"));
        log.append(entry(2, 1, "b"));
        log.append(entry(3, 1, "c"));
        // a delayed AppendEntries carrying only entry 2 arrives after we already have 2 and 3
        assertTrue(log.tryAppend(1, 1, List.of(entry(2, 1, "b"))));
        assertEquals(3, log.lastIndex());               // entry 3 must survive
    }

    @Test
    void tryAppendDoesNotDeleteOnLateDuplicateAfterTermChange() {
        RaftLog log = new RaftLog();
        log.append(entry(1, 1, "a"));
        log.append(entry(2, 2, "b"));
        log.append(entry(3, 2, "c"));
        assertTrue(log.tryAppend(1, 1, List.of(entry(2, 2, "b"))));
        assertEquals(3, log.lastIndex());               // entry 3 must survive
    }

    @Test
    void upToDateComparesLastTermFirst() {
        RaftLog log = new RaftLog();
        log.append(entry(1, 1, "a"));
        log.append(entry(2, 2, "b"));                 // my last entry: index 2, term 2
        assertTrue(log.isUpToDate(3, 1));             // higher last term wins, even if shorter
        assertFalse(log.isUpToDate(1, 10));           // lower last term loses, even if longer
    }

    @Test
    void upToDateWithSameLastTermComparesLength() {
        RaftLog log = new RaftLog();
        log.append(entry(1, 1, "a"));
        log.append(entry(2, 2, "b"));
        assertTrue(log.isUpToDate(2, 2));             // identical: ok
        assertTrue(log.isUpToDate(2, 3));             // longer: ok
        assertFalse(log.isUpToDate(2, 1));            // shorter: no
    }

    @Test
    void emptyCandidateLogLosesAgainstNonEmpty() {
        RaftLog log = new RaftLog();
        log.append(entry(1, 1, "a"));
        assertFalse(log.isUpToDate(0, 0));            // the scenario above: empty node3 must not win
        assertTrue(new RaftLog().isUpToDate(0, 0));   // two empty logs are equal
    }

    // ---------- after a snapshot ----------

    private static RaftLog logOf(long... terms) {
        RaftLog log = new RaftLog();
        for (int i = 0; i < terms.length; i++) log.append(entry(i + 1, terms[i], "e" + (i + 1)));
        return log;
    }

    @Test
    void compactThrowsAwayTheStartAndKeepsTheIndexes() {
        RaftLog log = logOf(1, 1, 2, 2, 3);
        log.compactTo(3);
        assertEquals(3, log.baseIndex());
        assertEquals(5, log.lastIndex());
        assertEquals(3, log.lastTerm());
        assertNull(log.get(3));
        assertEquals("e4", log.get(4).getCommand());
        assertEquals(2, log.termAt(3));    // the last one we threw away, AppendEntries still asks for it
        assertEquals(-1, log.termAt(2));   // older than that we do not know
        log.append(entry(6, 3, "e6"));
        assertEquals("e6", log.get(6).getCommand());
    }

    @Test
    void logWithNothingAfterTheSnapshotStillKnowsItsEnd() {
        RaftLog log = logOf(1, 1, 2);
        log.compactTo(3);
        assertEquals(3, log.lastIndex());
        assertEquals(2, log.lastTerm());
        assertFalse(log.isUpToDate(1, 9));   // it votes as if it had the entries
        assertTrue(log.isUpToDate(2, 3));
        assertTrue(log.tryAppend(3, 2, List.of(entry(4, 2, "e4"))));
        assertEquals(4, log.lastIndex());
    }

    @Test
    void lateMessageAboutEntriesInTheSnapshotIsHarmless() {
        RaftLog log = logOf(1, 1, 2, 2, 3);
        log.compactTo(3);
        assertTrue(log.tryAppend(0, 0, List.of(entry(1, 1, "e1"), entry(2, 1, "e2"))));
        assertEquals(5, log.lastIndex());   // nothing was added or deleted
        // the start is in the snapshot and the end is new
        assertTrue(log.tryAppend(1, 1, List.of(entry(2, 1, "e2"), entry(3, 2, "e3"), entry(4, 2, "e4"), entry(5, 3, "e5"), entry(6, 3, "e6"))));
        assertEquals(6, log.lastIndex());
    }

    @Test
    void snapshotOfTheLeaderKeepsWhatFollowsIfTheTermIsTheSame() {
        RaftLog log = logOf(1, 1, 2, 2, 3);
        log.startAfter(4, 2);
        assertEquals(4, log.baseIndex());
        assertEquals("e5", log.get(5).getCommand());
    }

    @Test
    void snapshotOfTheLeaderEmptiesALogWithAnotherTerm() {
        RaftLog log = logOf(1, 1, 1, 1, 1);
        log.startAfter(4, 2);   // our entry 4 has term 1, so 5 is not the leader's either
        assertEquals(4, log.lastIndex());
        assertEquals(2, log.lastTerm());
        assertNull(log.get(5));
    }

    @Test
    void snapshotPastTheEndEmptiesTheLog() {
        RaftLog log = logOf(1, 1);
        log.startAfter(100, 7);
        assertEquals(100, log.lastIndex());
        assertEquals(7, log.lastTerm());
    }

    @Test
    void entriesFromStopsAtTheLimits() {
        RaftLog log = logOf(1, 1, 1, 1, 1, 1);
        log.compactTo(1);
        assertEquals(5, log.entriesFrom(2).size());
        assertEquals(3, log.entriesFrom(2, 3, Long.MAX_VALUE).size());
        assertEquals(2, log.entriesFrom(2, 3, Long.MAX_VALUE).get(0).getIndex());
        assertEquals(1, log.entriesFrom(2, 100, 1).size());   // always at least one, or the follower would wait for ever
        assertEquals(0, log.entriesFrom(7).size());
    }

    @Test
    void crashBetweenTheSnapshotAndTheShorterLogIsFixedOnLoad(@TempDir Path dir) throws Exception {
        RaftLog log = new RaftLog(new LogStorage(dir));
        for (int i = 1; i <= 5; i++) log.append(entry(i, 1, "e" + i));
        // snapshot.bin says 3 but log.bin still has everything
        RaftLog again = new RaftLog(new LogStorage(dir), 3, 1);
        assertEquals(3, again.baseIndex());
        assertEquals("e4", again.get(4).getCommand());
        assertEquals(2, new LogStorage(dir).load().size());   // and the file is short now
    }

    @Test
    void missingSnapshotStopsTheNode(@TempDir Path dir) throws Exception {
        RaftLog log = new RaftLog(new LogStorage(dir));
        for (int i = 1; i <= 5; i++) log.append(entry(i, 1, "e" + i));
        log.compactTo(3);
        assertThrows(IOException.class, () -> new RaftLog(new LogStorage(dir)));          // no snapshot at all
        assertThrows(IOException.class, () -> new RaftLog(new LogStorage(dir), 2, 1));    // an older one, entry 3 is nowhere
        assertEquals(5, new RaftLog(new LogStorage(dir), 3, 1).lastIndex());
    }
}
