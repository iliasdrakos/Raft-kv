package gr.uop.ds.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.Test;

class KvStoreTest {

    @Test
    void putThenGet() {
        KvStore kv = new KvStore();
        assertEquals("OK", kv.apply("PUT x 5"));
        assertEquals("5", kv.get("x"));
    }

    @Test
    void putOverwrites() {
        KvStore kv = new KvStore();
        kv.apply("PUT x 1");
        kv.apply("PUT x 2");
        assertEquals("2", kv.get("x"));
    }

    @Test
    void deleteExistingAndMissing() {
        KvStore kv = new KvStore();
        kv.apply("PUT x 1");
        assertEquals("OK", kv.apply("DEL x"));
        assertNull(kv.get("x"));
        assertEquals("NOT_FOUND", kv.apply("DEL x"));
    }

    @Test
    void commandsAreCaseInsensitive() {
        KvStore kv = new KvStore();
        kv.apply("put y 3");
        assertEquals("3", kv.get("y"));
    }

    @Test
    void valueMayContainSpaces() {
        KvStore kv = new KvStore();
        kv.apply("PUT msg hello world");
        assertEquals("hello world", kv.get("msg"));
    }

    @Test
    void noopAndInvalidCommandsDoNotChangeState() {
        KvStore kv = new KvStore();
        assertEquals("OK", kv.apply("NOOP"));
        assertTrue(kv.apply("FOO bar").startsWith("ERR"));
        assertTrue(kv.apply("PUT onlykey").startsWith("ERR"));   // missing value
        assertTrue(kv.apply("DEL").startsWith("ERR"));           // missing key
        assertEquals(0, kv.size());
    }

    @Test
    void getReturnsTheValueOrNotFound() {
        KvStore kv = new KvStore();
        assertEquals("(not found)", kv.apply("GET x"));
        kv.apply("PUT x 5");
        assertEquals("5", kv.apply("GET x"));
        assertEquals(1, kv.size());   // a GET changes nothing
    }

    @Test
    void incrStartsFromZero() {
        KvStore kv = new KvStore();
        assertEquals("1", kv.apply("INCR n"));
        assertEquals("2", kv.apply("INCR n"));
        assertEquals("2", kv.get("n"));
    }

    @Test
    void incrOnTextIsAnErrorAndKeepsTheValue() {
        KvStore kv = new KvStore();
        kv.apply("PUT n abc");
        assertTrue(kv.apply("INCR n").startsWith("ERR"));
        assertEquals("abc", kv.get("n"));
    }

    @Test
    void sameSeqIsAppliedOnlyOnce() {
        KvStore kv = new KvStore();
        assertEquals("1", kv.apply("c1", 1, "INCR n"));
        // a retry that also got into the log gets the first answer and does not count again
        assertEquals("1", kv.apply("c1", 1, "INCR n"));
        assertEquals("1", kv.get("n"));
    }

    @Test
    void lateRetryDoesNotUndoANewerWrite() {
        KvStore kv = new KvStore();
        kv.apply("c1", 1, "PUT x 1");
        kv.apply("c2", 1, "PUT x 2");
        // the retry of c1 comes after the write of c2, it must not bring back x = 1
        assertEquals("OK", kv.apply("c1", 1, "PUT x 1"));
        assertEquals("2", kv.get("x"));
    }

    @Test
    void olderSeqIsRejected() {
        KvStore kv = new KvStore();
        kv.apply("c1", 1, "INCR n");
        kv.apply("c1", 2, "INCR n");
        assertTrue(kv.apply("c1", 1, "INCR n").startsWith("ERR old request"));
        assertEquals("2", kv.get("n"));
    }

    @Test
    void everyClientHasItsOwnSeq() {
        KvStore kv = new KvStore();
        kv.apply("c1", 1, "INCR n");
        kv.apply("c2", 1, "INCR n");   // the same seq from another client is a new command
        assertEquals("2", kv.get("n"));
    }

    @Test
    void commandWithoutClientIsAlwaysApplied() {
        KvStore kv = new KvStore();
        kv.apply(null, 0, "INCR n");
        kv.apply(null, 0, "INCR n");
        kv.apply("", 0, "INCR n");
        assertEquals("3", kv.get("n"));
    }

    @Test
    void isDuplicateFollowsTheLastSeq() {
        KvStore kv = new KvStore();
        assertFalse(kv.isDuplicate("c1", 1));
        kv.apply("c1", 2, "PUT x 1");
        assertTrue(kv.isDuplicate("c1", 1));
        assertTrue(kv.isDuplicate("c1", 2));
        assertFalse(kv.isDuplicate("c1", 3));
        assertFalse(kv.isDuplicate("", 1));
    }

    @Test
    void snapshotBringsBackTheKeysAndForgetsTheRest() throws Exception {
        KvStore old = new KvStore();
        old.apply("PUT x 5");
        old.apply("PUT msg hello world");
        KvStore kv = new KvStore();
        kv.apply("PUT z 1");   // not in the snapshot, so it must go
        kv.restore(old.toBytes());
        assertEquals("5", kv.get("x"));
        assertEquals("hello world", kv.get("msg"));
        assertNull(kv.get("z"));
        assertEquals(2, kv.size());
    }

    @Test
    void snapshotKeepsTheSessions() throws Exception {
        KvStore old = new KvStore();
        old.apply("c1", 7, "INCR n");
        KvStore kv = new KvStore();
        kv.restore(old.toBytes());
        // the retry comes after the snapshot, it gets the old answer and does not count again
        assertEquals("1", kv.apply("c1", 7, "INCR n"));
        assertEquals("1", kv.get("n"));
        assertEquals("2", kv.apply("c1", 8, "INCR n"));
    }
}
