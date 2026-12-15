package gr.uop.ds.raft;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Small histories where we know the answer, written in the same CSV format as RaftClient.
 * Times are plain numbers, only their order matters.
 */
class LinearizabilityCheckerTest {

    @TempDir
    Path dir;

    // writes the history to a file and runs the checker on it, like the command line does
    private boolean linearizable(String... ops) throws IOException {
        List<String> lines = new ArrayList<>();
        lines.add("client,op,key,value,start_ns,end_ns,status,result");
        lines.addAll(List.of(ops));
        Path file = dir.resolve("history.csv");
        Files.write(file, lines);
        return LinearizabilityChecker.checkFile(file.toString());
    }

    private static String put(String client, String key, String value, long start, long end, String status) {
        String result = status.equals("ok") ? "OK" : "";
        return String.join(",", client, "PUT", key, value, "" + start, "" + end, status, result);
    }

    private static String get(String client, String key, long start, long end, String result) {
        return String.join(",", client, "GET", key, "", "" + start, "" + end, "ok", result);
    }

    @Test
    void readAfterWriteSeesTheValue() throws IOException {
        assertTrue(linearizable(
                put("c1", "x", "a", 0, 10, "ok"),
                get("c2", "x", 20, 30, "a")));
    }

    @Test
    void readOfAKeyNeverWrittenIsNotFound() throws IOException {
        assertTrue(linearizable(
                get("c1", "x", 0, 10, "(not found)"),
                put("c1", "x", "a", 20, 30, "ok"),
                get("c2", "x", 40, 50, "a")));
    }

    @Test
    void staleReadIsAViolation() throws IOException {
        // b was written before the GET started, so the GET cannot see a
        assertFalse(linearizable(
                put("c1", "x", "a", 0, 10, "ok"),
                put("c1", "x", "b", 20, 30, "ok"),
                get("c2", "x", 40, 50, "a")));
    }

    @Test
    void readDuringAWriteMaySeeOldOrNew() throws IOException {
        // the write of b and the GET overlap in time, so both answers are fine
        assertTrue(linearizable(
                put("c1", "x", "a", 0, 10, "ok"),
                put("c1", "x", "b", 20, 60, "ok"),
                get("c2", "x", 30, 40, "a")));
        assertTrue(linearizable(
                put("c1", "x", "a", 0, 10, "ok"),
                put("c1", "x", "b", 20, 60, "ok"),
                get("c2", "x", 30, 40, "b")));
    }

    @Test
    void readCannotGoBackInTime() throws IOException {
        // once one GET has seen b, a later GET cannot see a again
        assertFalse(linearizable(
                put("c1", "x", "a", 0, 10, "ok"),
                put("c1", "x", "b", 20, 100, "ok"),
                get("c2", "x", 30, 40, "b"),
                get("c3", "x", 50, 60, "a")));
    }

    @Test
    void unknownPutMayHappenLateOrNever() throws IOException {
        // the client gave up on b, but it may still be applied much later
        assertTrue(linearizable(
                put("c1", "x", "a", 0, 10, "ok"),
                put("c1", "x", "b", 20, 30, "unknown"),
                get("c2", "x", 100, 110, "b")));
        // or it may never be applied
        assertTrue(linearizable(
                put("c1", "x", "a", 0, 10, "ok"),
                put("c1", "x", "b", 20, 30, "unknown"),
                get("c2", "x", 100, 110, "a")));
    }

    @Test
    void unknownPutCannotHappenBeforeItStarted() throws IOException {
        assertFalse(linearizable(
                put("c1", "x", "a", 0, 10, "ok"),
                get("c2", "x", 20, 30, "b"),
                put("c1", "x", "b", 40, 50, "unknown")));
    }

    @Test
    void failedPutMustNotBeSeen() throws IOException {
        // fail means the command surely did not run, so nobody may read b
        assertFalse(linearizable(
                put("c1", "x", "a", 0, 10, "ok"),
                put("c1", "x", "b", 20, 30, "fail"),
                get("c2", "x", 40, 50, "b")));
    }

    @Test
    void failedGetIsLeftOut() throws IOException {
        // a GET without an answer tells us nothing, whatever is written in its result
        assertTrue(linearizable(
                put("c1", "x", "a", 0, 10, "ok"),
                "c2,GET,x,,20,30,fail,leader unreachable"));
    }

    @Test
    void valueFromAnEarlierRunIsTheInitialValue() throws IOException {
        // old was written before this history, the cluster kept it in log.bin
        assertTrue(linearizable(
                get("c1", "x", 0, 10, "old"),
                put("c1", "x", "a", 20, 30, "ok"),
                get("c2", "x", 40, 50, "a")));
    }

    @Test
    void initialValueCannotComeBackAfterAWrite() throws IOException {
        assertFalse(linearizable(
                put("c1", "x", "a", 0, 10, "ok"),
                get("c2", "x", 20, 30, "old")));
    }

    @Test
    void everyKeyIsCheckedOnItsOwn() throws IOException {
        // x is fine, y has a stale read, so the whole history is not linearizable
        assertFalse(linearizable(
                put("c1", "x", "a", 0, 10, "ok"),
                get("c2", "x", 20, 30, "a"),
                put("c1", "y", "a", 0, 10, "ok"),
                put("c1", "y", "b", 20, 30, "ok"),
                get("c2", "y", 40, 50, "a")));
    }
}
