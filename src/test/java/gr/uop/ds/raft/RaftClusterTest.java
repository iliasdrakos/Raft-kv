package gr.uop.ds.raft;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import gr.uop.ds.raft.proto.CommandResponse;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerInterceptors;

/**
 * Integration tests, a real cluster of 3 nodes inside this JVM
 * Every node has its own gRPC server on a free port of 127.0.0.1 and its own folder,
 * so the nodes talk over the network exactly like with cluster.sh, only faster
 */
class RaftClusterTest {

    static {
        // RaftNode reads these once, when the class is loaded, so they must be set before the first node
        // A short election timeout makes the tests take seconds and not minutes
        System.setProperty("raft.heartbeat", "50");
        System.setProperty("raft.electionMin", "500");
        System.setProperty("raft.electionMax", "1000");
        System.setProperty("raft.color", "false");
    }

    private static final long WAIT_MS = 10_000;   // the longest we wait for something that should happen

    @TempDir
    Path dir;

    private final Map<String, String> cluster = new LinkedHashMap<>();   // id -> 127.0.0.1:port
    private final Map<String, RaftNode> nodes = new LinkedHashMap<>();
    private final Map<String, FaultInjector> faults = new LinkedHashMap<>();
    private final Map<String, Server> servers = new LinkedHashMap<>();

    // ---------- the cluster ----------

    private void startCluster(String... ids) throws IOException {
        for (String id : ids) cluster.put(id, "127.0.0.1:" + freePort());
        for (String id : ids) startNode(id);
    }

    // like Raft.main, without the terminal and the dashboard
    private void startNode(String id) throws IOException {
        FaultInjector f = new FaultInjector();
        RaftNode node = new RaftNode(id, cluster, f, dir.resolve(id));
        int port = Integer.parseInt(cluster.get(id).split(":")[1]);
        Server server = ServerBuilder.forPort(port)
                .addService(ServerInterceptors.intercept(new RaftServiceImpl(node), f))
                .build()
                .start();
        node.start();
        nodes.put(id, node);
        faults.put(id, f);
        servers.put(id, server);
    }

    private void stopNode(String id) throws InterruptedException {
        nodes.remove(id).stop();
        faults.remove(id);
        Server server = servers.remove(id);
        server.shutdownNow();
        server.awaitTermination(5, TimeUnit.SECONDS);   // the port must be free before the node starts again
    }

    @AfterEach
    void stopAll() throws InterruptedException {
        for (String id : new ArrayList<>(nodes.keySet())) stopNode(id);
    }

    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    // ---------- what we look at ----------

    // waits until the condition is true, or fails the test after WAIT_MS
    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long end = System.currentTimeMillis() + WAIT_MS;
        while (System.currentTimeMillis() < end) {
            if (condition.getAsBoolean()) return;
            Thread.sleep(20);
        }
        fail("waited " + WAIT_MS + " ms for " + what);
    }

    // the leader that every running node follows, or null if they do not agree yet
    private String agreedLeader() {
        String leader = null;
        for (RaftNode n : nodes.values()) {
            NodeStatus s = n.snapshot();
            String says = s.role() == RaftNode.Role.LEADER ? s.id() : s.leader();
            if (says == null) return null;
            if (leader == null) leader = says;
            else if (!leader.equals(says)) return null;
        }
        return leader;
    }

    private String waitForLeader() throws InterruptedException {
        await("one leader that every node follows", () -> agreedLeader() != null);
        return agreedLeader();
    }

    // the safety rule of the election: never two leaders in the same term
    private void assertAtMostOneLeaderPerTerm() {
        Map<Long, String> leaderOfTerm = new LinkedHashMap<>();
        for (RaftNode n : nodes.values()) {
            NodeStatus s = n.snapshot();
            if (s.role() != RaftNode.Role.LEADER) continue;
            String other = leaderOfTerm.put(s.term(), s.id());
            assertNull(other, "two leaders in term " + s.term() + ": " + other + " and " + s.id());
        }
    }

    // sends the command from a node and tries again while there is no leader yet
    private CommandResponse run(String from, String command) throws InterruptedException {
        long end = System.currentTimeMillis() + WAIT_MS;
        CommandResponse r;
        do {
            r = nodes.get(from).execute(command);
            if (r.getSuccess()) return r;
            Thread.sleep(50);
        } while (System.currentTimeMillis() < end);
        return r;
    }

    private String follower(String leader) {
        return nodes.keySet().stream().filter(id -> !id.equals(leader)).findFirst().orElseThrow();
    }

    // ---------- the tests ----------

    @Test
    void electsOneLeaderThatEveryoneFollows() throws Exception {
        startCluster("a", "b", "c");

        String leader = waitForLeader();

        assertTrue(nodes.containsKey(leader));
        assertAtMostOneLeaderPerTerm();
        long term = nodes.get(leader).snapshot().term();
        for (RaftNode n : nodes.values()) assertEquals(term, n.snapshot().term(), "every node is in the term of the leader");
    }

    @Test
    void commandFromAFollowerIsAppliedOnEveryNode() throws Exception {
        startCluster("a", "b", "c");
        String leader = waitForLeader();

        CommandResponse r = run(follower(leader), "PUT x 5");   // the follower forwards it to the leader

        assertTrue(r.getSuccess(), r.getResult());
        await("x = 5 on every node", () -> nodes.values().stream().allMatch(n -> "5".equals(n.localGet("x"))));
    }

    @Test
    void newLeaderWhenTheLeaderIsCutOff() throws Exception {
        startCluster("a", "b", "c");
        String old = waitForLeader();
        long oldTerm = nodes.get(old).snapshot().term();

        faults.get(old).isolate();   // every RPC to or from the old leader is dropped

        // the two others elect one of them, in a newer term
        await("a new leader among the other two", () -> nodes.entrySet().stream()
                .anyMatch(e -> !e.getKey().equals(old)
                        && e.getValue().snapshot().role() == RaftNode.Role.LEADER
                        && e.getValue().snapshot().term() > oldTerm));
        // CheckQuorum: the old leader does not hear a majority, so it steps down by itself
        await(old + " steps down", () -> nodes.get(old).snapshot().role() != RaftNode.Role.LEADER);
        assertAtMostOneLeaderPerTerm();

        String newLeader = nodes.entrySet().stream()
                .filter(e -> e.getValue().snapshot().role() == RaftNode.Role.LEADER)
                .map(Map.Entry::getKey).findFirst().orElseThrow();
        assertTrue(run(newLeader, "PUT y 7").getSuccess(), "two of three nodes are a majority");

        faults.get(old).off();   // the old leader comes back and gets the entry it missed
        await(old + " has y = 7", () -> "7".equals(nodes.get(old).localGet("y")));
        await("everyone follows " + newLeader, () -> newLeader.equals(agreedLeader()));
    }

    @Test
    void noCommitWithoutAMajority() throws Exception {
        startCluster("a", "b", "c");
        String leader = waitForLeader();
        for (String id : nodes.keySet()) {
            if (!id.equals(leader)) faults.get(id).isolate();   // the leader is alone
        }

        CommandResponse r = nodes.get(leader).execute("PUT z 1");

        assertFalse(r.getSuccess(), "1 of 3 is not a majority, but the answer was " + r.getResult());
        for (RaftNode n : nodes.values()) assertNull(n.localGet("z"), "z must not be applied anywhere");

        // after the heal z may be committed or dropped, that is why the answer said "outcome unknown"
        // but every node must end up with the same answer
        for (FaultInjector f : faults.values()) f.off();
        String newLeader = waitForLeader();
        assertTrue(run(newLeader, "PUT w 2").getSuccess());
        await("every node agrees on z and w", () -> {
            List<String> z = nodes.values().stream().map(n -> n.localGet("z")).toList();
            boolean sameZ = z.stream().allMatch(v -> Objects.equals(v, z.get(0)));
            boolean w = nodes.values().stream().allMatch(n -> "2".equals(n.localGet("w")));
            return sameZ && w;
        });
    }

    @Test
    void restartedNodeKeepsItsLogAndCatchesUp() throws Exception {
        startCluster("a", "b", "c");
        String leader = waitForLeader();
        assertTrue(run(leader, "PUT k 1").getSuccess());
        String f = follower(leader);
        await(f + " has k = 1", () -> "1".equals(nodes.get(f).localGet("k")));

        stopNode(f);
        assertTrue(run(leader, "PUT k 2").getSuccess(), "the other two are still a majority");
        startNode(f);   // the same folder, so the same state.txt and log.bin

        long afterRestart = nodes.get(f).snapshot().lastLogIndex();
        assertTrue(afterRestart >= 2, "the log came back from log.bin, it has " + afterRestart + " entries");
        await(f + " catches up to k = 2", () -> "2".equals(nodes.get(f).localGet("k")));
    }

    @Test
    void followerThatLostItsLogGetsItAgain() throws Exception {
        startCluster("a", "b", "c");
        String leader = waitForLeader();
        assertTrue(run(leader, "PUT k 1").getSuccess());
        assertTrue(run(leader, "PUT k 2").getSuccess());
        String f = follower(leader);
        await(f + " has k = 2", () -> "2".equals(nodes.get(f).localGet("k")));

        stopNode(f);
        // like ./cluster.sh reset-log, log.bin is gone but state.txt with the term and the vote stays
        Files.move(dir.resolve(f).resolve("log.bin"), dir.resolve(f).resolve("log.bin.damaged"));
        startNode(f);
        // the leader still remembers that f had every entry, and it must send them again all the same
        await(f + " gets k = 2 again", () -> "2".equals(nodes.get(f).localGet("k")));
    }

    @Test
    void followerThatDroppedADamagedLastEntryGetsItAgain() throws Exception {
        startCluster("a", "b", "c");
        String leader = waitForLeader();
        assertTrue(run(leader, "PUT k 1").getSuccess());
        assertTrue(run(leader, "PUT k 2").getSuccess());
        String f = follower(leader);
        await(f + " has k = 2", () -> "2".equals(nodes.get(f).localGet("k")));
        long last = nodes.get(f).snapshot().lastLogIndex();

        stopNode(f);
        LogTool.damage(dir.resolve(f).resolve("log.bin"), "last");   // like ./cluster.sh damage f last
        // we check before the start, because after it the leader may send the entry again at once
        assertEquals(last - 1, new LogStorage(dir.resolve(f)).load().size(), "the CRC is wrong, so the last entry is dropped");
        startNode(f);
        await(f + " gets the last entry again", () -> "2".equals(nodes.get(f).localGet("k")));
    }
}
