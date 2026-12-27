package gr.uop.ds.raft;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import gr.uop.ds.raft.proto.CommandRequest;
import gr.uop.ds.raft.proto.CommandResponse;
import gr.uop.ds.raft.proto.RaftServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

/**
 * Measures how many commands per second the cluster can do and how long each one takes,
 * while the number of clients grows.
 *
 * Every client is one thread with its own session. It sends one command, waits for the answer
 * and sends the next one at once (a closed loop), so the load grows only when we add clients.
 * BENCH in the terminal of a node is the same thing with a single client.
 *
 * Usage: {@code RaftBench [clients] [seconds] [read percent] [csv file]}
 *   RaftBench 1,2,4,8,16,32,64 10 0 bench.csv
 * Before the first measurement it runs for some seconds without counting,
 * because a cold JVM is many times slower.
 *
 * {@code RaftBench fill <n>} only writes n entries as fast as it can, for the recovery experiment.
 *
 * The cluster comes from the same file as the nodes (-Draft.config=cluster.conf).
 * -Dbench.label=... is written in the first column of the CSV, for example the settings of the nodes.
 */
public class RaftBench {

    private static final List<ClusterConfig.Member> NODES = ClusterConfig.members();
    private static final int KEYS = Integer.getInteger("bench.keys", 1000);
    private static final int VALUE_BYTES = Integer.getInteger("bench.valueBytes", 16);
    private static final int WARMUP_SECONDS = Integer.getInteger("bench.warmup", 5);
    private static final String LABEL = System.getProperty("bench.label", "");

    private final List<RaftServiceGrpc.RaftServiceBlockingStub> stubs = new ArrayList<>();
    private final List<ManagedChannel> channels = new ArrayList<>();
    private volatile int leader = 0;   // position in NODES, every client learns it from the first answer

    // what one client saw, only its own thread writes here so there is no lock to wait for
    private static class Result {
        long[] micros = new long[1024];
        int ok = 0;
        int failed = 0;    // tries that did not succeed, the same command is sent again

        void add(long latencyMicros) {
            if (ok == micros.length) micros = Arrays.copyOf(micros, ok * 2);
            micros[ok++] = latencyMicros;
        }
    }

    private RaftBench() {
        for (ClusterConfig.Member m : NODES) {
            ManagedChannel ch = ManagedChannelBuilder.forTarget(m.grpcTarget()).usePlaintext().build();
            channels.add(ch);
            stubs.add(RaftServiceGrpc.newBlockingStub(ch));
        }
    }

    public static void main(String[] args) throws Exception {
        RaftBench bench = new RaftBench();
        try {
            if (args.length >= 2 && args[0].equals("fill")) {
                bench.fill(Integer.parseInt(args[1]));
            } else {
                String clients = args.length > 0 ? args[0] : "1,2,4,8,16,32,64";
                int seconds = args.length > 1 ? Integer.parseInt(args[1]) : 10;
                int reads = args.length > 2 ? Integer.parseInt(args[2]) : 0;
                bench.sweep(clients.split(","), seconds, reads, args.length > 3 ? Path.of(args[3]) : null);
            }
        } finally {
            for (ManagedChannel ch : bench.channels) ch.shutdownNow();
        }
    }

    private void sweep(String[] clients, int seconds, int readPercent, Path csv) throws Exception {
        System.out.printf("%d nodes, %d%% reads, %d s for every line, values of %d bytes on %d keys %s%n",
                NODES.size(), readPercent, seconds, VALUE_BYTES, KEYS, LABEL);
        int most = Arrays.stream(clients).mapToInt(c -> Integer.parseInt(c.trim())).max().orElse(1);
        if (WARMUP_SECONDS > 0) run(most, WARMUP_SECONDS, Integer.MAX_VALUE, readPercent);
        System.out.println(" clients      ops/s   avg ms   p50 ms   p95 ms   p99 ms   max ms   failed tries");
        for (String c : clients) {
            int n = Integer.parseInt(c.trim());
            long t0 = System.nanoTime();
            List<Result> results = run(n, seconds, Integer.MAX_VALUE, readPercent);
            double took = (System.nanoTime() - t0) / 1e9;
            long[] all = merge(results);
            int failed = results.stream().mapToInt(r -> r.failed).sum();
            double avg = Arrays.stream(all).average().orElse(0) / 1000;
            System.out.printf("%8d %10.1f %8.2f %8.2f %8.2f %8.2f %8.2f %14d%n", n, all.length / took, avg,
                    percentile(all, 0.50), percentile(all, 0.95), percentile(all, 0.99), percentile(all, 1.0), failed);
            if (csv != null) {
                if (!Files.exists(csv)) {
                    Files.writeString(csv, "label,nodes,read_percent,clients,seconds,ok,failed_tries,ops_per_s,avg_ms,p50_ms,p95_ms,p99_ms,max_ms\n");
                }
                // Locale.ROOT, so a Greek computer writes 3.5 and not 3,5 which would break the CSV
                Files.writeString(csv, String.format(java.util.Locale.ROOT, "%s,%d,%d,%d,%.1f,%d,%d,%.1f,%.3f,%.3f,%.3f,%.3f,%.3f%n",
                        LABEL, NODES.size(), readPercent, n, took, all.length, failed, all.length / took, avg,
                        percentile(all, 0.50), percentile(all, 0.95), percentile(all, 0.99), percentile(all, 1.0)),
                        StandardOpenOption.APPEND);
            }
        }
    }

    private void fill(int n) throws Exception {
        int clients = Math.min(64, n);
        long t0 = System.nanoTime();
        run(clients, 3600, n / clients, 0);
        System.out.printf("wrote %d entries in %.1f s%n", n / clients * clients, (System.nanoTime() - t0) / 1e9);
    }

    // starts the clients together and waits until all of them finish
    private List<Result> run(int clients, int seconds, int commandsEach, int readPercent) throws InterruptedException {
        long endAt = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        List<Result> results = new ArrayList<>();
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < clients; i++) {
            Result r = new Result();
            String id = "bench" + i + "-" + System.nanoTime();   // a new session for every run
            Thread t = new Thread(() -> client(id, endAt, commandsEach, readPercent, r), id);
            results.add(r);
            threads.add(t);
            t.start();
        }
        for (Thread t : threads) t.join();
        return results;
    }

    private void client(String id, long endAt, int commands, int readPercent, Result r) {
        Random rnd = new Random();
        String value = "v".repeat(VALUE_BYTES);
        for (long seq = 1; seq <= commands && System.nanoTime() < endAt; seq++) {
            String key = "k" + rnd.nextInt(KEYS);
            String command = rnd.nextInt(100) < readPercent ? "GET " + key : "PUT " + key + " " + value;
            CommandRequest req = CommandRequest.newBuilder().setCommand(command).setClientId(id).setSeq(seq).build();
            long t0 = System.nanoTime();
            // a retry keeps the same seq, so the command is never applied twice
            while (!send(req)) {
                r.failed++;
                if (System.nanoTime() > endAt) return;
                try {
                    Thread.sleep(20);
                } catch (InterruptedException e) {
                    return;
                }
            }
            r.add((System.nanoTime() - t0) / 1000);   // the time of the retries counts, the client waited for them too
        }
    }

    // one try, on failure the next try goes to another node
    private boolean send(CommandRequest req) {
        int target = leader;
        try {
            CommandResponse resp = stubs.get(target).withDeadlineAfter(2, TimeUnit.SECONDS).clientCommand(req);
            if (resp.getSuccess()) return true;
            int hint = positionOf(resp.getLeaderId());
            if (resp.getResult().equals("not the leader") && target == leader) leader = hint >= 0 ? hint : next(target);
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() == Status.Code.UNAVAILABLE && target == leader) leader = next(target);
        }
        return false;
    }

    private static int positionOf(String id) {
        for (int i = 0; i < NODES.size(); i++) {
            if (NODES.get(i).id().equals(id)) return i;
        }
        return -1;
    }

    private static int next(int node) {
        return (node + 1) % NODES.size();
    }

    private static long[] merge(List<Result> results) {
        long[] all = new long[results.stream().mapToInt(r -> r.ok).sum()];
        int at = 0;
        for (Result r : results) {
            System.arraycopy(r.micros, 0, all, at, r.ok);
            at += r.ok;
        }
        Arrays.sort(all);
        return all;
    }

    // nearest rank like in Raft.java, the samples are in microseconds and the answer in ms
    private static double percentile(long[] sorted, double q) {
        if (sorted.length == 0) return 0;
        int rank = (int) Math.ceil(q * sorted.length);
        return sorted[Math.max(rank, 1) - 1] / 1000.0;
    }
}
