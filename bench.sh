#!/usr/bin/env bash
# The measurements of the thesis. It starts its own clusters on this computer, on other ports
# and in its own folder (bench/run), so it does not touch the data of cluster.sh or of Docker.
# Stop your own cluster first, it would take CPU from the measurement.
#
#   ./bench.sh throughput     commands per second and latency for 3, 5 and 7 nodes while the clients grow,
#                             with group commit and without it          -> bench/throughput.csv
#   ./bench.sh reads          the same for 3 nodes with 0, 50 and 100% reads   -> bench/reads.csv
#   ./bench.sh recovery       how long a node needs to come back, with snapshots and without,
#                             after a crash and with an empty disk     -> bench/recovery.csv
#   ./bench.sh all            all of them, about 25 minutes
#
# Extra settings:
#   NODES="3 5" CLIENTS=1,8,64 TIME=5 ./bench.sh throughput      fewer nodes, other clients, 5 s for every line
#   ENTRIES="10000 50000" ./bench.sh recovery                    other sizes of the log
#   REPEAT=3 ./bench.sh throughput                               every measurement three times
#   NODE_OPTS="-Draft.quiet=false" ./bench.sh recovery           other options for the nodes, here the normal logs
set -euo pipefail
cd "$(dirname "$0")"

NODES=${NODES:-"3 5 7"}
CLIENTS=${CLIENTS:-1,2,4,8,16,32,64,128}
TIME=${TIME:-10}
ENTRIES=${ENTRIES:-"10000 50000 100000"}
REPEAT=${REPEAT:-1}
JAVA_OPTS=${JAVA_OPTS:-"-Xmx256m -XX:+UseSerialGC"}
NODE_OPTS=${NODE_OPTS:-}
ROOT=$PWD
RUN=$ROOT/bench/run
PIDS=()

usage() { awk 'NR > 1 && !/^#/ { exit } NR > 1 { sub(/^# ?/, ""); print }' "$0"; exit 1; }

node_name() { echo "n$1"; }

start_node() {   # start_node <number> <node options...>
  local i=$1; shift
  # shellcheck disable=SC2086   # JAVA_OPTS and NODE_OPTS hold several options
  (cd "$RUN" && exec java $JAVA_OPTS -cp "$CP" -Draft.config=bench.conf -Draft.http=false -Draft.color=false \
      -Draft.heartbeat=100 -Draft.quiet=true "$@" $NODE_OPTS gr.uop.ds.raft.Raft "$(node_name "$i")" >> "n$i.log" 2>&1 < /dev/null) &
  PIDS[$i]=$!
}

stop_cluster() {
  local p
  # wait in the same line, otherwise bash prints "Killed" for every node and it looks like an error
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && { kill -9 "$p"; wait "$p"; } 2>/dev/null || true; done
  PIDS=()
}
trap stop_cluster EXIT

start_cluster() {   # start_cluster <how many> <node options...>
  local n=$1 i; shift
  stop_cluster
  rm -rf "$RUN"; mkdir -p "$RUN"
  for i in $(seq "$n"); do echo "$(node_name "$i") 127.0.0.1 $((52050 + i)) $((18080 + i))"; done > "$RUN/bench.conf"
  for i in $(seq "$n"); do : > "$RUN/n$i.log"; done
  for i in $(seq "$n"); do start_node "$i" "$@"; done
  wait_for "a leader" "LEADER of term" "$RUN"/n*.log
  sleep 2   # until every channel is open
}

wait_for() {   # wait_for <what> <text> <files...>
  local what=$1 text=$2; shift 2
  for _ in $(seq 600); do
    grep -qs -- "$text" "$@" && return 0
    sleep 0.1
  done
  echo "waited 60 s for $what, look in $RUN/*.log"; exit 1
}

client() {   # client <label> <RaftBench arguments...>
  local label=$1; shift
  (cd "$RUN" && java -Xmx384m -cp "$CP" -Draft.config=bench.conf -Dbench.label="$label" gr.uop.ds.raft.RaftBench "$@")
}

throughput() {
  local n batch r
  for r in $(seq "$REPEAT"); do
    for n in $NODES; do
      for batch in 1000 1; do
        start_cluster "$n" -Draft.maxBatch=$batch
        client "$([ $batch = 1 ] && echo "one fsync per command" || echo "group commit")" "$CLIENTS" "$TIME" 0 "$ROOT/bench/throughput.csv"
      done
    done
  done
}

reads() {
  local r percent
  for r in $(seq "$REPEAT"); do
    for percent in 0 50 100; do
      start_cluster 3
      client "$percent% reads" "$CLIENTS" "$TIME" "$percent" "$ROOT/bench/reads.csv"
    done
  done
}

size_of() { [ -f "$1" ] && wc -c < "$1" | tr -d ' ' || echo 0; }

# writes many entries, then a follower crashes and starts again: once with its disk and once with an empty one
recovery() {
  local r n every f disk log snap line ms loaded csv=$ROOT/bench/recovery.csv
  [ -f "$csv" ] || echo "snapshots,entries,disk,log_bytes,snapshot_bytes,load_ms,caught_up_ms" > "$csv"
  for r in $(seq "$REPEAT"); do
    for n in $ENTRIES; do
      for every in 0 5000; do
        start_cluster 3 -Draft.snapshotEvery=$every
        client "" fill "$n"
        sleep 1
        f=1; grep -q "LEADER of term" "$RUN/n1.log" && f=2   # any node that is not the leader
        for disk in kept empty; do
          { kill -9 "${PIDS[$f]}"; wait "${PIDS[$f]}"; } 2>/dev/null || true
          [ $disk = kept ] || rm -f "$RUN/data/n$f/log.bin" "$RUN/data/n$f/snapshot.bin"
          log=$(size_of "$RUN/data/n$f/log.bin"); snap=$(size_of "$RUN/data/n$f/snapshot.bin")
          : > "$RUN/n$f.log"
          start_node "$f" -Draft.snapshotEvery=$every
          wait_for "n$f to catch up" "caught up with the leader" "$RUN/n$f.log"
          ms=$(sed -n 's/.*caught up with the leader.*, \([0-9]*\) ms after the start.*/\1/p' "$RUN/n$f.log" | head -1)
          loaded=$(sed -n 's/.*all from disk in \([0-9]*\) ms.*/\1/p' "$RUN/n$f.log" | head -1)
          line="$([ $every = 0 ] && echo no || echo yes),$n,$disk,$log,$snap,$loaded,$ms"
          echo "$line" >> "$csv"
          echo "snapshots,entries,disk,log_bytes,snapshot_bytes,load_ms,caught_up_ms = $line"
          sleep 1
        done
      done
    done
  done
}

case "${1:-}" in throughput|reads|recovery|all) ;; *) usage ;; esac
mkdir -p bench
if [ -z "${SKIP_BUILD:-}" ]; then ./cluster.sh build; fi
CP="$ROOT/target/classes:$(cat .cluster/cp.txt)"
if [ "$1" = all ]; then throughput; reads; recovery; else "$1"; fi
echo "results in bench/, one line per measurement"
