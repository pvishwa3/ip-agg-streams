#!/usr/bin/env bash
# Run ip-agg-streams on this machine against the GlueOps cluster, without deploying it: read Tempo's own
# `tempo-traces` topic through a port-forward and remote-write the views to the cluster's Prometheus replicas.
#
#   ./deploy/local.sh setup   # once, if Java 21+ or Maven is missing: install them under ~/.local (no sudo)
#   ./deploy/local.sh run     # port-forwards, build, start the app in the foreground (Ctrl-C stops all of it)
#   ./deploy/local.sh check   # from a second terminal: input counters, consumer lag, the rolling window's top IPs
#   ./deploy/local.sh reset   # after stopping: delete this machine's consumer group, internal topics and local state
#
# One-time setup: the broker advertises its in-cluster name, so that name has to point at the port-forward:
#   echo "127.0.0.1 glueops-core-tempo-kafka.glueops-core-monitoring.svc.cluster.local" | sudo tee -a /etc/hosts
#
# Tempo is not affected: the app reads with its own consumer group (ip-agg-local-<user>). It does create two small
# internal topics on Tempo's broker (<group>-by-ip-repartition, <group>-ip-bucket-counts-changelog); `reset` removes them.
set -euo pipefail
cd "$(dirname "$0")/.."

MON_NS=${MON_NS:-glueops-core-monitoring}
KAFKA_SVC=${KAFKA_SVC:-glueops-core-tempo-kafka}
KAFKA_HOST=${KAFKA_HOST:-$KAFKA_SVC.$MON_NS.svc.cluster.local}   # must equal the broker's advertised host
KAFKA_PORT=${KAFKA_PORT:-9092}                                    # and port: the client reconnects to exactly this
PROM_PODS=${PROM_PODS:-}                                          # default: every Prometheus pod in MON_NS
PROM_LOCAL_PORT=${PROM_LOCAL_PORT:-19090}                         # replica i is forwarded to PROM_LOCAL_PORT + i
APP_PORT=${APP_PORT:-18090}                                       # the app's HTTP port (8080 is often taken)
LOG_DIR=$PWD/target/local-logs
WHO=$(whoami | tr -c 'a-zA-Z0-9\n' '-')
export KAFKA_APPLICATION_ID=${KAFKA_APPLICATION_ID:-ip-agg-local-$WHO}
export POD_NAME=${POD_NAME:-local-$WHO}                            # the `instance` label of the pushed series
export INPUT_TOPIC=${INPUT_TOPIC:-tempo-traces}
export INPUT_FORMAT=${INPUT_FORMAT:-tempo}                         # otlp_proto if INPUT_TOPIC=otlp-spans-ip
export KAFKA_STREAM_THREADS=${KAFKA_STREAM_THREADS:-3}             # tempo-traces has 3 partitions
export KAFKA_STATE_DIR=${KAFKA_STATE_DIR:-$PWD/target/local-state}
export SERVER_PORT=$APP_PORT
export TOP_IPS=${TOP_IPS:-10}
JDK_DIR=${JDK_DIR:-$HOME/.local/jdk-21}
MAVEN_VERSION=${MAVEN_VERSION:-3.9.14}
MAVEN_DIR=${MAVEN_DIR:-$HOME/.local/maven}
[ -x "$JDK_DIR/bin/java" ] && { export JAVA_HOME=$JDK_DIR; export PATH=$JDK_DIR/bin:$PATH; }
[ -x "$MAVEN_DIR/bin/mvn" ] && export PATH=$MAVEN_DIR/bin:$PATH


broker() {  # broker <script> <args...>: a Kafka CLI inside the broker pod (no local Kafka tools needed)
  kubectl -n "$MON_NS" exec "deploy/$KAFKA_SVC" -- "/opt/kafka/bin/$1" --bootstrap-server localhost:9092 "${@:2}"
}

forward() {  # forward <target> <local>:<remote>: keep a port-forward up (pods restart) until this script exits
  local log="$LOG_DIR/port-forward-${2%%:*}.log"
  ( while true; do kubectl -n "$MON_NS" port-forward "$1" "$2" >>"$log" 2>&1 || true; sleep 1; done ) &
}

listening() {  # bash's /dev/tcp, so neither nc nor lsof is needed (often missing in devcontainers)
  (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null
}

wait_port() {
  for _ in $(seq 60); do listening "$1" && return 0; sleep 0.5; done
  echo "port-forward to localhost:$1 did not come up; its log:" >&2
  tail -5 "$LOG_DIR/port-forward-$1.log" >&2 || true
  exit 1
}

step() { echo "==> $*"; }

case "${1:-}" in
  run)
    trap 'echo "local.sh: failed at line $LINENO: $BASH_COMMAND" >&2' ERR
    for tool in kubectl curl python3; do
      command -v "$tool" >/dev/null || { echo "$tool is not installed (needed: kubectl curl python3)" >&2; exit 1; }
    done
    java_major=$(java -XshowSettings:properties -version 2>&1 | sed -n 's/^ *java.specification.version = //p' || true)
    if [ "${java_major:-0}" -lt 21 ] 2>/dev/null; then
      echo "Java 21+ not found (got '${java_major:-none}'): run ./deploy/local.sh setup" >&2; exit 1
    fi
    command -v mvn >/dev/null || { echo "Maven not found: run ./deploy/local.sh setup" >&2; exit 1; }
    step "kube context: $(kubectl config current-context)"
    kubectl -n "$MON_NS" get "deploy/$KAFKA_SVC" >/dev/null
    resolved=$(python3 -c "import socket,sys; print(socket.gethostbyname(sys.argv[1]))" "$KAFKA_HOST" 2>/dev/null || true)
    if [ "$resolved" != "127.0.0.1" ]; then
      echo "$KAFKA_HOST resolves to '${resolved:-nothing}', not 127.0.0.1. Run once:" >&2
      echo "  echo \"127.0.0.1 $KAFKA_HOST\" | sudo tee -a /etc/hosts" >&2
      exit 1
    fi
    for port in "$KAFKA_PORT" "$APP_PORT" "$PROM_LOCAL_PORT"; do
      if listening "$port"; then
        echo "localhost:$port is already in use (a port-forward left over from an earlier run?)" >&2; exit 1
      fi
    done
    # Captured, not piped into head: head closing the pipe early kills kubectl with SIGPIPE, and pipefail exits.
    topic=$(broker kafka-topics.sh --describe --topic "$INPUT_TOPIC")
    step "input: ${topic%%$'\n'*}"
    if [ -z "$PROM_PODS" ]; then
      PROM_PODS=$(kubectl -n "$MON_NS" get pods -l app.kubernetes.io/name=prometheus \
        -o jsonpath='{range .items[*]}{.metadata.name}{" "}{end}')
    fi
    [ -n "$PROM_PODS" ] || { echo "no Prometheus pods in $MON_NS; set PROM_PODS" >&2; exit 1; }

    mkdir -p "$LOG_DIR"
    trap 'trap - EXIT INT TERM; kill 0 2>/dev/null' EXIT INT TERM
    step "port-forward kafka -> localhost:$KAFKA_PORT, Prometheus ($PROM_PODS) -> localhost:$PROM_LOCAL_PORT+ (logs: $LOG_DIR)"
    forward "svc/$KAFKA_SVC" "$KAFKA_PORT:9092"
    urls=() i=0
    for pod in $PROM_PODS; do
      forward "pod/$pod" "$((PROM_LOCAL_PORT + i)):9090"
      urls+=("http://localhost:$((PROM_LOCAL_PORT + i))/api/v1/write")
      i=$((i + 1))
    done
    wait_port "$KAFKA_PORT"
    for u in "${urls[@]}"; do
      port=${u#http://localhost:}; port=${port%%/*}
      wait_port "$port"
      # An empty body: 400 means the remote-write receiver is on, 404 that it is off.
      code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$u" || true)
      [ "$code" = 404 ] && { echo "$u: remote-write receiver is not enabled (HTTP 404)" >&2; exit 1; }
    done
    REMOTE_WRITE_URLS=$(IFS=,; echo "${urls[*]}")
    export REMOTE_WRITE_URLS
    export KAFKA_BOOTSTRAP_SERVERS="$KAFKA_HOST:$KAFKA_PORT"

    step "building with Java $java_major, $(mvn -v | sed -n 1p) (the first build downloads the dependencies, 1-2 min)"
    mvn -q -DskipTests package
    step "group $KAFKA_APPLICATION_ID reads $INPUT_TOPIC ($INPUT_FORMAT), pushes instance=$POD_NAME to: $REMOTE_WRITE_URLS"
    step "app on localhost:$APP_PORT; top $TOP_IPS IPs of the last ${WINDOW_SIZE:-24h} pushed every ${PUSH_INTERVAL:-60s}; ./deploy/local.sh check in another terminal"
    java -jar target/ip-agg-streams-*.jar
    ;;
  setup)
    case "$(uname -s)" in Linux) os=linux ;; Darwin) os=mac ;; *) echo "unsupported OS" >&2; exit 1 ;; esac
    case "$(uname -m)" in x86_64|amd64) arch=x64 ;; aarch64|arm64) arch=aarch64 ;; *) echo "unsupported CPU" >&2; exit 1 ;; esac
    tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
    if [ -x "$JDK_DIR/bin/java" ]; then
      step "JDK already in $JDK_DIR"
    else
      step "downloading Temurin JDK 21 ($os/$arch) into $JDK_DIR"
      curl -fL --progress-bar -o "$tmp/jdk.tar.gz" \
        "https://api.adoptium.net/v3/binary/latest/21/ga/$os/$arch/jdk/hotspot/normal/eclipse"
      mkdir -p "$JDK_DIR"
      # Linux: jdk-21.x/bin/java; macOS: jdk-21.x/Contents/Home/bin/java
      [ "$os" = mac ] && strip=3 || strip=1
      tar -xzf "$tmp/jdk.tar.gz" -C "$JDK_DIR" --strip-components="$strip"
    fi
    "$JDK_DIR/bin/java" -version 2>&1 | sed -n 1p
    if [ -x "$MAVEN_DIR/bin/mvn" ]; then
      step "Maven already in $MAVEN_DIR"
    else
      step "downloading Maven $MAVEN_VERSION into $MAVEN_DIR"
      curl -fL --progress-bar -o "$tmp/maven.tar.gz" \
        "https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/$MAVEN_VERSION/apache-maven-$MAVEN_VERSION-bin.tar.gz"
      mkdir -p "$MAVEN_DIR"
      tar -xzf "$tmp/maven.tar.gz" -C "$MAVEN_DIR" --strip-components=1
    fi
    JAVA_HOME=$JDK_DIR "$MAVEN_DIR/bin/mvn" -v | sed -n 1p
    echo "local.sh uses both automatically"
    ;;
  check)
    curl -sf "localhost:$APP_PORT/actuator/health/liveness" || { echo "app is not running on :$APP_PORT" >&2; exit 1; }
    echo
    curl -s "localhost:$APP_PORT/actuator/prometheus" \
      | grep -E '^ipagg_(input_spans_total|input_messages_failed_total|pushes_total|remote_write_series_total|window_last_push_seconds|records_outside_window_total)' || true
    broker kafka-consumer-groups.sh --describe --group "$KAFKA_APPLICATION_ID" 2>/dev/null | grep -E "GROUP|$INPUT_TOPIC" || true
    curl -s "localhost:$APP_PORT/views/latest" | python3 -c '
import json, sys, datetime
body = sys.stdin.read()
if not body.strip():
    sys.exit("nothing pushed yet (the first push is ~5 s after the stores are ready)")
v = json.loads(body)
ts = lambda ms: datetime.datetime.fromtimestamp(ms / 1000, datetime.timezone.utc).strftime("%Y-%m-%d %H:%M")
print("%s to %s (UTC): %d requests, %d unique IPs; top IPs:" % (ts(v["fromMs"]), ts(v["toMs"]), v["totalRequests"], v["uniqueIps"]))
for r in v["topIps"]:
    print("  %10d  %s" % (r["count"], r["ip"]))
'
    ;;
  reset)
    if curl -s -o /dev/null "localhost:$APP_PORT/actuator/health"; then
      echo "stop ./deploy/local.sh run first" >&2; exit 1
    fi
    # only what exists: the group, and the internal topics of this and the daily version (ip-day-counts)
    if broker kafka-consumer-groups.sh --list | grep -qx "$KAFKA_APPLICATION_ID"; then
      broker kafka-consumer-groups.sh --delete --group "$KAFKA_APPLICATION_ID" || true
    fi
    for t in by-ip-repartition ip-bucket-counts-changelog ip-day-counts-changelog; do
      broker kafka-topics.sh --delete --if-exists --topic "$KAFKA_APPLICATION_ID-$t" || true
    done
    rm -rf "$KAFKA_STATE_DIR"
    ;;
  *)
    sed -n '2,14p' "$0" | sed 's/^# \{0,1\}//'
    exit 1
    ;;
esac
