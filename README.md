# ip-agg-streams

The busiest client IPs of each UTC day, counted from the spans, with only the top 10 pushed to Prometheus:

```sql
SELECT ip, count(*) FROM requests WHERE day = today GROUP BY ip ORDER BY count(*) DESC LIMIT 10
```

```
apps ─OTLP─▶ otel-collector ─┬─▶ Tempo (unchanged)
                             └─ traces/ip_agg: SERVER spans, client IP attribute only ─▶ kafka/ip_agg ─▶ topic otlp-spans-ip
                                                   │
                       ip-agg-streams (Kafka Streams, StatefulSet)
                         parse SERVER spans → (ip, count) per message; nothing else of the span is kept
                         repartition by IP → 1-day tumbling window, UTC (RocksDB, changelog in Kafka)
                         every minute: today's top 10 so far → remote write ─▶ both Prometheus replicas ─▶ Grafana
                         after midnight: yesterday's final top 10
```

Every IP of the day is counted in the app's state, so an IP that is never the busiest in any single minute but busy
all day is still ranked correctly. Prometheus only gets the top list: `TOP_IPS + 2` series per pod and day (12 with
the default), the same at 1k or 10M distinct IPs.

## Pushed metrics (remote write)

| Metric | Labels | Meaning |
|---|---|---|
| `ip_agg_day_top_ip_requests` | `day`, `ip` | requests of one of the day's top `TOP_IPS` IPs: so far today, final for past days |
| `ip_agg_day_unique_ips` | `day` | distinct IPs of the day (exact) |
| `ip_agg_day_requests` | `day` | requests of the day |
| `ip_agg_last_push_timestamp_seconds` | | heartbeat (Prometheus has no `up` for pushed data) |

All carry `job="ip-agg-streams"` and `instance=<pod>`. `day` is the UTC date, e.g. `2026-11-27`. Samples are stamped
with the push time, every `PUSH_INTERVAL` (60s). An IP that drops out of today's top list gets a staleness marker, so
it leaves `topk()` at once.

Health metrics are scraped (ServiceMonitor, `/actuator/prometheus`), prefixed `ipagg_` plus Kafka Streams' own:
`ipagg_input_spans_total{result}`, `ipagg_input_messages_failed_total`, `ipagg_pushes_total{kind,result}`
(`kind` = `today` or `final`), `ipagg_remote_write_series_total{result}`, `ipagg_day_final_delay_seconds`,
`kafka_consumer_fetch_manager_records_lag_max`.

### Queries

```promql
# top 10 IPs of a day (today so far, or a past day's final list)
topk(10, max by (ip) (last_over_time(ip_agg_day_top_ip_requests{day="2026-11-27"}[2d])))

# distinct IPs and requests of a day
sum(last_over_time(ip_agg_day_unique_ips{day="2026-11-27"}[2d]))
sum(last_over_time(ip_agg_day_requests{day="2026-11-27"}[2d]))
```

- `last_over_time`: a past day's series stop after its final push, so a plain instant query finds nothing 5 minutes
  later. Make the range reach back to that day.
- An IP that left today's top list keeps its last pushed value inside `last_over_time`, but that value is below the
  current top 10 (it was overtaken), so `topk()` still returns the right list.
- `max by (ip)`, not `sum by (ip)`: each IP lives on one pod, but right after a rebalance two pods can report the same
  IP.

## Why the top 10 is exact

The repartition step is keyed by IP, so every request of an IP is counted on the same partition and pod, and that pod
has the IP's complete count for the day. Each pod's top 10 over its own IPs is therefore exact for them, the global top
10 is always inside the union of the pods' top 10s, and `topk()` across pods gives the exact answer.

## When it pushes

- **Today:** every `PUSH_INTERVAL` (60s), the running top list of the current UTC day.
- **Yesterday, final:** once all active partitions' stream time has passed midnight + `DAY_GRACE` (1m), or at the latest
  `DAY_MAX_WAIT` (5m) later by the wall clock (idle/lagging partition). Records stamped before midnight that arrive
  after the grace period are dropped.
- **After a restart:** the store is restored from its changelog, then today is pushed again and yesterday's final list
  is pushed once more (same values).

## Deploy (GlueOps cluster)

1. Build and push the image: `docker build -t <registry>/ip-agg-streams:0.2.0 . && docker push <registry>/ip-agg-streams:0.2.0`
2. Start the app (creates `otlp-spans-ip` with 6 partitions on the Tempo broker in an init container):
   `IMAGE=<registry>/ip-agg-streams:0.2.0 ./deploy/run.sh apply`
3. Turn on the span copy in `otel-collector-helm-chart`: `collector.ipAggKafka.enabled: true`. The copy runs in its own
   pipeline that drops everything but SERVER spans and their client IP (`collector.ipAggKafka.keepAttributes`):
   `http.target`, `http.route`, `http.method`, every other attribute, the span name, events and resource attributes
   never reach Kafka. Tempo still gets the full spans.
4. Import `deploy/grafana-dashboard.json` into Grafana (pick the day, see its top 10, unique IPs and requests).
5. Load + check (in `../ip-loadtest`): `IP_MODE=heavy DISTINCT_IPS=1000000 ./run.sh start`, wait 2–3 minutes,
   `./run.sh streams` → expects the 10 heavy IPs as today's top 10, in order.

`./deploy/run.sh status` shows pods, the last push per pod and the consumer lag; `./deploy/run.sh views` today's top
list as JSON straight from a pod. Coming from the per-minute version: `./deploy/run.sh delete && ./deploy/run.sh reset`
first.

Settings (env, see `deploy/run.sh` and `application.yaml`): `TOP_IPS` (10), `PUSH_INTERVAL` (60s), `DAY_GRACE`,
`DAY_MAX_WAIT`, `REPLICAS`, `STREAM_THREADS`, `PARTITIONS`, `IP_ATTRIBUTES`, `INPUT_FORMAT` (`otlp_proto`/`otlp_json`,
must match the collector's `encoding`; `tempo` for Tempo's own `tempo-traces` topic).

## Run locally against the cluster (nothing deployed)

`deploy/local.sh` runs the app on your machine. It reads Tempo's own `tempo-traces` topic through a port-forward, so the
collector change isn't needed, and remote-writes to both Prometheus replicas through port-forwards. Grafana shows the
data under `instance="local-<you>"`.

```sh
# once: the broker advertises its in-cluster name, point it at the port-forward
echo "127.0.0.1 glueops-core-tempo-kafka.glueops-core-monitoring.svc.cluster.local" | sudo tee -a /etc/hosts

./deploy/local.sh setup    # only if Java 21+ is missing: JDK 21 into ~/.local/jdk-21 and Maven 3.9 → ~/.local/maven
./deploy/local.sh run      # needs kubectl on the GlueOps context, curl, python3; Ctrl-C stops app + port-forwards
./deploy/local.sh check    # 2nd terminal: span counters, consumer lag, today's top IPs so far
./deploy/local.sh reset    # afterwards: drop the consumer group (ip-agg-local-<you>), its 2 internal topics, local state
```

Run `reset` once before the first run of this daily version if you ran the earlier per-minute version: its
repartition topic can still hold records keyed `ip␟method␟route`, which would be counted as if they were IPs.

- **Tempo is not touched.** The app reads with its own consumer group from the latest offset. Tempo's block-builders
  and live-stores keep their own offsets.
- **`INPUT_FORMAT=tempo`** decodes Tempo 3's record format: `tempopb.PushBytesRequest`, where field 2 holds one marshalled
  `tempopb.Trace` per entry, wire-compatible with OTLP `TracesData` (`grafana/tempo` `pkg/ingest/encoding.go`,
  `modules/distributor`). It is Tempo's internal format, not a public contract. If a Tempo upgrade changes it,
  `ipagg_input_messages_failed_total` rises. Use `otlp-spans-ip` for anything beyond the test.
- **Check the counters first.** `ipagg_input_spans_total{result="counted"}` must grow. If only `skipped_no_ip` grows,
  the spans reaching Tempo carry no `client.address` / `http.client_ip` / `net.peer.ip`.
- **Bandwidth.** All of the cluster's trace volume crosses the port-forward to your machine. That's fine for the load
  test, but not for a busy cluster.
- The scraped health panels of the dashboard stay empty, because there's no ServiceMonitor for a local process. Use
  `check` or `localhost:18090/actuator/prometheus` instead. `../ip-loadtest/run.sh streams` checks today's top 10 in
  Prometheus.

## Build and test

```sh
mvn test        # parser, IP normalizer, day view, remote-write encoding, staleness, topology (TopologyTestDriver)
mvn package     # target/ip-agg-streams-0.1.0-SNAPSHOT.jar
```

## Limits of the POC

- **Days are UTC.** Kafka Streams aligns tumbling windows to the epoch, so a day runs 00:00Z–24:00Z.
- **State is one key per distinct IP per day**, kept about 1 day + 1 hour: ~1M keys (~100 MB of RocksDB across the pods)
  at 1M IPs a day. Each push scans the current day's keys of the pod and keeps only the top `TOP_IPS` in memory.
- **A restart restores the day from the changelog** before pushing again; at 1M keys that is a few tens of seconds.
- **Only the top list reaches Prometheus.** The count of an IP outside the top 10 is in the app's state, not in
  Prometheus; search Tempo or Loki for a specific IP.
- **Record time** is the Kafka record timestamp (when the collector or Tempo wrote the batch), not the span's own time.
- **Shared broker.** By default the topics live on Tempo's single broker (emptyDir). A broker restart loses the
  unconsumed spans, the app's changelog (today's counts) and the input topic. If Kafka Streams then fails, the
  `kafkaStreams` liveness check goes DOWN and the pod restarts. Use a dedicated, replicated Kafka beyond the POC.
- **At-least-once.** A crash between processing and commit can count a batch twice.
