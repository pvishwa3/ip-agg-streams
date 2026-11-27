package io.glueops.ipagg.emit;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import io.glueops.ipagg.config.IpAggProperties;
import io.glueops.ipagg.remotewrite.RemoteWriteClient;
import io.glueops.ipagg.remotewrite.Series;
import io.glueops.ipagg.streams.IpAggTopology;
import io.glueops.ipagg.streams.StreamTimeTracker;
import io.glueops.ipagg.views.DayView;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * Pushes the day's top IPs to Prometheus, read from this pod's store (all its partitions, through interactive queries):
 * <ul>
 *   <li><b>today</b>: every {@code pushInterval}, the running counts of the current UTC day;</li>
 *   <li><b>final</b>: once per day, the previous day's final counts, when it is closed: every active partition's stream
 *   time has passed midnight + grace (no record can still be added), or at the latest {@code maxWait} after that by
 *   the wall clock, so an idle or stuck partition cannot block it.</li>
 * </ul>
 * Samples are stamped with the push time. A day whose store cannot be read yet (rebalance, restore) is retried on the
 * next check.
 */
@Component
public class DayEmitter {

    private static final Logger log = LoggerFactory.getLogger(DayEmitter.class);
    static final String HEARTBEAT = "ip_agg_last_push_timestamp_seconds";

    private final StreamsBuilderFactoryBean streams;
    private final IpAggProperties props;
    private final StreamTimeTracker tracker;
    private final RemoteWriteClient client;
    private final Clock clock;
    private final MeterRegistry registry;
    private final Map<String, String> common;
    private final ViewSeries viewSeries;
    private final AtomicLong lastPushMs = new AtomicLong();
    private final AtomicLong lastFinalDelayMs = new AtomicLong();
    private long nextDayToFinalize = Long.MIN_VALUE;
    private long lastTodayPushMs = Long.MIN_VALUE;
    private volatile DayView latest;

    public DayEmitter(StreamsBuilderFactoryBean streams, IpAggProperties props, StreamTimeTracker tracker,
                      RemoteWriteClient client, Clock clock, MeterRegistry registry) {
        this.streams = streams;
        this.props = props;
        this.tracker = tracker;
        this.client = client;
        this.clock = clock;
        this.registry = registry;
        this.common = Map.of("job", props.remoteWrite().job(), "instance", props.instance());
        this.viewSeries = new ViewSeries(common);
        Gauge.builder("ipagg.day.last_push", lastPushMs, v -> v.get() / 1000.0)
                .baseUnit("seconds").description("Unix time of the last push of today's top IPs").register(registry);
        Gauge.builder("ipagg.day.final_delay", lastFinalDelayMs, v -> v.get() / 1000.0)
                .baseUnit("seconds").description("How long after midnight the last day was finalized")
                .register(registry);
    }

    /** Today's top IPs as last pushed by this pod. */
    public DayView latest() {
        return latest;
    }

    @Scheduled(initialDelayString = "${ipagg.emit-check-interval-ms:5000}",
            fixedDelayString = "${ipagg.emit-check-interval-ms:5000}")
    public void tick() {
        long now = clock.millis();
        long dayMs = IpAggProperties.DAY.toMillis();
        long today = Math.floorDiv(now, dayMs) * dayMs;
        IpAggProperties.Day cfg = props.day();
        long grace = cfg.grace().toMillis();
        long maxWait = cfg.maxWait().toMillis();
        if (nextDayToFinalize == Long.MIN_VALUE) {
            // After a restart yesterday may not have been finalized. If it was, the same final values are pushed
            // again, which changes nothing in a query.
            nextDayToFinalize = today - dayMs;
        }

        long watermark = tracker.watermark(now, maxWait + 2 * cfg.pushInterval().toMillis());
        while (nextDayToFinalize < today) {
            long end = nextDayToFinalize + dayMs;
            String trigger = trigger(end, grace, maxWait, now, watermark);
            if (trigger == null) {
                break;
            }
            if (now - end > cfg.retention().toMillis() - dayMs) {
                count("final", "expired");
                log.warn("day {} is past the store retention, not finalized", DayView.dayOf(nextDayToFinalize));
                nextDayToFinalize += dayMs;
                continue;
            }
            DayView day = read(nextDayToFinalize, true);
            if (day == null) {
                return; // store not queryable now (rebalance/restore): retry on the next check
            }
            push(day, now, "final", trigger);
            lastFinalDelayMs.set(now - end);
            nextDayToFinalize += dayMs;
        }

        if (lastTodayPushMs == Long.MIN_VALUE || now - lastTodayPushMs >= cfg.pushInterval().toMillis()) {
            DayView day = read(today, false);
            if (day == null) {
                return;
            }
            push(day, now, "today", null);
            lastTodayPushMs = now;
        }
    }

    /** Why the day ending at {@code end} can be finalized now, or null if it cannot yet. */
    public static String trigger(long end, long grace, long maxWait, long now, long watermark) {
        if (watermark != Long.MIN_VALUE && watermark >= end + grace) {
            return "stream_time";
        }
        return now >= end + grace + maxWait ? "max_wait" : null;
    }

    private DayView read(long dayStart, boolean complete) {
        KafkaStreams ks = streams.getKafkaStreams();
        if (ks == null || ks.state() != KafkaStreams.State.RUNNING) {
            return null;
        }
        DayView.Builder builder = new DayView.Builder(props.topIps());
        try {
            ReadOnlyWindowStore<String, Long> store = ks.store(
                    StoreQueryParameters.fromNameAndType(IpAggTopology.STORE, QueryableStoreTypes.windowStore()));
            Instant at = Instant.ofEpochMilli(dayStart);
            try (KeyValueIterator<Windowed<String>, Long> it = store.fetchAll(at, at)) {
                while (it.hasNext()) {
                    KeyValue<Windowed<String>, Long> kv = it.next();
                    builder.add(kv.key.key(), kv.value);
                }
            }
        } catch (InvalidStateStoreException e) {
            log.info("day store not queryable yet ({}), retrying", e.getMessage());
            return null;
        }
        return builder.build(dayStart, complete);
    }

    private void push(DayView day, long now, String kind, String trigger) {
        List<Series> series = new ArrayList<>(viewSeries.next(day, now));
        if (!day.complete()) {
            series.add(Series.of(HEARTBEAT, common, now / 1000.0, now));
        }
        int accepted = client.push(series);
        int endpoints = props.remoteWrite().endpoints().size();
        String result = endpoints == 0 ? "no_endpoints" : accepted == endpoints ? "pushed"
                : accepted == 0 ? "push_failed" : "partially_pushed";
        count(kind, result);
        if (!day.complete()) {
            latest = day;
            lastPushMs.set(now);
        }
        log.info("day {} {}{}: {} requests, {} unique IPs, top {} -> {}", day.day(), kind,
                trigger == null ? "" : " (" + trigger + ")", day.totalRequests(), day.uniqueIps(),
                day.topIps().size(), result);
    }

    private void count(String kind, String result) {
        Counter.builder("ipagg.pushes").tag("kind", kind).tag("result", result)
                .description("Pushes of the day's top IPs, by kind (today, final) and outcome").register(registry)
                .increment();
    }
}
