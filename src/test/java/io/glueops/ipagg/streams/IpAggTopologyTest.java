package io.glueops.ipagg.streams;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.WindowStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import io.glueops.ipagg.Spans;
import io.glueops.ipagg.config.IpAggProperties;
import io.glueops.ipagg.parse.OtlpSpanParser;
import io.glueops.ipagg.views.WindowView;
import io.glueops.ipagg.views.WindowView.IpCount;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

class IpAggTopologyTest {

    /** 09:20 UTC: the 24h window starts at 09:00 the day before. */
    private static final Instant NOW = Instant.parse("2026-11-28T09:20:00Z");
    private static final Instant WINDOW_START = Instant.parse("2026-11-27T09:00:00Z");

    private final IpAggProperties props = new IpAggProperties("otlp-spans-ip", "otlp_proto", true,
            List.of("client.address", "http.client_ip", "net.peer.ip"), "test", 3,
            new IpAggProperties.Window(Duration.ofHours(24), Duration.ofHours(1), Duration.ofSeconds(60)),
            new IpAggProperties.RemoteWrite(List.of(), "ip-agg-streams", Duration.ofSeconds(1), 1, Map.of()));
    private final MutableClock clock = new MutableClock(NOW);
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private TopologyTestDriver driver;
    private TestInputTopic<byte[], byte[]> input;

    private void start() {
        StreamsBuilder builder = new StreamsBuilder();
        IpAggTopology.define(builder, props, new OtlpSpanParser(OtlpSpanParser.Format.OTLP_PROTO, true,
                props.ipAttributes(), registry), clock, registry);
        Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "ip-agg-test");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        driver = new TopologyTestDriver(builder.build(), config, NOW);
        input = driver.createInputTopic("otlp-spans-ip", new ByteArraySerializer(), new ByteArraySerializer());
    }

    @AfterEach
    void tearDown() {
        if (driver != null) {
            driver.close();
        }
    }

    private void send(Instant at, Spans batch) {
        input.pipeInput(null, batch.bytes(), at);
    }

    /** Moves the wall clock and lets the counter's punctuation run. */
    private void advance(Duration d) {
        clock.advance(d);
        driver.advanceWallClockTime(d);
    }

    /** What WindowEmitter reads: the totals store, ORDER BY count DESC LIMIT topIps. */
    private WindowView view() {
        KeyValueStore<String, Long> totals = driver.getKeyValueStore(IpAggTopology.TOTALS);
        WindowView.Builder b = new WindowView.Builder(props.topIps());
        try (KeyValueIterator<String, Long> it = totals.all()) {
            it.forEachRemaining(kv -> b.add(kv.key, kv.value));
        }
        return b.build(props.window().startAt(clock.millis()), clock.millis());
    }

    @Test
    void anIpNeverOnTopInAMinuteStillWinsTheWindow() {
        start();
        // 11.0.0.1: one burst of 50 requests. 11.0.0.2: 3 requests in each of the last 24 hours = 72.
        send(NOW.minus(Duration.ofHours(5)), Spans.batch().server("11.0.0.1", "GET", "/burst", 50));
        for (int h = 0; h < 24; h++) {
            send(NOW.minus(Duration.ofHours(h)), Spans.batch().server("11.0.0.2", "GET", "/scrape", 3));
        }
        send(NOW.minus(Duration.ofHours(12)), Spans.batch().server("11.0.0.3", "POST", "/login", 10)
                .server("11.0.0.4", "GET", "/", 1));

        WindowView v = view();
        assertThat(v.topIps()).containsExactly(
                new IpCount("11.0.0.2", 72), new IpCount("11.0.0.1", 50), new IpCount("11.0.0.3", 10));
        assertThat(v.uniqueIps()).isEqualTo(4);
        assertThat(v.totalRequests()).isEqualTo(133);
        assertThat(v.fromMs()).isEqualTo(WINDOW_START.toEpochMilli());
    }

    @Test
    void recordsOlderThanTheWindowAreDroppedAndFutureOnesCountNow() {
        start();
        send(WINDOW_START.minusSeconds(1), Spans.batch().server("11.0.0.9", "GET", "/", 99));
        send(WINDOW_START, Spans.batch().server("11.0.0.1", "GET", "/", 2));
        send(NOW.plus(Duration.ofHours(3)), Spans.batch().server("11.0.0.1", "GET", "/", 1));

        assertThat(view().topIps()).containsExactly(new IpCount("11.0.0.1", 3));
        assertThat(registry.get("ipagg.records.outside_window").counter().count()).isEqualTo(99);
        // the future record went into the current bucket, so it leaves with it, not 3 hours later
        WindowStore<String, Long> buckets = driver.getWindowStore(IpAggTopology.BUCKETS);
        assertThat(buckets.fetch("11.0.0.1", props.window().bucketOf(NOW.toEpochMilli()))).isEqualTo(1);
    }

    @Test
    void theWindowMovesOneBucketAtATime() {
        start();
        send(WINDOW_START.plusSeconds(60), Spans.batch().server("11.0.0.1", "GET", "/", 5)); // 09:01 yesterday
        send(WINDOW_START.plus(Duration.ofMinutes(70)), Spans.batch().server("11.0.0.1", "GET", "/", 7)); // 10:10
        send(WINDOW_START.plus(Duration.ofMinutes(70)), Spans.batch().server("11.0.0.2", "GET", "/", 4));
        send(NOW, Spans.batch().server("11.0.0.2", "GET", "/", 1));
        assertThat(view().topIps()).containsExactly(new IpCount("11.0.0.1", 12), new IpCount("11.0.0.2", 5));

        // 09:59: still the same hour, nothing leaves
        advance(Duration.ofMinutes(39));
        assertThat(view().topIps()).containsExactly(new IpCount("11.0.0.1", 12), new IpCount("11.0.0.2", 5));

        // 10:00: the 09:00 bucket of yesterday leaves, on the next punctuation even with no traffic
        advance(Duration.ofSeconds(60));
        assertThat(view().topIps()).containsExactly(new IpCount("11.0.0.1", 7), new IpCount("11.0.0.2", 5));

        // 11:00: the 10:00 bucket leaves; 11.0.0.1 had nothing newer and is gone
        advance(Duration.ofHours(1));
        WindowView v = view();
        assertThat(v.topIps()).containsExactly(new IpCount("11.0.0.2", 1));
        assertThat(v.uniqueIps()).isEqualTo(1);
    }

    @Test
    void totalsAreRebuiltFromTheBucketsWhenATaskStarts() {
        start();
        IpAggProperties.Window w = props.window();
        WindowStore<String, Long> buckets = driver.getWindowStore(IpAggTopology.BUCKETS);
        KeyValueStore<String, Long> totals = driver.getKeyValueStore(IpAggTopology.TOTALS);
        long start = WINDOW_START.toEpochMilli();
        buckets.put("11.0.0.1", 40L, start - 3_600_000); // left the window while the pod was down
        buckets.put("11.0.0.1", 3L, start);
        buckets.put("11.0.0.1", 4L, w.bucketOf(NOW.toEpochMilli()));
        buckets.put("11.0.0.2", 2L, start + 3_600_000);
        // what a crash in the middle of a subtraction, or an old copy on this pod's disk, could leave
        totals.put("11.0.0.1", 1000L);
        totals.put("11.0.0.7", 5L);

        assertThat(RollingCounter.rebuild(buckets, totals, w, NOW.toEpochMilli())).isEqualTo(start);

        Map<String, Long> rebuilt = new HashMap<>();
        try (KeyValueIterator<String, Long> it = totals.all()) {
            it.forEachRemaining(kv -> rebuilt.put(kv.key, kv.value));
        }
        assertThat(rebuilt).containsExactlyInAnyOrderEntriesOf(Map.of("11.0.0.1", 7L, "11.0.0.2", 2L));
    }

    static final class MutableClock extends Clock {
        private Instant now;

        MutableClock(Instant now) {
            this.now = now;
        }

        void advance(Duration d) {
            now = now.plus(d);
        }

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }
}
