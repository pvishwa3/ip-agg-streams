package io.glueops.ipagg.streams;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.WindowStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.glueops.ipagg.Spans;
import io.glueops.ipagg.config.IpAggProperties;
import io.glueops.ipagg.emit.DayEmitter;
import io.glueops.ipagg.parse.OtlpSpanParser;
import io.glueops.ipagg.views.DayView;
import io.glueops.ipagg.views.DayView.IpCount;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

class IpAggTopologyTest {

    private static final Instant DAY1 = Instant.parse("2026-11-27T00:00:00Z");
    private static final Instant DAY2 = DAY1.plus(Duration.ofDays(1));

    private final IpAggProperties props = new IpAggProperties("otlp-spans-ip", "otlp_proto", true,
            List.of("client.address", "http.client_ip", "net.peer.ip"), "test", 3,
            new IpAggProperties.Day(Duration.ofSeconds(60), Duration.ofMinutes(1), Duration.ofMinutes(5),
                    Duration.ofHours(1)),
            new IpAggProperties.RemoteWrite(List.of(), "ip-agg-streams", Duration.ofSeconds(1), 1, Map.of()));
    private final StreamTimeTracker tracker = new StreamTimeTracker();
    private TopologyTestDriver driver;
    private TestInputTopic<byte[], byte[]> input;

    @BeforeEach
    void setUp() {
        StreamsBuilder builder = new StreamsBuilder();
        IpAggTopology.define(builder, props, new OtlpSpanParser(OtlpSpanParser.Format.OTLP_PROTO, true,
                props.ipAttributes(), new SimpleMeterRegistry()), tracker);
        Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "ip-agg-test");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        driver = new TopologyTestDriver(builder.build(), config);
        input = driver.createInputTopic("otlp-spans-ip", new ByteArraySerializer(), new ByteArraySerializer());
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    /** What DayEmitter reads: the day's (ip, count) rows of the store, ORDER BY count DESC LIMIT topIps. */
    private DayView dayOf(Instant dayStart) {
        WindowStore<String, Long> store = driver.getWindowStore(IpAggTopology.STORE);
        DayView.Builder b = new DayView.Builder(props.topIps());
        try (KeyValueIterator<Windowed<String>, Long> it = store.fetchAll(dayStart, dayStart)) {
            while (it.hasNext()) {
                KeyValue<Windowed<String>, Long> kv = it.next();
                b.add(kv.key.key(), kv.value);
            }
        }
        return b.build(dayStart.toEpochMilli(), false);
    }

    private void send(Instant at, Spans batch) {
        input.pipeInput(null, batch.bytes(), at);
    }

    @Test
    void anIpNeverOnTopInAMinuteStillWinsTheDay() {
        // 11.0.0.1: one burst of 50 requests. 11.0.0.2: 3 requests in each of 24 hours = 72. Per-minute top lists
        // would rank 11.0.0.1 first; the day counts every request.
        send(DAY1.plus(Duration.ofHours(1)), Spans.batch().server("11.0.0.1", "GET", "/burst", 50));
        for (int h = 0; h < 24; h++) {
            send(DAY1.plus(Duration.ofHours(h)).plusSeconds(30), Spans.batch().server("11.0.0.2", "GET", "/scrape", 3));
        }
        send(DAY1.plus(Duration.ofHours(12)), Spans.batch().server("11.0.0.3", "POST", "/login", 10)
                .server("11.0.0.4", "GET", "/", 1));

        DayView day = dayOf(DAY1);
        assertThat(day.topIps()).containsExactly(
                new IpCount("11.0.0.2", 72), new IpCount("11.0.0.1", 50), new IpCount("11.0.0.3", 10));
        assertThat(day.uniqueIps()).isEqualTo(4);
        assertThat(day.totalRequests()).isEqualTo(133);
    }

    @Test
    void daysAreUtcCalendarDaysWithGraceAfterMidnight() {
        send(DAY1.plus(Duration.ofHours(23)), Spans.batch().server("11.0.0.1", "GET", "/", 5));
        send(DAY2.plusSeconds(10), Spans.batch().server("11.0.0.1", "GET", "/", 2));
        // late for day 1 but inside the 1-minute grace: still counted into day 1
        send(DAY2.minusSeconds(5), Spans.batch().server("11.0.0.1", "GET", "/", 1));
        // after midnight + grace: a late day-1 record is dropped
        send(DAY2.plusSeconds(90), Spans.batch().server("11.0.0.2", "GET", "/", 1));
        send(DAY2.minusSeconds(30), Spans.batch().server("11.0.0.9", "GET", "/", 99));

        assertThat(dayOf(DAY1).topIps()).containsExactly(new IpCount("11.0.0.1", 6));
        assertThat(dayOf(DAY2).topIps()).containsExactly(new IpCount("11.0.0.1", 2), new IpCount("11.0.0.2", 1));
    }

    @Test
    void streamTimeDecidesWhenADayIsFinal() {
        long end = DAY2.toEpochMilli();
        long grace = 60_000, maxWait = 300_000;
        send(DAY2.plusSeconds(59), Spans.batch().server("11.0.0.1", "GET", "/", 1));
        assertThat(DayEmitter.trigger(end, grace, maxWait, end + 59_000,
                tracker.watermark(System.currentTimeMillis(), 600_000))).isNull();

        send(DAY2.plusSeconds(60), Spans.batch().server("11.0.0.1", "GET", "/", 1));
        assertThat(DayEmitter.trigger(end, grace, maxWait, end + 60_000,
                tracker.watermark(System.currentTimeMillis(), 600_000))).isEqualTo("stream_time");
        assertThat(DayEmitter.trigger(end, grace, maxWait, end + 360_000, Long.MIN_VALUE)).isEqualTo("max_wait");
    }
}
