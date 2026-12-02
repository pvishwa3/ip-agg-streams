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
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import io.glueops.ipagg.config.IpAggProperties;
import io.glueops.ipagg.remotewrite.RemoteWriteClient;
import io.glueops.ipagg.remotewrite.Series;
import io.glueops.ipagg.streams.IpAggTopology;
import io.glueops.ipagg.views.WindowView;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * Every {@code pushInterval}, pushes the rolling window's top IPs to Prometheus, read from this pod's totals store (all
 * its partitions, through interactive queries). Samples are stamped with the push time. When the store cannot be read
 * (rebalance, restore), the push is retried on the next check.
 */
@Component
public class WindowEmitter {

    private static final Logger log = LoggerFactory.getLogger(WindowEmitter.class);
    static final String HEARTBEAT = "ip_agg_last_push_timestamp_seconds";

    private final StreamsBuilderFactoryBean streams;
    private final IpAggProperties props;
    private final RemoteWriteClient client;
    private final Clock clock;
    private final MeterRegistry registry;
    private final Map<String, String> common;
    private final ViewSeries viewSeries;
    private final AtomicLong lastPushMs = new AtomicLong();
    private long lastAttemptMs = Long.MIN_VALUE;
    private volatile WindowView latest;

    public WindowEmitter(StreamsBuilderFactoryBean streams, IpAggProperties props, RemoteWriteClient client,
                         Clock clock, MeterRegistry registry) {
        this.streams = streams;
        this.props = props;
        this.client = client;
        this.clock = clock;
        this.registry = registry;
        this.common = Map.of("job", props.remoteWrite().job(), "instance", props.instance());
        this.viewSeries = new ViewSeries(common, props.window().label());
        Gauge.builder("ipagg.window.last_push", lastPushMs, v -> v.get() / 1000.0)
                .baseUnit("seconds").description("Unix time of the last push of the window's top IPs").register(registry);
    }

    /** The window's top IPs as last pushed by this pod. */
    public WindowView latest() {
        return latest;
    }

    @Scheduled(initialDelayString = "${ipagg.emit-check-interval-ms:5000}",
            fixedDelayString = "${ipagg.emit-check-interval-ms:5000}")
    public void tick() {
        long now = clock.millis();
        if (lastAttemptMs != Long.MIN_VALUE && now - lastAttemptMs < props.window().pushInterval().toMillis()) {
            return;
        }
        WindowView view = read(now);
        if (view == null) {
            return; // store not queryable now (rebalance/restore): retry on the next check
        }
        push(view, now);
        lastAttemptMs = now;
    }

    private WindowView read(long now) {
        KafkaStreams ks = streams.getKafkaStreams();
        if (ks == null || ks.state() != KafkaStreams.State.RUNNING) {
            return null;
        }
        WindowView.Builder builder = new WindowView.Builder(props.topIps());
        try {
            ReadOnlyKeyValueStore<String, Long> store = ks.store(
                    StoreQueryParameters.fromNameAndType(IpAggTopology.TOTALS, QueryableStoreTypes.keyValueStore()));
            try (KeyValueIterator<String, Long> it = store.all()) {
                while (it.hasNext()) {
                    KeyValue<String, Long> kv = it.next();
                    builder.add(kv.key, kv.value);
                }
            }
        } catch (InvalidStateStoreException e) {
            log.info("window store not queryable yet ({}), retrying", e.getMessage());
            return null;
        }
        return builder.build(props.window().startAt(now), now);
    }

    private void push(WindowView view, long now) {
        List<Series> series = new ArrayList<>(viewSeries.next(view, now));
        series.add(Series.of(HEARTBEAT, common, now / 1000.0, now));
        int accepted = client.push(series);
        int endpoints = props.remoteWrite().endpoints().size();
        String result = endpoints == 0 ? "no_endpoints" : accepted == endpoints ? "pushed"
                : accepted == 0 ? "push_failed" : "partially_pushed";
        Counter.builder("ipagg.pushes").tag("result", result)
                .description("Pushes of the window's top IPs, by outcome").register(registry).increment();
        latest = view;
        lastPushMs.set(now);
        log.info("window {} since {}: {} requests, {} unique IPs, top {} -> {}", props.window().label(),
                Instant.ofEpochMilli(view.fromMs()), view.totalRequests(), view.uniqueIps(),
                view.topIps().size(), result);
    }
}
