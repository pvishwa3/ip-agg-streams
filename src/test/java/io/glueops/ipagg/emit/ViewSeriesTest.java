package io.glueops.ipagg.emit;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.google.protobuf.CodedInputStream;

import io.glueops.ipagg.remotewrite.RemoteWriteEncoder;
import io.glueops.ipagg.remotewrite.Series;
import io.glueops.ipagg.views.DayView;
import io.glueops.ipagg.views.DayView.IpCount;

class ViewSeriesTest {

    private static final long DAY1 = Instant.parse("2026-11-27T00:00:00Z").toEpochMilli();
    private static final long DAY2 = DAY1 + 86_400_000L;

    private final ViewSeries viewSeries = new ViewSeries(Map.of("job", "ip-agg-streams", "instance", "pod-0"));

    private static DayView day(long start, boolean complete, IpCount... top) {
        return new DayView(start, 100, 7, List.of(top), complete);
    }

    private static Map<String, String> labels(Series s) {
        Map<String, String> m = new LinkedHashMap<>();
        s.labels().forEach(l -> m.put(l.name(), l.value()));
        return m;
    }

    @Test
    void topIpsBecomeIpAndCountSeriesForTheDay() {
        List<Series> series = viewSeries.next(day(DAY1, false, new IpCount("11.0.0.1", 9)), 5_000);

        assertThat(series).hasSize(3).allMatch(s -> s.timestampMs() == 5_000);
        assertThat(series).anySatisfy(s -> {
            assertThat(labels(s)).containsExactly(
                    Map.entry("__name__", "ip_agg_day_top_ip_requests"), Map.entry("day", "2026-11-27"),
                    Map.entry("instance", "pod-0"), Map.entry("ip", "11.0.0.1"), Map.entry("job", "ip-agg-streams"));
            assertThat(s.value()).isEqualTo(9);
        });
        assertThat(series).anySatisfy(s -> {
            assertThat(labels(s)).containsEntry("__name__", "ip_agg_day_unique_ips").containsEntry("day", "2026-11-27")
                    .doesNotContainKey("ip");
            assertThat(s.value()).isEqualTo(7);
        });
    }

    @Test
    void anIpThatLeavesTodaysTopListGetsAStaleMarker() {
        viewSeries.next(day(DAY1, false, new IpCount("11.0.0.1", 9), new IpCount("11.0.0.2", 8)), 1_000);
        List<Series> next = viewSeries.next(day(DAY1, false, new IpCount("11.0.0.1", 12), new IpCount("11.0.0.3", 10)),
                61_000);

        List<Series> stale = next.stream().filter(s -> Series.isStale(s.value())).toList();
        assertThat(stale).singleElement().satisfies(s -> {
            assertThat(labels(s)).containsEntry("ip", "11.0.0.2").containsEntry("day", "2026-11-27");
            assertThat(s.timestampMs()).isEqualTo(61_000);
        });
    }

    @Test
    void daysAreTrackedSeparatelyAndTheFinalPushEndsADay() {
        viewSeries.next(day(DAY1, false, new IpCount("11.0.0.1", 9), new IpCount("11.0.0.2", 8)), 1_000);
        // after midnight: today's first push does not touch yesterday's series
        List<Series> today = viewSeries.next(day(DAY2, false, new IpCount("11.0.0.7", 1)), 2_000);
        assertThat(today).noneMatch(s -> Series.isStale(s.value()));

        // yesterday's final push: an IP that fell out of its top list is marked stale
        List<Series> fin = viewSeries.next(day(DAY1, true, new IpCount("11.0.0.1", 10), new IpCount("11.0.0.4", 9)),
                3_000);
        assertThat(fin.stream().filter(s -> Series.isStale(s.value())).map(s -> labels(s).get("ip")))
                .containsExactly("11.0.0.2");

        // a repeated final push (after a restart) starts from nothing: no stale markers
        List<Series> again = viewSeries.next(day(DAY1, true, new IpCount("11.0.0.1", 10)), 4_000);
        assertThat(again).noneMatch(s -> Series.isStale(s.value()));
    }

    @Test
    void encodesAValidWriteRequest() throws IOException {
        Series stale = new Series(Series.labels("m", Map.of("ip", "1.2.3.4")), Series.STALE_NAN, 42);
        byte[] bytes = RemoteWriteEncoder.encode(List.of(Series.of("up", Map.of("job", "x"), 1.5, 1000), stale));

        List<Decoded> decoded = decodeWriteRequest(bytes);

        assertThat(decoded).hasSize(2);
        assertThat(decoded.get(0).labels).containsExactly("__name__", "up", "job", "x");
        assertThat(decoded.get(0).value).isEqualTo(1.5);
        assertThat(decoded.get(0).ts).isEqualTo(1000);
        assertThat(decoded.get(1).labels).containsExactly("__name__", "m", "ip", "1.2.3.4");
        assertThat(Double.doubleToRawLongBits(decoded.get(1).value)).isEqualTo(0x7ff0000000000002L);
        assertThat(decoded.get(1).ts).isEqualTo(42);
    }

    private record Decoded(List<String> labels, double value, long ts) {
    }

    /** Minimal reader for the WriteRequest wire format, independent of the encoder. */
    private static List<Decoded> decodeWriteRequest(byte[] bytes) throws IOException {
        List<Decoded> out = new ArrayList<>();
        CodedInputStream in = CodedInputStream.newInstance(bytes);
        while (!in.isAtEnd()) {
            assertThat(in.readTag() >>> 3).isEqualTo(1);
            CodedInputStream ts = CodedInputStream.newInstance(in.readByteArray());
            List<String> labels = new ArrayList<>();
            double value = 0;
            long t = 0;
            while (!ts.isAtEnd()) {
                int field = ts.readTag() >>> 3;
                CodedInputStream sub = CodedInputStream.newInstance(ts.readByteArray());
                while (!sub.isAtEnd()) {
                    int tag = sub.readTag();
                    if (field == 1) {
                        labels.add(sub.readString());
                    } else if ((tag >>> 3) == 1) {
                        value = sub.readDouble();
                    } else {
                        t = sub.readInt64();
                    }
                }
            }
            out.add(new Decoded(labels, value, t));
        }
        return out;
    }
}
