package io.glueops.ipagg.views;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;

import org.junit.jupiter.api.Test;

import io.glueops.ipagg.views.DayView.IpCount;

class DayViewTest {

    private static final long DAY = Instant.parse("2026-11-27T00:00:00Z").toEpochMilli();

    @Test
    void isOrderByCountDescLimitN() {
        DayView.Builder b = new DayView.Builder(3);
        b.add("11.0.0.1", 5);
        b.add("11.0.0.2", 50);
        b.add("11.0.0.3", 7);
        b.add("11.0.0.4", 1);
        b.add("11.0.0.5", 30);

        DayView v = b.build(DAY, false);

        assertThat(v.topIps()).containsExactly(
                new IpCount("11.0.0.2", 50), new IpCount("11.0.0.5", 30), new IpCount("11.0.0.3", 7));
        assertThat(v.uniqueIps()).isEqualTo(5);
        assertThat(v.totalRequests()).isEqualTo(93);
        assertThat(v.day()).isEqualTo("2026-11-27");
        assertThat(v.complete()).isFalse();
    }

    @Test
    void tiesAreOrderedByIpSoTheListIsStable() {
        DayView.Builder b = new DayView.Builder(2);
        b.add("11.0.0.9", 4);
        b.add("11.0.0.1", 4);
        b.add("11.0.0.5", 4);

        assertThat(b.build(DAY, true).topIps()).containsExactly(new IpCount("11.0.0.1", 4), new IpCount("11.0.0.5", 4));
    }

    @Test
    void anEmptyDayHasNoTopIps() {
        DayView v = new DayView.Builder(10).build(DAY, false);
        assertThat(v.topIps()).isEmpty();
        assertThat(v.uniqueIps()).isZero();
    }
}
