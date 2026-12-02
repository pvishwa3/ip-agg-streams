package io.glueops.ipagg.views;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;

import org.junit.jupiter.api.Test;

import io.glueops.ipagg.views.WindowView.IpCount;

class WindowViewTest {

    private static final long FROM = Instant.parse("2026-11-27T09:00:00Z").toEpochMilli();
    private static final long TO = FROM + 86_400_000L + 1_200_000L;

    @Test
    void isOrderByCountDescLimitN() {
        WindowView.Builder b = new WindowView.Builder(3);
        b.add("11.0.0.1", 5);
        b.add("11.0.0.2", 50);
        b.add("11.0.0.3", 7);
        b.add("11.0.0.4", 1);
        b.add("11.0.0.5", 30);

        WindowView v = b.build(FROM, TO);

        assertThat(v.topIps()).containsExactly(
                new IpCount("11.0.0.2", 50), new IpCount("11.0.0.5", 30), new IpCount("11.0.0.3", 7));
        assertThat(v.uniqueIps()).isEqualTo(5);
        assertThat(v.totalRequests()).isEqualTo(93);
        assertThat(v.fromMs()).isEqualTo(FROM);
        assertThat(v.toMs()).isEqualTo(TO);
    }

    @Test
    void tiesAreOrderedByIpSoTheListIsStable() {
        WindowView.Builder b = new WindowView.Builder(2);
        b.add("11.0.0.9", 4);
        b.add("11.0.0.1", 4);
        b.add("11.0.0.5", 4);

        assertThat(b.build(FROM, TO).topIps()).containsExactly(new IpCount("11.0.0.1", 4), new IpCount("11.0.0.5", 4));
    }

    @Test
    void anEmptyWindowHasNoTopIps() {
        WindowView v = new WindowView.Builder(10).build(FROM, TO);
        assertThat(v.topIps()).isEmpty();
        assertThat(v.uniqueIps()).isZero();
    }
}
