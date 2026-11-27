package io.glueops.ipagg.views;

import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Comparator;
import java.util.List;

/**
 * One pod's result for one UTC day: {@code SELECT ip, count(*) ... GROUP BY ip ORDER BY count DESC LIMIT n} over its
 * IPs, plus the day's distinct IPs and requests.
 *
 * @param complete false while the day is still running (counts so far), true once it is closed (final counts)
 */
public record DayView(long dayStartMs, long totalRequests, long uniqueIps, List<IpCount> topIps, boolean complete) {

    public record IpCount(String ip, long count) {
        /** Higher count first; equal counts by IP, so the order is stable. */
        public static final Comparator<IpCount> ORDER =
                Comparator.comparingLong(IpCount::count).thenComparing(IpCount::ip, Comparator.reverseOrder());
    }

    /** The day label value, e.g. 2026-11-27 (UTC). */
    public String day() {
        return dayOf(dayStartMs);
    }

    public static String dayOf(long dayStartMs) {
        return Instant.ofEpochMilli(dayStartMs).atZone(ZoneOffset.UTC).toLocalDate().toString();
    }

    /** Builds a view in one pass over the day's (ip, count) rows, keeping only the top n in memory. */
    public static final class Builder {
        private final TopN<IpCount> top;
        private long total;
        private long unique;

        public Builder(int n) {
            this.top = new TopN<>(n, IpCount.ORDER);
        }

        public void add(String ip, long count) {
            unique++;
            total += count;
            top.offer(new IpCount(ip, count));
        }

        public DayView build(long dayStartMs, boolean complete) {
            return new DayView(dayStartMs, total, unique, top.descending(), complete);
        }
    }
}
