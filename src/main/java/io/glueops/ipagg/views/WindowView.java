package io.glueops.ipagg.views;

import java.util.Comparator;
import java.util.List;

/**
 * One pod's result for the rolling window: {@code SELECT ip, count(*) ... GROUP BY ip ORDER BY count DESC LIMIT n} over
 * its IPs, plus the window's distinct IPs and requests.
 *
 * @param fromMs start of the window (its oldest bucket)
 * @param toMs   when it was read
 */
public record WindowView(long fromMs, long toMs, long totalRequests, long uniqueIps, List<IpCount> topIps) {

    public record IpCount(String ip, long count) {
        /** Higher count first; equal counts by IP, so the order is stable. */
        public static final Comparator<IpCount> ORDER =
                Comparator.comparingLong(IpCount::count).thenComparing(IpCount::ip, Comparator.reverseOrder());
    }

    /** Builds a view in one pass over the window's (ip, count) rows, keeping only the top n in memory. */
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

        public WindowView build(long fromMs, long toMs) {
            return new WindowView(fromMs, toMs, total, unique, top.descending());
        }
    }
}
