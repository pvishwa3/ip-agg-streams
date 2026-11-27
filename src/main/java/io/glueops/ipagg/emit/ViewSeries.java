package io.glueops.ipagg.emit;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import io.glueops.ipagg.remotewrite.Series;
import io.glueops.ipagg.views.DayView;

/**
 * Turns a {@link DayView} into remote-write series, all labelled with the UTC day:
 * <pre>
 * ip_agg_day_top_ip_requests{day, ip}   requests of one of the day's top IPs (so far, or final)
 * ip_agg_day_unique_ips{day}            distinct IPs of the day
 * ip_agg_day_requests{day}              requests of the day
 * </pre>
 * Remembers which IPs it pushed for each day and sends a staleness marker for each one that dropped out of the top
 * list, so it disappears from {@code topk()} at once instead of showing its old count for Prometheus' 5-minute
 * lookback. Not thread-safe: one emitter thread calls it.
 */
public final class ViewSeries {

    public static final String TOP_IP = "ip_agg_day_top_ip_requests";
    public static final String UNIQUE_IPS = "ip_agg_day_unique_ips";
    public static final String REQUESTS = "ip_agg_day_requests";

    private final Map<String, String> common;
    private final Map<Long, Set<List<Series.Label>>> pushedByDay = new HashMap<>();

    /** @param common labels on every series: job, instance */
    public ViewSeries(Map<String, String> common) {
        this.common = Map.copyOf(common);
    }

    public List<Series> next(DayView v, long timestampMs) {
        Map<String, String> dayLabels = new HashMap<>(common);
        dayLabels.put("day", v.day());
        List<Series> out = new ArrayList<>();
        Set<List<Series.Label>> current = new HashSet<>();
        for (DayView.IpCount c : v.topIps()) {
            Map<String, String> labels = new HashMap<>(dayLabels);
            labels.put("ip", c.ip());
            List<Series.Label> set = Series.labels(TOP_IP, labels);
            current.add(set);
            out.add(new Series(set, c.count(), timestampMs));
        }
        out.add(Series.of(UNIQUE_IPS, dayLabels, v.uniqueIps(), timestampMs));
        out.add(Series.of(REQUESTS, dayLabels, v.totalRequests(), timestampMs));
        for (List<Series.Label> gone : pushedByDay.getOrDefault(v.dayStartMs(), Set.of())) {
            if (!current.contains(gone)) {
                out.add(new Series(gone, Series.STALE_NAN, timestampMs));
            }
        }
        if (v.complete()) {
            pushedByDay.remove(v.dayStartMs()); // final values: nothing more is pushed for this day
        } else {
            pushedByDay.put(v.dayStartMs(), current);
        }
        return out;
    }
}
