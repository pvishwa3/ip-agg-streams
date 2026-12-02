package io.glueops.ipagg.emit;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import io.glueops.ipagg.remotewrite.Series;
import io.glueops.ipagg.views.WindowView;

/**
 * Turns a {@link WindowView} into remote-write series, all labelled with the window length:
 * <pre>
 * ip_agg_top_ip_requests{window, ip}   requests in the window of one of its top IPs
 * ip_agg_unique_ips{window}            distinct IPs in the window
 * ip_agg_requests{window}              requests in the window
 * </pre>
 * Remembers which IPs it pushed last time and sends a staleness marker for each one that dropped out of the top list,
 * so it disappears from {@code topk()} at once instead of showing its old count for Prometheus' 5-minute lookback.
 * Not thread-safe: one emitter thread calls it.
 */
public final class ViewSeries {

    public static final String TOP_IP = "ip_agg_top_ip_requests";
    public static final String UNIQUE_IPS = "ip_agg_unique_ips";
    public static final String REQUESTS = "ip_agg_requests";

    private final Map<String, String> windowLabels;
    private Set<List<Series.Label>> pushed = Set.of();

    /**
     * @param common labels on every series: job, instance
     * @param window value of the window label, e.g. 24h
     */
    public ViewSeries(Map<String, String> common, String window) {
        Map<String, String> labels = new HashMap<>(common);
        labels.put("window", window);
        this.windowLabels = Map.copyOf(labels);
    }

    public List<Series> next(WindowView v, long timestampMs) {
        List<Series> out = new ArrayList<>();
        Set<List<Series.Label>> current = new HashSet<>();
        for (WindowView.IpCount c : v.topIps()) {
            Map<String, String> labels = new HashMap<>(windowLabels);
            labels.put("ip", c.ip());
            List<Series.Label> set = Series.labels(TOP_IP, labels);
            current.add(set);
            out.add(new Series(set, c.count(), timestampMs));
        }
        out.add(Series.of(UNIQUE_IPS, windowLabels, v.uniqueIps(), timestampMs));
        out.add(Series.of(REQUESTS, windowLabels, v.totalRequests(), timestampMs));
        for (List<Series.Label> gone : pushed) {
            if (!current.contains(gone)) {
                out.add(new Series(gone, Series.STALE_NAN, timestampMs));
            }
        }
        pushed = current;
        return out;
    }
}
