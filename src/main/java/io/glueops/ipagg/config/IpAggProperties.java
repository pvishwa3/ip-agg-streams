package io.glueops.ipagg.config;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * @param inputTopic      topic with the spans (otlp-spans-ip from the collector, or Tempo's tempo-traces)
 * @param inputFormat     otlp_proto, otlp_json (the kafka exporter's traces.encoding) or tempo
 * @param serverSpansOnly count only SERVER spans, so a request traced by both client and server is counted once
 * @param ipAttributes    span attributes holding the client IP, in priority order
 * @param instance        value of the instance label on pushed series (the pod name)
 * @param topIps          IPs pushed: the window's busiest, like ORDER BY count DESC LIMIT topIps
 */
@ConfigurationProperties("ipagg")
public record IpAggProperties(
        @DefaultValue("otlp-spans-ip") String inputTopic,
        @DefaultValue("otlp_proto") String inputFormat,
        @DefaultValue("true") boolean serverSpansOnly,
        @DefaultValue({"client.address", "http.client_ip", "net.peer.ip"}) List<String> ipAttributes,
        @DefaultValue("local") String instance,
        @DefaultValue("10") int topIps,
        @DefaultValue Window window,
        @DefaultValue RemoteWrite remoteWrite) {

    /**
     * A rolling window that moves one bucket at a time. Requests are counted per IP and bucket (buckets are aligned to
     * the epoch, so hourly buckets start on the full UTC hour); the window is the current bucket plus the {@code size}
     * before it. With the defaults, at 09:20 it counts from 09:00 the day before: between 24h and 25h of requests.
     *
     * @param size         length of the window, a whole number of buckets
     * @param bucket       step of the window; smaller is more precise but keeps more state (one key per IP per bucket
     *                     the IP was seen in)
     * @param pushInterval how often the window's top list is pushed
     */
    public record Window(
            @DefaultValue("24h") Duration size,
            @DefaultValue("1h") Duration bucket,
            @DefaultValue("60s") Duration pushInterval) {

        public Window {
            if (bucket.toMillis() <= 0 || size.toMillis() <= 0 || size.toMillis() % bucket.toMillis() != 0) {
                throw new IllegalArgumentException(
                        "ipagg.window.size (" + size + ") must be a positive multiple of ipagg.window.bucket (" + bucket + ")");
            }
        }

        /** Start of the bucket holding {@code timestampMs}. */
        public long bucketOf(long timestampMs) {
            long b = bucket.toMillis();
            return Math.floorDiv(timestampMs, b) * b;
        }

        /** Start of the window at wall-clock time {@code nowMs}: its oldest bucket. */
        public long startAt(long nowMs) {
            return bucketOf(nowMs) - size.toMillis();
        }

        /** How long a bucket's counts are kept: the window plus slack, so a bucket is never dropped before it leaves. */
        public Duration retention() {
            return size.plus(bucket.multipliedBy(2));
        }

        /** Value of the window label, e.g. 24h. */
        public String label() {
            long s = size.toSeconds();
            return s % 3600 == 0 ? s / 3600 + "h" : s % 60 == 0 ? s / 60 + "m" : s + "s";
        }
    }

    /**
     * @param urls        remote-write endpoints; every series goes to each one (one per Prometheus replica)
     * @param job         value of the job label on pushed series
     * @param maxAttempts tries per endpoint for retryable failures (5xx, 429, I/O errors)
     * @param headers     extra HTTP headers, e.g. Authorization or X-Scope-OrgID
     */
    public record RemoteWrite(
            @DefaultValue List<String> urls,
            @DefaultValue("ip-agg-streams") String job,
            @DefaultValue("10s") Duration timeout,
            @DefaultValue("3") int maxAttempts,
            @DefaultValue Map<String, String> headers) {

        public List<String> endpoints() {
            return urls == null ? List.of() : urls.stream().map(String::trim).filter(u -> !u.isEmpty()).toList();
        }
    }
}
