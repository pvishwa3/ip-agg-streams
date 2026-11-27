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
 * @param topIps          IPs pushed per day: the day's busiest, like ORDER BY count DESC LIMIT topIps
 */
@ConfigurationProperties("ipagg")
public record IpAggProperties(
        @DefaultValue("otlp-spans-ip") String inputTopic,
        @DefaultValue("otlp_proto") String inputFormat,
        @DefaultValue("true") boolean serverSpansOnly,
        @DefaultValue({"client.address", "http.client_ip", "net.peer.ip"}) List<String> ipAttributes,
        @DefaultValue("local") String instance,
        @DefaultValue("10") int topIps,
        @DefaultValue Day day,
        @DefaultValue RemoteWrite remoteWrite) {

    /** Counts are per UTC calendar day: Kafka Streams aligns tumbling windows to the epoch, so 00:00Z to 24:00Z. */
    public static final Duration DAY = Duration.ofDays(1);

    /**
     * @param pushInterval   how often today's running top list is pushed
     * @param grace          how long after midnight late records are still counted into the previous day
     * @param maxWait        the previous day is finalized at the latest this long after midnight + grace, even when
     *                       some partition's stream time has not passed it (idle or lagging partition)
     * @param extraRetention how long a finished day stays readable in the store, to finalize it after a restart
     */
    public record Day(
            @DefaultValue("60s") Duration pushInterval,
            @DefaultValue("1m") Duration grace,
            @DefaultValue("5m") Duration maxWait,
            @DefaultValue("1h") Duration extraRetention) {

        public Duration retention() {
            return DAY.plus(grace).plus(maxWait).plus(extraRetention);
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
