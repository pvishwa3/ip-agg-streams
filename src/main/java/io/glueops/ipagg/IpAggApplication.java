package io.glueops.ipagg;

import java.time.Clock;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Counts requests per client IP from OTLP spans on a Kafka topic over a rolling window (default 24h), and pushes the
 * window's top IPs to Prometheus remote write every minute. Prometheus never sees one series per IP.
 */
@SpringBootApplication
@EnableKafkaStreams
@EnableScheduling
@ConfigurationPropertiesScan
public class IpAggApplication {

    public static void main(String[] args) {
        SpringApplication.run(IpAggApplication.class, args);
    }

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }
}
