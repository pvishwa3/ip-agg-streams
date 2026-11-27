package io.glueops.ipagg.parse;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class NormalizersTest {

    @Test
    void ipsAreValidatedAndNormalized() {
        assertThat(IpNormalizer.normalize(" 11.0.0.1 ")).isEqualTo("11.0.0.1");
        assertThat(IpNormalizer.normalize("11.0.0.1:52344")).isEqualTo("11.0.0.1");
        assertThat(IpNormalizer.normalize("203.0.113.9, 10.0.0.1")).isEqualTo("203.0.113.9");
        assertThat(IpNormalizer.normalize("2001:DB8::1")).isEqualTo("2001:db8::1");
        assertThat(IpNormalizer.normalize("[2001:db8::1]:443")).isEqualTo("2001:db8::1");
        assertThat(IpNormalizer.normalize("::ffff:10.1.2.3")).isEqualTo("::ffff:10.1.2.3");
        assertThat(IpNormalizer.normalize("256.1.1.1")).isNull();
        assertThat(IpNormalizer.normalize("example.com")).isNull();
        assertThat(IpNormalizer.normalize("")).isNull();
        assertThat(IpNormalizer.normalize("dead:beef")).isNull();
    }
}
