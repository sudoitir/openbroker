package io.github.sudoitir.openbroker.artemis.internal;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.MetricKeys;
import io.github.sudoitir.openbroker.model.MetricValue;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class NodeLoadTest {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    private static Attributes read(String json) {
        Attributes.Builder attributes = Attributes.builder();
        NodeLoad.put(attributes, JSON.readTree(json));
        return attributes.build();
    }

    @Test
    void mapsEveryAttributeTheBrokerReports() {
        Attributes load = read("""
                {"AddressMemoryUsage": 1048576, "GlobalMaxSize": 536870912, "DiskStoreUsage": 0.25,
                 "MaxDiskUsage": 90, "ConnectionCount": 7, "UptimeMillis": 120000}
                """);
        assertThat(load.get(MetricKeys.NODE_MEMORY_USED)).contains(MetricValue.exact(1048576));
        assertThat(load.get(MetricKeys.NODE_MEMORY_LIMIT)).contains(MetricValue.exact(536870912));
        assertThat(load.get(MetricKeys.NODE_DISK_USAGE)).contains(MetricValue.exact(0.25));
        assertThat(load.get(MetricKeys.NODE_DISK_USAGE_LIMIT)).contains(MetricValue.exact(0.9));
        assertThat(load.get(MetricKeys.NODE_CONNECTION_COUNT)).contains(MetricValue.exact(7));
        assertThat(load.get(MetricKeys.NODE_UPTIME)).contains(MetricValue.exact(120));
    }

    @Test
    void aLimitOfMinusOneMeansNoLimitAndIsNotReported() {
        Attributes load = read("""
                {"AddressMemoryUsage": 10, "GlobalMaxSize": -1, "MaxDiskUsage": -1, "ConnectionCount": 0}
                """);
        assertThat(load.get(MetricKeys.NODE_MEMORY_USED)).contains(MetricValue.exact(10));
        assertThat(load.get(MetricKeys.NODE_MEMORY_LIMIT)).isEmpty();
        assertThat(load.get(MetricKeys.NODE_DISK_USAGE_LIMIT)).isEmpty();
        // Zero connections is a reading, not an absence.
        assertThat(load.get(MetricKeys.NODE_CONNECTION_COUNT)).contains(MetricValue.exact(0));
    }

    @Test
    void anAttributeThatIsMissingOrNotANumberIsAbsent() {
        Attributes load = read("""
                {"AddressMemoryUsage": "n/a", "DiskStoreUsage": null}
                """);
        assertThat(load.isEmpty()).isTrue();
    }

    @Test
    void aMissingAnswerReportsNothing() {
        Attributes.Builder attributes = Attributes.builder();
        NodeLoad.put(attributes, (JsonNode) null);
        assertThat(attributes.build().isEmpty()).isTrue();
    }
}
