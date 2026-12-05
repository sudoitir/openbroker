package io.github.sudoitir.openbroker.kafka.admin;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.common.config.ConfigResource;
import org.junit.jupiter.api.Test;

class DeadLettersTest {

    private static ConfigResource group(String name) {
        return new ConfigResource(ConfigResource.Type.GROUP, name);
    }

    @Test
    void aGroupThatNamesATopicIsReportedAndOneThatDoesNotIsLeftOut() {
        Map<ConfigResource, Config> configs = Map.of(
                group("payments"),
                new Config(List.of(new ConfigEntry(DeadLetters.TOPIC_CONFIG, "payments.dlq"))),
                group("orders"),
                new Config(List.of(new ConfigEntry(DeadLetters.TOPIC_CONFIG, ""))),
                group("audit"),
                new Config(List.of()));

        Map<String, String> topics = DeadLetters.topics(
                configs, Map.of(group("payments"), "payments", group("orders"), "orders", group("audit"), "audit"));

        assertThat(topics).containsExactly(Map.entry("payments", "payments.dlq"));
    }
}
