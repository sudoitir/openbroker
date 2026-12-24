package io.github.sudoitir.openbroker.rabbitmq.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.rabbitmq.admin.ManagementClient;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tools.jackson.databind.json.JsonMapper;

/** How the settings of a queue are read on a release that does not say which operator policy applies. */
class QueueSettingsTest {

    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final ResourceId QUEUE = ResourceId.of("rabbitmq.classic-queue", "/", "orders.dlq");

    private final Map<String, String> answers = new HashMap<>();
    private MessagingMocks mocks;

    @BeforeEach
    void open() throws IOException {
        mocks = new MessagingMocks(MessagingMocks.WITH_DATA);
        when(mocks.management.get(anyString(), anyMap(), any(), anyString())).thenAnswer(call -> {
            String body = answers.get(call.<String>getArgument(0));
            if (body == null) {
                throw new BrokerException(
                        Status.PERMISSION_DENIED,
                        ErrorInfo.of(ErrorReasons.NOT_AUTHORIZED),
                        Dispatch.REJECTED,
                        null,
                        "no");
            }
            return new ManagementClient.Response(JSON.readTree(body), Optional.empty());
        });
        queue("\"messages_ready\":3");
        answers.put("/api/operator-policies/%2F", "[]");
    }

    private void queue(String fields) {
        answers.put("/api/queues/%2F/orders.dlq", "{\"type\":\"classic\",\"arguments\":{}," + fields + "}");
    }

    private void operator(String... policies) {
        answers.put("/api/operator-policies/%2F", "[" + String.join(",", policies) + "]");
    }

    private static String policy(String pattern, String to, int priority, String definition) {
        return JSON.writeValueAsString(Map.of(
                "name",
                "p" + priority,
                "pattern",
                pattern,
                "apply-to",
                to,
                "priority",
                priority,
                "definition",
                JSON.readTree(definition)));
    }

    private QueueSettings read() {
        return QueueSettings.read(
                mocks.cluster, QUEUE, Deadline.after(Duration.ofSeconds(5), Clock.systemUTC()), "test");
    }

    @Test
    void thePolicyIsReadByNameAndTheOperatorPolicyIsMatched() {
        queue("\"policy\":\"limits\"");
        answers.put("/api/policies/%2F/limits", "{\"definition\":{\"max-length\":50}}");
        operator(
                policy("^orders\\.", "queues", 1, "{\"max-length\":40}"),
                policy(".*", "all", 0, "{\"max-length\":10}"),
                policy(".*", "quorum_queues", 9, "{\"max-length\":1}"),
                // A policy with a key that is not for classic queues does not apply to one at all.
                policy(".*", "queues", 9, "{\"max-length\":2,\"delivery-limit\":3}"),
                policy("^other", "queues", 9, "{\"max-length\":3}"));

        assertThat(read().unknown()).isEmpty();
        assertThat(read().smallest("max-length")).isEqualTo(OptionalLong.of(40));
    }

    @Test
    void whatCannotBeReadOrToldIsUnknown() {
        answers.remove("/api/operator-policies/%2F");
        assertThat(read().unknown()).isPresent();

        operator(policy("(?<!x)orders", "queues", 1, "{\"max-length\":1}"));
        assertThat(read().unknown()).isPresent();

        operator(policy(".*", "queues", 1, "{\"max-length\":1}"), policy("^o", "queues", 1, "{\"max-length\":2}"));
        assertThat(read().unknown()).isPresent();

        operator();
        queue("\"policy\":\"gone\"");
        assertThat(read().unknown()).isPresent();

        queue("\"state\":\"down\"");
        assertThat(read().unknown()).isPresent();
    }

    @ParameterizedTest
    @CsvSource(
            delimiter = ';',
            value = {
                "^orders\\.dlq$; true",
                "dlq|retry; true",
                "^(?:orders|audit)\\.[a-z]+$; true",
                "^(?!orders).*; false",
                "^ord.{2}s; true",
                "(?i)ORDERS; true",
                "\\d; false"
            })
    void ordinaryPatternsAreMatchedAsTheBrokerDoes(String pattern, boolean matches) {
        operator(policy(pattern, "queues", 1, "{\"max-length\":1}"));

        assertThat(read().unknown()).isEmpty();
        assertThat(read().has("max-length")).isEqualTo(matches);
    }

    @Test
    void aVeryLongPatternDoesNotOverflowTheStack() {
        operator(policy("[" + "o".repeat(20_000) + "]", "queues", 1, "{\"max-length\":1}"));

        assertThat(read().unknown()).isEmpty();
        assertThat(read().has("max-length")).isTrue();
    }

    /** Only {@code reject-publish} refuses without a side effect, and one other value anywhere is enough to doubt it. */
    @ParameterizedTest
    @CsvSource({
        ", , true",
        "reject-publish, , false",
        "reject-publish-dlx, , true",
        "drop-head, , true",
        "something-new, , true",
        "reject-publish, reject-publish, false",
        "reject-publish, drop-head, true"
    })
    void anythingButAPlainRefusalCountsAsDropping(String argument, String effective, boolean drops) {
        answers.put(
                "/api/queues/%2F/orders.dlq",
                "{\"type\":\"classic\",\"arguments\":{"
                        + (argument == null ? "" : "\"x-overflow\":\"" + argument + "\"")
                        + "},\"effective_policy_definition\":{"
                        + (effective == null ? "" : "\"overflow\":\"" + effective + "\"") + "}}");

        assertThat(read().dropsOldest()).isEqualTo(drops);
    }

    @ParameterizedTest
    @CsvSource({"false,,,", "false,20,,20", "false,-1,,0", "false,20,-1,0", "true,,,20", "true,-1,,", "true,-1,5,5"})
    void theDeliveryLimitDependsOnTheRelease(boolean four, Long argument, Long effective, Long limit) {
        when(mocks.cluster.atLeast(anyInt(), anyInt())).thenReturn(four);
        answers.put(
                "/api/queues/%2F/orders.dlq",
                "{\"type\":\"quorum\",\"arguments\":{"
                        + (argument == null ? "" : "\"x-delivery-limit\":" + argument)
                        + "},\"effective_policy_definition\":{"
                        + (effective == null ? "" : "\"delivery-limit\":" + effective) + "}}");

        assertThat(read().deliveryLimit(mocks.cluster))
                .isEqualTo(limit == null ? OptionalLong.empty() : OptionalLong.of(limit));
    }

    @Test
    void onlyABrokersOwnKeysAreQuestioned() {
        answers.put(
                "/api/queues/%2F/orders.dlq",
                "{\"type\":\"classic\",\"arguments\":{\"x-new\":1,\"owner\":\"team\",\"x-max-length\":5},"
                        + "\"effective_policy_definition\":{\"newer\":true,\"max-length\":4}}");

        assertThat(read().unfamiliar()).containsExactly("newer", "x-new");
    }
}
