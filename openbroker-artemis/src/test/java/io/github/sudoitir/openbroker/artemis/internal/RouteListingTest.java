package io.github.sudoitir.openbroker.artemis.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.ConnectRequest;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Credentials;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeOutcome;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.artemis.ArtemisKinds;
import io.github.sudoitir.openbroker.model.KindId;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePage;
import io.github.sudoitir.openbroker.model.ResourceQuery;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.operation.Operation;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Diverts and bridges are read one by one: one that is gone is left out, one that cannot be read is told. */
class RouteListingTest {

    private static final Map<String, String> JSON_TYPE = Map.of("Content-Type", "application/json");
    private static final NodeId NODE = NodeId.of("n1");
    private static final String FOUND = "{\"status\":200,\"value\":{\"UniqueName\":\"a\",\"Name\":\"a\","
            + "\"Address\":\"x\",\"QueueName\":\"x\"}}";
    private static final String GONE = "{\"status\":404,\"error_type\":\"javax.management.InstanceNotFoundException\","
            + "\"error\":\"javax.management.InstanceNotFoundException : b\"}";
    private static final String REFUSED = "{\"status\":403,\"error_type\":\"java.lang.SecurityException\","
            + "\"error\":\"java.lang.SecurityException : not allowed to read b\"}";

    private final FixtureServer server = new FixtureServer();
    private final BrokerDrivers drivers = BrokerDrivers.load();
    private ClusterConnection cluster;

    @BeforeEach
    void connect() {
        cluster = drivers.connect(new ConnectRequest(
                "artemis",
                ClusterSpec.ofNodes(List.of(new NodeSpec(
                        NODE,
                        List.of(Endpoint.of(
                                Plane.MANAGEMENT, "jolokia", server.endpoint().toString()))))),
                CredentialSource.of(Credentials.usernamePassword("artemis", "artemis")),
                ConnectOptions.defaults()));
        server.json("search-broker.json")
                .respond(200, JSON_TYPE, "{\"status\":200,\"value\":[" + divert("a") + "," + divert("b") + "]}");
    }

    @AfterEach
    void stop() {
        cluster.close();
        drivers.close();
        server.close();
    }

    @ParameterizedTest
    @ValueSource(strings = {"artemis.divert", "artemis.bridge"})
    void oneThatIsGoneIsLeftOut(String kind) {
        Partial<ResourcePage> listed = list(kind, "[" + FOUND + "," + GONE + "]");

        assertThat(listed.isComplete()).isTrue();
        assertThat(listed.value().items()).extracting(r -> r.id().name()).containsExactly("a");
    }

    @ParameterizedTest
    @ValueSource(strings = {"artemis.divert", "artemis.bridge"})
    void oneThatIsRefusedFailsTheNode(String kind) {
        Partial<ResourcePage> listed = list(kind, "[" + FOUND + "," + REFUSED + "]");

        assertThat(listed.outcomes()).containsEntry(NODE, NodeOutcome.FAILED);
        assertThat(listed.failures().get(NODE)).hasMessageContaining("not allowed to read b");
    }

    @ParameterizedTest
    @ValueSource(strings = {"[" + FOUND + "]", "[" + FOUND + ",{\"status\":200,\"value\":\"?\"}]"})
    void anAnswerThatIsMissingOrNotReadableIsTold(String answers) {
        assertThat(list("artemis.divert", answers).isComplete()).isFalse();
    }

    /** Taken for absent, it would be reported as deleted. */
    @Test
    void aDivertThatMayNotBeReadIsNotTakenForDeleted() {
        server.respond(200, JSON_TYPE, FOUND).respond(200, JSON_TYPE, REFUSED);
        ResourceId b = ResourceId.of(ArtemisKinds.DIVERT.value(), "b");

        assertThatThrownBy(() -> cluster.operations()
                        .execute(b, new Operation.Delete(false, false), Scope.whole())
                        .orThrow())
                .isInstanceOf(BrokerException.class)
                .hasMessageContaining("not allowed to read b");
    }

    private Partial<ResourcePage> list(String kind, String answers) {
        server.respond(200, JSON_TYPE, answers);
        return cluster.resources().read(ResourceQuery.of(KindId.of(kind)));
    }

    private static String divert(String name) {
        return "\"org.apache.activemq.artemis:address=\\\"x\\\",broker=\\\"primary\\\",component=addresses,divert=\\\""
                + name + "\\\",subcomponent=diverts\"";
    }
}
