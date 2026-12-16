package io.github.sudoitir.openbroker.activemq.internal.admin;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.access.AccessSnapshot;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Capability;
import io.github.sudoitir.openbroker.activemq.ActiveMqRemedies;
import io.github.sudoitir.openbroker.activemq.internal.MessagingPlane;
import io.github.sudoitir.openbroker.messaging.Messages;
import io.github.sudoitir.openbroker.messaging.Transport;
import io.github.sudoitir.openbroker.model.ResourceId;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class ActiveMqAccessTest {

    /** A messaging plane that judges the three data capabilities from a fixed answer. */
    private static final class Plane implements MessagingPlane {

        @Override
        public Messages messages() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Transport transport() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<Assessment> assess(Capability capability, Optional<ResourceId> resource) {
            return List.of(Capability.BROWSE, Capability.SEND, Capability.RECEIVE)
                            .contains(capability)
                    ? Optional.of(Assessment.available("The data endpoint accepted the account."))
                    : Optional.empty();
        }

        @Override
        public void close() {}
    }

    private static ActiveMqAccess access(Harness h) {
        return new ActiveMqAccess(h.cluster, new Plane());
    }

    @Test
    void anAnsweringLiveBrokerMakesManagementReadAvailable() {
        try (Harness h = Harness.of(false)) {
            AccessSnapshot snapshot = access(h).probe();

            assertThat(snapshot.of(Capability.MANAGEMENT_READ).status()).isEqualTo(Assessment.Status.AVAILABLE);
            assertThat(snapshot.of(Capability.NOTIFICATIONS).status()).isEqualTo(Assessment.Status.AVAILABLE);
            assertThat(snapshot.of(Capability.MANAGEMENT_WRITE).status()).isEqualTo(Assessment.Status.UNKNOWN);
            assertThat(snapshot.of(Capability.MANAGEMENT_WRITE).remedy()).contains(ActiveMqRemedies.JOLOKIA_OPERATIONS);
            assertThat(snapshot.of(Capability.MOVE_MESSAGES).status()).isEqualTo(Assessment.Status.UNKNOWN);
        }
    }

    @Test
    void messagingIsJudgedFromTheDataEndpointAlone() {
        try (Harness h = new Harness(List.of(Harness.node("node-1", null, 61616)))) {
            AccessSnapshot snapshot = access(h).probe();

            for (Capability c : List.of(Capability.BROWSE, Capability.SEND, Capability.RECEIVE)) {
                assertThat(snapshot.of(c).status()).as(c.toString()).isEqualTo(Assessment.Status.AVAILABLE);
            }
            assertThat(access(h).check(Capability.SEND, Optional.empty()).status())
                    .isEqualTo(Assessment.Status.AVAILABLE);
        }
    }

    @Test
    void noManagementEndpointIsUnavailableWithTheConsoleRemedy() {
        try (Harness h = new Harness(List.of(Harness.node("node-1", null, 61616)))) {
            AccessSnapshot snapshot = access(h).probe();

            Assessment read = snapshot.of(Capability.MANAGEMENT_READ);
            assertThat(read.status()).isEqualTo(Assessment.Status.UNAVAILABLE);
            assertThat(read.remedy()).contains(ActiveMqRemedies.JETTY_REMOTE_ACCESS);
            assertThat(snapshot.of(Capability.NOTIFICATIONS).status()).isEqualTo(Assessment.Status.UNAVAILABLE);
            assertThat(snapshot.of(Capability.MANAGEMENT_WRITE).status()).isEqualTo(Assessment.Status.UNAVAILABLE);
            assertThat(snapshot.of(Capability.MANAGEMENT_WRITE).remedy())
                    .contains(ActiveMqRemedies.JETTY_REMOTE_ACCESS);
            assertThat(snapshot.of(Capability.MOVE_MESSAGES).remedy()).contains(ActiveMqRemedies.JETTY_REMOTE_ACCESS);
        }
    }

    @Test
    void wrongCredentialsNameTheWebCredentialsRemedy() {
        try (Harness h = Harness.of(false)) {
            h.servers.getFirst().respond(401, Map.of("WWW-Authenticate", "Basic realm=\"ActiveMQRealm\""), "");

            Assessment read = access(h).probe().of(Capability.MANAGEMENT_READ);

            assertThat(read.status()).isEqualTo(Assessment.Status.UNAVAILABLE);
            assertThat(read.remedy()).contains(ActiveMqRemedies.WEB_CREDENTIALS);
        }
    }

    @Test
    void anAccountOutsideTheAdminsGroupNamesTheAdminRoleRemedy() {
        try (Harness h = Harness.of(false)) {
            h.servers.getFirst().respond(403, Map.of("Content-Type", "text/html"), "<html>403</html>");

            Assessment read = access(h).probe().of(Capability.MANAGEMENT_READ);

            assertThat(read.status()).isEqualTo(Assessment.Status.UNAVAILABLE);
            assertThat(read.remedy()).contains(ActiveMqRemedies.JOLOKIA_ADMIN_ROLE);
        }
    }

    @Test
    void aRefusedOriginNamesTheOriginRemedy() {
        try (Harness h = Harness.of(false)) {
            String refused = """
                    {"error_type":"java.lang.Exception","error":"Origin null is not allowed to call this agent","status":403}\
                    """;
            h.servers.getFirst().json(refused);

            Assessment read = access(h).probe().of(Capability.MANAGEMENT_READ);

            assertThat(read.status()).isEqualTo(Assessment.Status.UNAVAILABLE);
            assertThat(read.remedy().orElseThrow().text()).contains("allowed origins");
            assertThat(read.remedy().orElseThrow().snippet()).contains("<allow-origin>http://127.0.0.1:");
        }
    }

    @Test
    void aConsoleBoundToLocalhostNamesTheJettyRemedy() {
        try (Harness h = Harness.of(false)) {
            h.servers.getFirst().close();

            Assessment read = access(h).probe().of(Capability.MANAGEMENT_READ);

            assertThat(read.status()).isEqualTo(Assessment.Status.UNAVAILABLE);
            assertThat(read.remedy()).contains(ActiveMqRemedies.JETTY_REMOTE_ACCESS);
            assertThat(access(h).probe().of(Capability.SEND).status()).isEqualTo(Assessment.Status.AVAILABLE);
        }
    }

    @Test
    void anAnswerThatIsNotAnErrorOfTheKnownKindsIsUnknownNotUnavailable() {
        try (Harness h = Harness.of(false)) {
            h.servers.getFirst().respond(500, Map.of(), "");

            assertThat(access(h).probe().of(Capability.MANAGEMENT_READ).status())
                    .isEqualTo(Assessment.Status.UNKNOWN);
        }
    }

    @Test
    void theAdminSeamReportsTheSameManagementAssessment() {
        try (Harness h = Harness.of(false)) {
            assertThat(new ActiveMqAdmin(h.cluster).management().status()).isEqualTo(Assessment.Status.AVAILABLE);
        }
    }
}
