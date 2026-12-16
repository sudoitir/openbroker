package io.github.sudoitir.openbroker.activemq.internal.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ConnectionReport;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Capability;
import io.github.sudoitir.openbroker.activemq.ActiveMqDriver;
import io.github.sudoitir.openbroker.activemq.ActiveMqManagement;
import io.github.sudoitir.openbroker.activemq.internal.MessagingPlane;
import io.github.sudoitir.openbroker.messaging.Messages;
import io.github.sudoitir.openbroker.messaging.Transport;
import io.github.sudoitir.openbroker.model.ResourceId;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class ActiveMqConnectionTest {

    private static final class Plane implements MessagingPlane {

        boolean closed;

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
        public void close() {
            closed = true;
        }
    }

    @Test
    void theManagementHandleAnswersEveryCallWithAFreshDeadline() {
        try (Harness h = Harness.of(false)) {
            ActiveMqConnection connection =
                    new ActiveMqConnection(new ActiveMqDriver().system(), h.context, admin -> new Plane());
            ActiveMqManagement management =
                    connection.unwrap(ActiveMqManagement.class).orElseThrow();

            assertThat(management.jolokia(NodeId.of("node-1")).brokerName()).isEqualTo(FakeBroker.BROKER);
            assertThat(management
                            .jolokia(NodeId.of("node-1"))
                            .readBroker("Slave")
                            .ok())
                    .isTrue();
            BrokerException unknown =
                    catchThrowableOfType(BrokerException.class, () -> management.jolokia(NodeId.of("nope")));
            assertThat(unknown.status()).isEqualTo(Status.NOT_FOUND);
        }
    }

    @Test
    void aDataOnlyNodeVerifiesWithMessagingAvailableAndManagementUnavailable() {
        try (Harness h = new Harness(List.of(Harness.node("node-1", null, 61616)))) {
            ActiveMqConnection connection =
                    new ActiveMqConnection(new ActiveMqDriver().system(), h.context, admin -> new Plane());

            ConnectionReport report = connection.verify();

            assertThat(report.access().of(Capability.SEND).status()).isEqualTo(Assessment.Status.AVAILABLE);
            assertThat(report.access().of(Capability.MANAGEMENT_READ).status())
                    .isEqualTo(Assessment.Status.UNAVAILABLE);
            assertThat(report.nodes().isComplete()).isFalse();
        }
    }

    @Test
    void closingTheConnectionClosesMessaging() {
        try (Harness h = Harness.of(false)) {
            Plane plane = new Plane();
            ActiveMqConnection connection =
                    new ActiveMqConnection(new ActiveMqDriver().system(), h.context, admin -> plane);

            connection.close();

            assertThat(plane.closed).isTrue();
        }
    }
}
