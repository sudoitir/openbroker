package io.github.sudoitir.openbroker.activemq;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.ConnectRequest;
import io.github.sudoitir.openbroker.ConnectionReport;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.FixtureServer;
import io.github.sudoitir.openbroker.model.ResourceQuery;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;

/**
 * Secure by default: the account's password reaches no {@code toString()}, no error or assessment, and no log line,
 * on the paths where it is in use and the broker refuses it.
 */
class ActiveMqSurfaceTest {

    private static final String PASSWORD = "hunter2-not-a-real-secret";

    /** Collects every log record of the JVM while it is installed. */
    private static final class Records extends Handler {

        final List<String> lines = new ArrayList<>();

        @Override
        public synchronized void publish(LogRecord record) {
            lines.add(record.getLoggerName() + " " + record.getMessage() + " " + record.getThrown());
        }

        @Override
        public void flush() {}

        @Override
        public void close() {}
    }

    private static ConnectRequest request(FixtureServer console) {
        NodeSpec node = new NodeSpec(
                NodeId.of("node-1"),
                List.of(
                        Endpoint.of(Plane.DATA, ActiveMqOptions.OPENWIRE, "tcp://127.0.0.1:1"),
                        Endpoint.of(
                                Plane.MANAGEMENT,
                                ActiveMqOptions.JOLOKIA,
                                console.endpoint().toString())));
        return TestBroker.request(List.of(node), "admin", PASSWORD, ConnectOptions.defaults());
    }

    @Test
    void aRefusedAccountLeavesThePasswordNowhereTheDriverWrites() {
        Logger root = Logger.getLogger("");
        Records records = new Records();
        Level before = root.getLevel();
        root.setLevel(Level.ALL);
        root.addHandler(records);
        List<String> seen = new ArrayList<>();
        try (FixtureServer console = new FixtureServer()
                        .route(in -> new FixtureServer.Answer(
                                401, Map.of("WWW-Authenticate", "Basic realm=\"ActiveMQRealm\""), ""));
                BrokerDrivers drivers = BrokerDrivers.of(List.of(new ActiveMqDriver()))) {
            ConnectRequest request = request(console);
            seen.add(request.toString());

            ConnectionReport report = drivers.verify(request);
            seen.add(report.toString());
            seen.add(report.access().toString());

            try (ClusterConnection connection = drivers.connect(request)) {
                seen.add(connection.toString());
                try {
                    seen.add(String.valueOf(connection.resources().read(ResourceQuery.of(ActiveMqKinds.QUEUE))));
                } catch (RuntimeException e) {
                    seen.add(e.toString());
                    seen.add(String.valueOf(e.getCause()));
                }
            }
        } finally {
            root.removeHandler(records);
            root.setLevel(before);
        }
        seen.addAll(records.lines);

        assertThat(seen).isNotEmpty().noneMatch(line -> line.contains(PASSWORD));
    }
}
