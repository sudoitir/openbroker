package io.github.sudoitir.openbroker.activemq;

import static org.assertj.core.api.Assertions.assertThat;

import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.ActiveMQSslConnectionFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;

/**
 * Checks the test broker itself, with the plain client and HTTP, so a failing driver test is never a broken
 * fixture: the console is reachable from the test host, Jolokia admits the administrator and, on 6.x, refuses the
 * restricted account, and both OpenWire connectors accept the accounts.
 */
class ActiveMqFixtureIT {

    private static final String BROKER_MBEAN = "org.apache.activemq:type=Broker,brokerName=localhost";

    private static TestPki pki;
    private static GenericContainer<?> broker;

    @BeforeAll
    static void start() {
        pki = new TestPki();
        broker = TestBroker.container(pki);
        broker.start();
    }

    @AfterAll
    static void stop() {
        if (broker != null) {
            broker.stop();
        }
    }

    @Test
    void jolokiaAnswersTheAdministrator() throws Exception {
        HttpResponse<String> response = readBroker(TestBroker.USER, TestBroker.PASSWORD, true);

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("\"status\":200").contains("BrokerVersion");
    }

    @Test
    void jolokiaRefusesARequestWithoutAnOrigin() throws Exception {
        HttpResponse<String> response = readBroker(TestBroker.USER, TestBroker.PASSWORD, false);

        assertThat(response.body()).doesNotContain("\"status\":200");
    }

    @Test
    void onSixJolokiaRefusesTheRestrictedAccount() throws Exception {
        HttpResponse<String> response = readBroker(TestBroker.RESTRICTED_USER, TestBroker.RESTRICTED_PASSWORD, true);

        if (TestBroker.isFive(TestBroker.image())) {
            assertThat(response.statusCode()).isEqualTo(200);
        } else {
            assertThat(response.statusCode()).isEqualTo(403);
        }
    }

    @Test
    void theRestrictedAccountMovesMessagesOnTck() throws JMSException {
        ActiveMQConnectionFactory factory = new ActiveMQConnectionFactory(
                "tcp://" + broker.getHost() + ":" + broker.getMappedPort(TestBroker.OPENWIRE));
        assertRoundTrip(factory, TestBroker.RESTRICTED_USER, TestBroker.RESTRICTED_PASSWORD, "tck.fixture");
    }

    @Test
    void theTlsConnectorAcceptsTheAdministrator() throws Exception {
        ActiveMQSslConnectionFactory factory =
                new ActiveMQSslConnectionFactory("ssl://localhost:" + broker.getMappedPort(TestBroker.OPENWIRE_TLS));
        factory.setTrustStore(pki.file("client-trust.p12").toUri().toString());
        factory.setTrustStoreType("PKCS12");
        factory.setTrustStorePassword(TestPki.PASSWORD);
        assertRoundTrip(factory, TestBroker.USER, TestBroker.PASSWORD, "fixture.tls");
    }

    private static void assertRoundTrip(ActiveMQConnectionFactory factory, String user, String password, String queue)
            throws JMSException {
        try (Connection connection = factory.createConnection(user, password)) {
            connection.start();
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            MessageProducer producer = session.createProducer(session.createQueue(queue));
            producer.send(session.createTextMessage("hello"));
            MessageConsumer consumer = session.createConsumer(session.createQueue(queue));
            TextMessage received = (TextMessage) consumer.receive(10_000);
            assertThat(received).isNotNull();
            assertThat(received.getText()).isEqualTo("hello");
        }
    }

    private static HttpResponse<String> readBroker(String user, String password, boolean origin)
            throws IOException, InterruptedException {
        String url = TestBroker.jolokiaUrl(broker);
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", "application/json")
                .header(
                        "Authorization",
                        "Basic "
                                + Base64.getEncoder()
                                        .encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8)))
                .POST(HttpRequest.BodyPublishers.ofString("{\"type\":\"read\",\"mbean\":\"" + BROKER_MBEAN
                        + "\",\"attribute\":[\"BrokerVersion\",\"Slave\"]}"));
        if (origin) {
            URI uri = URI.create(url);
            request.header("Origin", uri.getScheme() + "://" + uri.getHost() + ":" + uri.getPort());
        }
        try (HttpClient client = HttpClient.newHttpClient()) {
            return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
        }
    }
}
