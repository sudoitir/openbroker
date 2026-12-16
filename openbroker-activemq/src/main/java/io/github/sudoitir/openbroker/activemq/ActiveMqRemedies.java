package io.github.sudoitir.openbroker.activemq;

import io.github.sudoitir.openbroker.access.Remedy;

/**
 * The broker configuration changes that make an ActiveMQ Classic capability available. Recent brokers ship with the
 * web console, and the Jolokia agent inside it, locked: bound to the loopback address, limited to the {@code admins}
 * group, refusing origins it does not list, and refusing every management write. Each remedy names the file to change
 * on 6.x and, where it differs, on 5.18.
 */
public final class ActiveMqRemedies {

    private static final String XML = "application/xml";
    private static final String PROPERTIES = "text/x-java-properties";

    /** The console listens only on the broker's loopback address, and admits only loopback clients. */
    public static final Remedy JETTY_REMOTE_ACCESS = new Remedy(
            "Let the web console listen on an address the client reaches, and admit the client's network:"
                    + " jetty.http.host in conf/jetty-spring.properties and the InetAccessHandler includes in"
                    + " conf/jetty/jetty-security.xml on 6.x, or the connector's host in conf/jetty.xml on 5.18.",
            """
            <!-- conf/jetty-spring.properties (6.x): jetty.http.host=0.0.0.0 -->
            <!-- conf/jetty/jetty-security.xml (6.x): admit the client's network -->
            <Call name="include">
              <Arg>
                <Array type="java.lang.String">
                  <Item>127.0.0.1</Item>
                  <Item>::1</Item>
                  <Item>10.0.0.0/8|/api</Item>
                </Array>
              </Arg>
            </Call>
            """,
            XML);

    /** The console refused the account's credentials. */
    public static final Remedy WEB_CREDENTIALS = new Remedy(
            "Give the account a password the console accepts: conf/users.properties on 6.x, conf/jetty-realm.properties"
                    + " on 5.18.",
            """
            # conf/users.properties (6.x)
            monitor=<password>
            # conf/jetty-realm.properties (5.18): user: password, role
            monitor: <password>, admin
            """,
            PROPERTIES);

    /** On 6.x the Jolokia agent admits only the {@code admins} group. */
    public static final Remedy JOLOKIA_ADMIN_ROLE = new Remedy(
            "Add the account to the admins group, which the console requires for /api/jolokia on 6.x.",
            """
            # conf/groups.properties
            admins=admin,monitor
            """,
            PROPERTIES);

    /**
     * The Jolokia agent's write and exec allow-list. On 6.x it refuses every operation the driver changes the broker
     * with. Jolokia matches the operation as the client sent it; the driver sends each with its signature, which is the
     * spelling listed.
     */
    public static final Remedy JOLOKIA_OPERATIONS = new Remedy(
            "Allow the management operations the driver uses in the <allow> section of conf/jolokia-access.xml.",
            """
            <allow>
              <mbean>
                <name>org.apache.activemq:type=Broker,brokerName=*</name>
                <operation>addQueue(java.lang.String)</operation>
                <operation>removeQueue(java.lang.String)</operation>
                <operation>addTopic(java.lang.String)</operation>
                <operation>removeTopic(java.lang.String)</operation>
                <operation>createDurableSubscriber(java.lang.String,java.lang.String,java.lang.String,java.lang.String)</operation>
                <operation>destroyDurableSubscriber(java.lang.String,java.lang.String)</operation>
              </mbean>
              <mbean>
                <name>org.apache.activemq:type=Broker,brokerName=*,destinationType=Queue,destinationName=*</name>
                <operation>purge()</operation>
                <operation>removeMessage(java.lang.String)</operation>
                <operation>removeMatchingMessages(java.lang.String)</operation>
                <operation>copyMessageTo(java.lang.String,java.lang.String)</operation>
                <operation>copyMatchingMessagesTo(java.lang.String,java.lang.String)</operation>
                <operation>moveMessageTo(java.lang.String,java.lang.String)</operation>
                <operation>moveMatchingMessagesTo(java.lang.String,java.lang.String)</operation>
                <operation>retryMessage(java.lang.String)</operation>
                <operation>retryMessages()</operation>
              </mbean>
            </allow>
            """,
            XML);

    private ActiveMqRemedies() {}

    /** The Jolokia agent refused {@code origin}: strict CORS checking admits only the origins it lists. */
    public static Remedy jolokiaOrigin(String origin) {
        return new Remedy(
                "Add " + origin + " to the allowed origins in conf/jolokia-access.xml.", """
                <cors>
                  <allow-origin>%s</allow-origin>
                  <strict-checking/>
                </cors>
                """.formatted(origin), XML);
    }

    /** The broker ends a browse after {@code maxBrowsePageSize} messages, so deeper messages cannot be browsed. */
    public static Remedy maxBrowsePageSize(String queue, long depth) {
        return new Remedy(
                "Let the broker browse at least " + depth + " messages of " + queue + ", with maxBrowsePageSize in its"
                        + " destination policy.",
                """
                <destinationPolicy>
                  <policyMap>
                    <policyEntries>
                      <policyEntry queue="%s" maxBrowsePageSize="%d"/>
                    </policyEntries>
                  </policyMap>
                </destinationPolicy>
                """.formatted(queue, depth),
                XML);
    }
}
