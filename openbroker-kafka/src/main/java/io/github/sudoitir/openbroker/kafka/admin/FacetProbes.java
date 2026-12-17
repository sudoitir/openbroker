package io.github.sudoitir.openbroker.kafka.admin;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Capability;
import io.github.sudoitir.openbroker.access.Remedy;
import io.github.sudoitir.openbroker.kafka.quota.ClientQuotas;
import io.github.sudoitir.openbroker.support.Deadlines;
import java.util.List;
import java.util.Optional;
import org.apache.kafka.clients.admin.DescribeAclsOptions;
import org.apache.kafka.clients.admin.DescribeClientQuotasOptions;
import org.apache.kafka.common.acl.AccessControlEntryFilter;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.quota.ClientQuotaEntity;
import org.apache.kafka.common.quota.ClientQuotaFilter;
import org.apache.kafka.common.quota.ClientQuotaFilterComponent;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePatternFilter;
import org.apache.kafka.common.resource.ResourceType;

/**
 * Capabilities a probe settles once per connection: whether the brokers run an authorizer, and whether they serve the
 * client quota APIs. A definite answer is kept until the connection is reconfigured; a probe that could not tell is
 * unknown and is tried again.
 */
final class FacetProbes {

    /** {@code DescribeClientQuotas} and {@code AlterClientQuotas}, which Kafka 2.6 added. */
    private static final int DESCRIBE_CLIENT_QUOTAS = 48;

    private static final int ALTER_CLIENT_QUOTAS = 49;

    private static final String NO_SUCH = "openbroker-probe-matches-nothing";

    private static final Remedy AUTHORIZER = new Remedy(
            "Run an ACL authorizer on the brokers: set authorizer.class.name, StandardAuthorizer on a KRaft cluster"
                    + " and AclAuthorizer on a ZooKeeper one, and restart them.",
            "authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer\n",
            "text/x-java-properties");

    private FacetProbes() {}

    /** Whether the brokers run an authorizer, asked by describing the ACLs that match nothing. */
    static Assessment authorizer(KafkaCluster cluster) {
        Optional<Assessment> known = cluster.decided(KafkaAccess.AUTHORIZER);
        if (known.isPresent()) {
            return known.get();
        }
        Deadline deadline = Deadlines.current(cluster.options());
        AclBindingFilter nothing = new AclBindingFilter(
                new ResourcePatternFilter(ResourceType.TOPIC, NO_SUCH, PatternType.LITERAL),
                new AccessControlEntryFilter("User:" + NO_SUCH, null, AclOperation.ANY, AclPermissionType.ANY));
        try {
            cluster.call(
                    "features.authorizer",
                    Optional.empty(),
                    deadline,
                    (admin, await) -> await.get(
                            admin.describeAcls(nothing, new DescribeAclsOptions().timeoutMs(await.timeoutMs()))
                                    .values()));
            return cluster.decide(KafkaAccess.AUTHORIZER, Assessment.available("The brokers run an ACL authorizer."));
        } catch (BrokerException e) {
            if (e.status() == Status.PERMISSION_DENIED) {
                return cluster.decide(
                        KafkaAccess.AUTHORIZER,
                        Assessment.available(
                                "The brokers run an ACL authorizer; this account may not read its rules."));
            }
            if (e.status() == Status.FAILED_PRECONDITION && isNotSupported(e)) {
                return cluster.decide(
                        KafkaAccess.AUTHORIZER,
                        Assessment.unavailable("The brokers run no ACL authorizer.", Optional.of(AUTHORIZER)));
            }
            return Assessment.unknown(e.getMessage());
        }
    }

    private static boolean isNotSupported(BrokerException e) {
        return ErrorReasons.NOT_SUPPORTED.equals(e.info().reason());
    }

    /** Whether the cluster serves the quota APIs, from the API keys it serves and then a describe. */
    static Assessment clientQuotas(KafkaCluster cluster) {
        Capability capability = ClientQuotas.CLIENT_QUOTAS;
        Optional<Assessment> known = cluster.decided(capability);
        if (known.isPresent()) {
            return known.get();
        }
        Deadline deadline = Deadlines.current(cluster.options());
        Optional<ApiVersions.Keys> keys = cluster.apiKeys(deadline).get();
        if (keys.isPresent()
                && !(keys.get().serves(DESCRIBE_CLIENT_QUOTAS) && keys.get().serves(ALTER_CLIENT_QUOTAS))) {
            return cluster.decide(
                    capability,
                    Assessment.unavailable(
                            "This cluster does not serve DescribeClientQuotas and AlterClientQuotas, which Kafka 2.6"
                                    + " added.",
                            Optional.empty()));
        }
        try {
            cluster.call(
                    "features.client-quotas",
                    Optional.empty(),
                    deadline,
                    (admin, await) -> await.get(admin.describeClientQuotas(
                                    ClientQuotaFilter.contains(List.of(
                                            ClientQuotaFilterComponent.ofEntity(ClientQuotaEntity.USER, NO_SUCH))),
                                    new DescribeClientQuotasOptions().timeoutMs(await.timeoutMs()))
                            .entities()));
        } catch (BrokerException e) {
            return switch (e.status()) {
                case UNIMPLEMENTED ->
                    cluster.decide(capability, Assessment.unavailable(e.getMessage(), Optional.empty()));
                case PERMISSION_DENIED ->
                    cluster.decide(
                            capability,
                            Assessment.unavailable(
                                    "The account may not describe client quotas: " + e.getMessage(), Optional.empty()));
                default -> Assessment.unknown(e.getMessage());
            };
        }
        return cluster.decide(capability, Assessment.available(ipQuotas(cluster, deadline)));
    }

    /** IP quotas arrived after the others (Kafka 3.0), so a describe settles them rather than an assumption. */
    private static String ipQuotas(KafkaCluster cluster, Deadline deadline) {
        try {
            cluster.call(
                    "features.ip-quotas",
                    Optional.empty(),
                    deadline,
                    (admin, await) -> await.get(admin.describeClientQuotas(
                                    ClientQuotaFilter.contains(List.of(
                                            ClientQuotaFilterComponent.ofEntity(ClientQuotaEntity.IP, "0.0.0.0"))),
                                    new DescribeClientQuotasOptions().timeoutMs(await.timeoutMs()))
                            .entities()));
            return "The cluster describes and alters client quotas, IP quotas included.";
        } catch (BrokerException _) {
            return "The cluster describes and alters client quotas; it does not take IP quotas.";
        }
    }
}
