package io.github.sudoitir.openbroker.activemq.internal;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Status;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class ServingNodeTest {

    private static final NodeHandle A = new NodeHandle(NodeId.of("a"), Optional.empty(), "tcp://a:61616");
    private static final NodeHandle B = new NodeHandle(NodeId.of("b"), Optional.empty(), "tcp://b:61616");
    private static final NodeHandle C = new NodeHandle(NodeId.of("c"), Optional.empty(), "tcp://c:61616");
    private static final NodeHandle D = new NodeHandle(NodeId.of("d"), Optional.empty(), "tcp://d:61616");

    /** a, b and c share one store; d is a broker of its own. */
    private static ServingNode serving() {
        return new ServingNode(id -> id.value().equals("d") ? "d" : "a+b+c");
    }

    @Test
    void beforeAnyNodeServedTheDeclaredOrderHolds() {
        ServingNode serving = serving();
        assertThat(serving.last()).isEmpty();
        assertThat(serving.last("a+b+c")).isEmpty();
        assertThat(serving.lastGroup()).isEmpty();
        assertThat(serving.dialOrder(List.of(A, B, C))).containsExactly(A, B, C);
    }

    @Test
    void theNodeThatServedLastIsDialledFirst() {
        ServingNode serving = serving();
        serving.served(NodeId.of("b"));
        assertThat(serving.last()).contains(NodeId.of("b"));
        assertThat(serving.last("a+b+c")).contains(NodeId.of("b"));
        assertThat(serving.lastGroup()).contains("a+b+c");
        assertThat(serving.dialOrder(List.of(A, B, C))).containsExactly(B, A, C);
    }

    @Test
    void eachGroupRemembersItsOwnLastServedNode() {
        ServingNode serving = serving();
        serving.served(NodeId.of("c"));
        serving.served(NodeId.of("d"));

        assertThat(serving.last("a+b+c")).contains(NodeId.of("c"));
        assertThat(serving.last("d")).contains(NodeId.of("d"));
        assertThat(serving.lastGroup()).contains("d");
        assertThat(serving.dialOrder(List.of(A, B, C))).containsExactly(C, A, B);
        assertThat(serving.dialOrder(List.of(D))).containsExactly(D);
    }

    @Test
    void aServedNodeNoLongerDeclaredIsIgnored() {
        ServingNode serving = serving();
        serving.served(NodeId.of("gone"));
        assertThat(serving.dialOrder(List.of(A, B))).containsExactly(A, B);
    }

    @Test
    void twoServingNodesOfOneGroupFailThePreconditionAndNameTheGroup() {
        BrokerException e = ServingNode.twoServing(NodeId.of("a"), NodeId.of("b"), "a+b");
        assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
        assertThat(e.getMessage()).contains("a").contains("b").contains("a+b");
    }
}
