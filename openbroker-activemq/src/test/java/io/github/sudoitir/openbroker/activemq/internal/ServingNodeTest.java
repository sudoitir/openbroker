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

    @Test
    void beforeAnyNodeServedTheDeclaredOrderHolds() {
        ServingNode serving = new ServingNode();
        assertThat(serving.last()).isEmpty();
        assertThat(serving.dialOrder(List.of(A, B, C))).containsExactly(A, B, C);
    }

    @Test
    void theNodeThatServedLastIsDialledFirst() {
        ServingNode serving = new ServingNode();
        serving.served(NodeId.of("b"));
        assertThat(serving.last()).contains(NodeId.of("b"));
        assertThat(serving.dialOrder(List.of(A, B, C))).containsExactly(B, A, C);
    }

    @Test
    void aServedNodeNoLongerDeclaredIsIgnored() {
        ServingNode serving = new ServingNode();
        serving.served(NodeId.of("gone"));
        assertThat(serving.dialOrder(List.of(A, B))).containsExactly(A, B);
    }

    @Test
    void twoServingNodesFailThePrecondition() {
        BrokerException e = ServingNode.twoServing(NodeId.of("a"), NodeId.of("b"));
        assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
        assertThat(e.getMessage()).contains("a").contains("b");
    }
}
