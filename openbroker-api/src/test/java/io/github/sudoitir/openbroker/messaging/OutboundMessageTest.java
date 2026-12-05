package io.github.sudoitir.openbroker.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.PartitionId;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Shard;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class OutboundMessageTest {

    private static Message message(Set<MessagePart> truncated) {
        return new Message(
                new MessageRef(ResourceId.of("test.topic", "orders"), Shard.partition(PartitionId.of("0")), "7"),
                MessageHeaders.builder().id("m-1").build(),
                Map.of("p", PropertyValue.of("v")),
                MessageBody.of(new byte[] {1, 2, 3}),
                truncated,
                Map.of("test", Attributes.builder().putRaw("n", 1L).build()));
    }

    @Test
    void aCopyKeepsEverythingTheMessageWasReadWith() {
        Message read = message(Set.of());

        OutboundMessage copy = OutboundMessage.copyOf(read);

        assertThat(copy.headers()).isEqualTo(read.headers());
        assertThat(copy.properties()).isEqualTo(read.properties());
        assertThat(copy.body()).isEqualTo(read.body());
        assertThat(copy.extensions()).isEqualTo(read.extensions());
    }

    @Test
    void aCutMessageCannotBeCopied() {
        Message cut = message(Set.of(MessagePart.BODY));

        assertThatThrownBy(() -> OutboundMessage.copyOf(cut))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cut");
    }
}
