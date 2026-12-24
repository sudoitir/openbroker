package io.github.sudoitir.openbroker.rabbitmq.messaging;

import static org.assertj.core.api.Assertions.assertThat;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.impl.AMQImpl;
import io.github.sudoitir.openbroker.Deadline;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

class QueueCountsTest {

    private static final QueueLeader LEADER = new QueueLeader("a", 1, 9, 9);

    private final AtomicInteger asked = new AtomicInteger();

    /** The proven count when the leader's answers are {@code leaders}, the last of them again and again. */
    private Optional<Integer> count(int ready, QueueLeader... leaders) {
        Deque<Optional<QueueLeader>> answers = new ArrayDeque<>(
                List.of(leaders).stream().map(Optional::ofNullable).toList());
        Clock clock = Clock.systemUTC();
        return QueueCounts.<RuntimeException>proven(
                        true,
                        () -> {
                            asked.incrementAndGet();
                            return new AMQImpl.Queue.DeclareOk("q", ready, 0);
                        },
                        () -> true,
                        () -> answers.size() > 1 ? answers.poll() : answers.peek(),
                        Deadline.after(Duration.ofMillis(300), clock),
                        clock)
                .map(AMQP.Queue.DeclareOk::getMessageCount);
    }

    private static QueueLeader leader(String node, long term, long logged, long applied) {
        return new QueueLeader(node, term, logged, applied);
    }

    @Test
    void whatOneLeaderCountedIsBelieved() {
        assertThat(count(0, LEADER)).contains(0);
        assertThat(asked).hasValue(1);
    }

    /** It was stopped and is back between the two looks, so the answer can be from when it was gone. */
    @Test
    void anAnswerFromBetweenTwoLeadersIsAskedForAgain() {
        assertThat(count(0, LEADER, leader("a", 2, 10, 10))).contains(0);
        assertThat(asked).hasValue(2);
    }

    /** A member that has just come back counts only what it has read of its log. */
    @Test
    void aLeaderThatIsBehindItsLogIsWaitedFor() {
        assertThat(count(7, leader("a", 1, 9, 3))).isEmpty();
        assertThat(asked).hasValue(0);
        assertThat(count(7, leader("a", 1, 9, 3), leader("a", 1, 12, 9))).contains(7);
    }

    /** The connection was slow once, which says nothing of the time that the queue's answer took. */
    @Test
    void oneSlowComparisonDoesNotExcuseASlowAnswer() {
        Clock clock = Clock.systemUTC();
        AtomicInteger compared = new AtomicInteger();
        assertThat(QueueCounts.<RuntimeException>unproven(
                        true,
                        () -> {
                            pause(260);
                            return new AMQImpl.Queue.DeclareOk("q", 0, 0);
                        },
                        () -> {
                            pause(compared.getAndIncrement() == 0 ? 250 : 0);
                            return true;
                        },
                        Deadline.after(Duration.ofMillis(200), clock),
                        clock))
                .isEmpty();
    }

    private static void pause(long millis) {
        LockSupport.parkNanos(Duration.ofMillis(millis).toNanos());
    }

    @Test
    void theLeaderIsTheMemberWithTheHighestTerm() {
        String members = """
                [{"Node Name":"a","Raft State":"leader","Term":3,"Last Log Index":4,"Last Applied":4},
                 {"Node Name":"b","Raft State":"leader","Term":5,"Last Log Index":8,"Last Applied":7},
                 {"Node Name":"c","Raft State":"noproc","Term":"","Last Log Index":"","Last Applied":""}]
                """;
        JsonMapper json = new JsonMapper();
        assertThat(QueueLeader.in(json.readTree(members))).contains(leader("b", 5, 8, 7));
        assertThat(QueueLeader.in(json.readTree("{\"status\":\"failed\"}"))).isEmpty();
        assertThat(QueueLeader.in(json.readTree(members.replace("leader", "follower"))))
                .isEmpty();
    }
}
