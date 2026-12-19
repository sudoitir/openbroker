package io.github.sudoitir.openbroker.activemq.internal.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.Cursor;
import io.github.sudoitir.openbroker.messaging.Denominator;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class BrowseWindowTest {

    private static BrowseWindow.Facts facts(
            boolean filtered,
            long skipped,
            long collected,
            long beyond,
            boolean exhausted,
            OptionalLong size,
            long window) {
        return new BrowseWindow.Facts(
                "q",
                filtered,
                skipped,
                collected,
                beyond,
                exhausted,
                size,
                "management is down",
                OptionalLong.empty(),
                () -> window);
    }

    @Test
    void aSmallQueueHasAnExactTotalAndNoBound() {
        BrowseWindow.Report report = BrowseWindow.report(facts(false, 0, 3, 0, true, OptionalLong.of(3), 3));
        assertThat(report.total().of()).isEqualTo(Denominator.ALL);
        assertThat(report.total().count()).isEqualTo(Count.exact(3));
        assertThat(report.bound()).isEmpty();
        assertThat(report.next()).isEmpty();
    }

    @Test
    void aQueueDeeperThanTheWindowIsBoundedWithTheRemedy() {
        BrowseWindow.Report report = BrowseWindow.report(facts(false, 0, 400, 0, true, OptionalLong.of(1000), 400));
        assertThat(report.total().count()).isEqualTo(Count.exact(1000));
        assertThat(report.bound()).hasValueSatisfying(bound -> {
            assertThat(bound.reason()).contains("400 of the queue's 1000");
            assertThat(bound.remedy().orElseThrow().snippet()).contains("maxBrowsePageSize=\"1000\"");
        });
    }

    @Test
    void aPageEndedByItsLimitIsNotBoundedAndPointsToTheNext() {
        BrowseWindow.Report report = BrowseWindow.report(facts(false, 0, 10, 90, true, OptionalLong.of(100), 100));
        assertThat(report.bound()).isEmpty();
        assertThat(report.next()).contains(new Cursor("activemq.skip:10"));
    }

    @Test
    void theSecondPageContinuesFromTheCursor() {
        BrowseWindow.Report report = BrowseWindow.report(facts(false, 10, 10, 80, true, OptionalLong.of(100), 100));
        assertThat(report.next()).contains(new Cursor("activemq.skip:20"));
    }

    @Test
    void matchesAreExactWhenTheWindowCoveredTheQueue() {
        BrowseWindow.Report report = BrowseWindow.report(facts(true, 0, 2, 0, true, OptionalLong.of(50), 50));
        assertThat(report.total().of()).isEqualTo(Denominator.MATCHING);
        assertThat(report.total().count()).isEqualTo(Count.exact(2));
        assertThat(report.bound()).isEmpty();
    }

    @Test
    void matchesAreUnavailableWhenTheWindowFellShortAndTheReasonNamesIt() {
        BrowseWindow.Report report = BrowseWindow.report(facts(true, 0, 2, 0, true, OptionalLong.of(1000), 400));
        assertThat(report.total().count())
                .isInstanceOfSatisfying(
                        Count.Unavailable.class, u -> assertThat(u.reason()).contains("browse window"));
        assertThat(report.bound())
                .hasValueSatisfying(bound -> assertThat(bound.reason()).contains("400 of the queue's 1000"));
    }

    @Test
    void theUnfilteredWindowIsOnlyMeasuredWhenAMatchingTotalNeedsIt() {
        AtomicInteger measured = new AtomicInteger();
        BrowseWindow.Facts plain = new BrowseWindow.Facts(
                "q",
                false,
                0,
                3,
                0,
                true,
                OptionalLong.of(3),
                "",
                OptionalLong.empty(),
                () -> measured.incrementAndGet());
        BrowseWindow.report(plain);
        assertThat(measured).hasValue(0);
    }

    @Test
    void aWindowReadFromTheBrokerIsUsedInsteadOfBrowsingToInferIt() {
        AtomicInteger measured = new AtomicInteger();
        BrowseWindow.Facts read = new BrowseWindow.Facts(
                "q",
                true,
                0,
                2,
                0,
                true,
                OptionalLong.of(1000),
                "",
                OptionalLong.of(400),
                () -> measured.incrementAndGet());
        BrowseWindow.Report report = BrowseWindow.report(read);
        assertThat(measured).hasValue(0);
        assertThat(report.bound()).hasValueSatisfying(bound -> {
            assertThat(bound.reason()).contains("reached 400 of the queue's 1000");
            assertThat(bound.remedy()).isPresent();
        });
    }

    @Test
    void withoutManagementTotalsAreUnavailableAndAnEndedPageSaysTheWindowCouldNotBeChecked() {
        BrowseWindow.Report report = BrowseWindow.report(facts(false, 0, 3, 0, true, OptionalLong.empty(), 3));
        assertThat(report.total().count())
                .isInstanceOfSatisfying(
                        Count.Unavailable.class, u -> assertThat(u.reason()).contains("management is down"));
        assertThat(report.bound()).hasValueSatisfying(bound -> {
            assertThat(bound.reason()).contains("could not be read").contains("management is down");
            assertThat(bound.remedy()).isEmpty();
        });
        BrowseWindow.Report filtered = BrowseWindow.report(facts(true, 0, 1, 0, true, OptionalLong.empty(), 3));
        assertThat(filtered.total().count()).isInstanceOf(Count.Unavailable.class);
        assertThat(filtered.bound()).isPresent();
    }

    @Test
    void aBrowseThatStoppedAtTheScanCapClaimsNeitherATotalNorABound() {
        BrowseWindow.Report report = BrowseWindow.report(facts(true, 0, 10, 5, false, OptionalLong.of(5000), 5000));
        assertThat(report.total().count()).isInstanceOf(Count.Unavailable.class);
        assertThat(report.bound()).isEmpty();
        assertThat(report.next()).isPresent();
    }

    @Test
    void cursorsRoundTripAndForeignOnesAreRefused() {
        assertThat(BrowseWindow.skip(BrowseWindow.cursor(42))).isEqualTo(42);
        for (String token : new String[] {"artemis.page:2", "activemq.skip:-1", "activemq.skip:x", ""}) {
            assertThatThrownBy(() -> BrowseWindow.skip(new Cursor(token))).isInstanceOf(BrokerException.class);
        }
    }
}
