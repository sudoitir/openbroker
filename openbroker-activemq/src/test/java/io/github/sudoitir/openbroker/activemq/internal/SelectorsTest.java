package io.github.sudoitir.openbroker.activemq.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.activemq.ActiveMqFilters;
import io.github.sudoitir.openbroker.messaging.MessageFilter;
import java.time.Instant;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SelectorsTest {

    @Test
    void noFilterIsNoSelector() {
        assertThat(Selectors.of(Optional.empty())).isEmpty();
    }

    @Test
    void aNativeSelectorIsParsedAndKept() {
        assertThat(Selectors.of(ActiveMqFilters.selector("color = 'red' AND n > 3")))
                .isEqualTo("color = 'red' AND n > 3");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {"a=1) OR (1=1", "color =", "(((", "a = 'unterminated", "XPATH '/a/b'", "n = 1 AND xpath '/a'"})
    void aSelectorThatIsNotOneCompleteExpressionIsRefused(String expression) {
        assertThatThrownBy(() -> Selectors.of(ActiveMqFilters.selector(expression)))
                .isInstanceOfSatisfying(BrokerException.class, e -> {
                    assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT);
                    assertThat(e.reason()).isEqualTo(ErrorReasons.INVALID_FILTER);
                    assertThat(e.getMessage()).doesNotContain(expression);
                });
    }

    @Test
    void aWordInsideALiteralIsNotAnXmlSelector() {
        assertThat(Selectors.of(ActiveMqFilters.selector("kind = 'xpath'"))).isEqualTo("kind = 'xpath'");
    }

    @Test
    void aVeryLongLiteralIsScannedWithoutRecursion() {
        String literal = "it''s xpath ".repeat(100_000);
        String selector = "kind = '" + literal + "'";

        assertThat(Selectors.expression(selector)).isEqualTo(selector);
    }

    @Test
    void aPortableFilterBecomesTheSelectorThatMatchesTheSame() {
        String selector = Selectors.of(MessageFilter.portable("header.type = 'a''b' AND property.region ^= 'eu_'"));
        assertThat(selector).isEqualTo("JMSType = 'a''b' AND region LIKE 'eu!_%' ESCAPE '!'");
    }

    @Test
    void aPortableFilterOnWhatTheBrokerCannotSelectIsRefused() {
        assertThatThrownBy(() -> Selectors.of(MessageFilter.portable("header.origin = 'x'")))
                .isInstanceOf(BrokerException.class);
        assertThatThrownBy(() -> Selectors.of(MessageFilter.portable("property.a-b = 'x'")))
                .isInstanceOf(BrokerException.class);
    }

    @Test
    void anotherDialectIsRefused() {
        assertThatThrownBy(() -> Selectors.of(new MessageFilter("artemis.core-filter", "a = 1")))
                .isInstanceOf(BrokerException.class);
    }

    @Test
    void theTimeBoundIsAndedOutsideTheFiltersParentheses() {
        assertThat(Selectors.bounded("a = 1", Optional.of(Instant.ofEpochMilli(5))))
                .isEqualTo("(a = 1) AND JMSTimestamp <= 5");
        assertThat(Selectors.bounded("", Optional.of(Instant.ofEpochMilli(5)))).isEqualTo("JMSTimestamp <= 5");
        assertThat(Selectors.bounded("a = 1", Optional.empty())).isEqualTo("a = 1");
    }
}
