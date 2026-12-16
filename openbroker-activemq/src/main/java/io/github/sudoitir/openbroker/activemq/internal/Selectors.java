package io.github.sudoitir.openbroker.activemq.internal;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.activemq.ActiveMqFilters;
import io.github.sudoitir.openbroker.messaging.MessageFilter;
import io.github.sudoitir.openbroker.support.PortableFilter;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.regex.Pattern;
import org.apache.activemq.selector.SelectorParser;

/**
 * ActiveMQ Classic selectors, parsed with the client's own grammar before they are sent or composed. A filter must be
 * one complete expression: {@code a=1) OR (1=1} closes a parenthesis itself, so composing it into {@code (<filter>)
 * AND <bound>} would escape the bound. A filter is never echoed in a refusal: it can carry sensitive literals.
 */
public final class Selectors {

    /** XPath and XQuery selectors evaluate documents inside the broker; the driver does not send them. */
    private static final Pattern XML_SELECTOR = Pattern.compile("\\b(XPATH|XQUERY)\\b");

    private static final Pattern LITERAL = Pattern.compile("'[^']*+(?:''[^']*+)*+'");

    private Selectors() {}

    /** The selector of a filter, validated; empty for no filter. */
    public static String of(Optional<MessageFilter> filter) {
        return filter.map(Selectors::of).orElse("");
    }

    public static String of(MessageFilter filter) {
        if (filter.dialect().equals(MessageFilter.PORTABLE)) {
            return parsed(translate(PortableFilter.parse(filter)));
        }
        if (!filter.dialect().equals(ActiveMqFilters.DIALECT)) {
            throw invalid("ActiveMQ Classic filters in its own dialect, " + ActiveMqFilters.DIALECT
                    + ", or the portable one.");
        }
        return expression(filter.expression());
    }

    /** The filter bounded to messages produced at or before {@code bound}, when there is one. */
    public static String bounded(String selector, Optional<Instant> bound) {
        if (bound.isEmpty()) {
            return selector;
        }
        String frozen = "JMSTimestamp <= " + bound.get().toEpochMilli();
        return selector.isEmpty() ? frozen : "(" + selector + ") AND " + frozen;
    }

    /** A selector in the driver's own dialect, validated; empty for a blank one. */
    public static String expression(String selector) {
        String expression = selector.strip();
        return expression.isEmpty() ? "" : parsed(expression);
    }

    private static String parsed(String expression) {
        String bare = LITERAL.matcher(expression).replaceAll("''").toUpperCase(Locale.ROOT);
        if (XML_SELECTOR.matcher(bare).find()) {
            throw invalid("XPath and XQuery selectors are not accepted.");
        }
        try {
            SelectorParser.parse(expression);
        } catch (jakarta.jms.InvalidSelectorException | RuntimeException e) {
            throw invalid("Invalid message filter.");
        }
        return expression;
    }

    /** A portable filter as the selector that matches the same messages. */
    static String translate(PortableFilter filter) {
        List<String> terms = new ArrayList<>();
        for (PortableFilter.Clause c : filter.clauses()) {
            String field = c.header() ? header(c.name()) : property(c.name());
            String text = c.text();
            terms.add(
                    switch (c.op()) {
                        case "=" -> field + " = " + literal(text);
                        case "^=" -> field + " LIKE " + literal(like(text) + "%") + " ESCAPE '!'";
                        case "$=" -> field + " LIKE " + literal("%" + like(text)) + " ESCAPE '!'";
                        default -> throw invalid("Unknown operator " + c.op() + ".");
                    });
        }
        return String.join(" AND ", terms);
    }

    private static String header(String name) {
        return switch (name) {
            case "id" -> "JMSMessageID";
            case "correlationId" -> "JMSCorrelationID";
            case "type" -> "JMSType";
            case "groupId" -> "JMSXGroupID";
            default -> throw invalid("ActiveMQ Classic cannot filter on the header " + name + ".");
        };
    }

    private static String property(String name) {
        if (name.isEmpty()
                || !Character.isJavaIdentifierStart(name.charAt(0))
                || !name.chars().skip(1).allMatch(Character::isJavaIdentifierPart)) {
            throw invalid("ActiveMQ Classic filters only on properties named like identifiers.");
        }
        return name;
    }

    private static String literal(String text) {
        return "'" + text.replace("'", "''") + "'";
    }

    private static String like(String text) {
        return text.replace("!", "!!").replace("%", "!%").replace("_", "!_");
    }

    static BrokerException invalid(String message) {
        return new BrokerException(
                Status.INVALID_ARGUMENT, ErrorInfo.of(ErrorReasons.INVALID_FILTER), Dispatch.NOT_SENT, null, message);
    }
}
