package io.github.sudoitir.openbroker.activemq;

import io.github.sudoitir.openbroker.messaging.MessageFilter;

/** The ActiveMQ Classic filter dialect: the broker's selector grammar, the SQL-92 subset JMS selectors use. */
public final class ActiveMqFilters {

    /** The dialect name of a Classic selector. */
    public static final String DIALECT = "activemq.selector";

    private ActiveMqFilters() {}

    public static MessageFilter selector(String expression) {
        return new MessageFilter(DIALECT, expression);
    }
}
