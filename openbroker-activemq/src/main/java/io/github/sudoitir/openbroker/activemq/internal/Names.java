package io.github.sudoitir.openbroker.activemq.internal;

import io.github.sudoitir.openbroker.BrokerException;

/**
 * Destination names that cannot change what the broker does. A Classic name with {@code ,} is a composite
 * destination, one with {@code ?} carries destination options, one with {@code ://} reads as an address, and a
 * {@code *} or {@code >} segment is a wildcard over several destinations; each is refused before it reaches the
 * broker.
 */
public final class Names {

    private Names() {}

    /**
     * Returns {@code name} when it is a plain destination name.
     *
     * @param what what the name names, for the message ("queue", "topic")
     * @throws BrokerException {@code INVALID_ARGUMENT}, request not sent, when it is blank or not plain
     */
    public static String requireSimple(String what, String name) {
        if (name.isBlank()) {
            throw Refusals.invalid("A " + what + " name cannot be blank.");
        }
        if (name.indexOf(',') >= 0 || name.indexOf('?') >= 0 || name.contains("://")) {
            throw Refusals.invalid(
                    "A " + what + " name cannot contain ',', '?' or '://': ActiveMQ Classic reads those as"
                            + " several destinations, destination options or an address.");
        }
        for (String segment : name.split("\\.", -1)) {
            if (segment.equals("*") || segment.equals(">")) {
                throw Refusals.invalid("A " + what + " name cannot have a '*' or '>' segment: ActiveMQ Classic reads"
                        + " it as a wildcard over several destinations.");
            }
        }
        return name;
    }
}
