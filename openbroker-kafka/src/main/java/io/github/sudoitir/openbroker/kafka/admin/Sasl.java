package io.github.sudoitir.openbroker.kafka.admin;

import io.github.sudoitir.openbroker.Credentials;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.kafka.KafkaOptions;
import java.util.regex.Pattern;

/**
 * The SASL settings of a Kafka client. The login module carries no secret: the client asks the
 * credential source at each authentication, through the callback handler.
 */
final class Sasl {

    private static final Pattern EXTENSION_NAME = Pattern.compile("[A-Za-z]+");
    private static final Pattern EXTENSION_VALUE = Pattern.compile("[\\x21-\\x7E \\t\\r\\n]+");

    private Sasl() {}

    /**
     * The JAAS configuration of the login module for a mechanism. Kafka shares one login, and so one bearer token,
     * between all clients of the process whose configuration text is equal; {@code owner} keeps the logins of
     * different credential sources apart. The other mechanisms ask the source at each authentication.
     *
     * @throws io.github.sudoitir.openbroker.BrokerException with {@code INVALID_ARGUMENT} when the
     *     mechanism is not supported
     */
    static String loginModule(String mechanism, String owner) {
        String module =
                switch (mechanism) {
                    case KafkaOptions.PLAIN -> "org.apache.kafka.common.security.plain.PlainLoginModule";
                    case KafkaOptions.SCRAM_SHA_256, KafkaOptions.SCRAM_SHA_512 ->
                        "org.apache.kafka.common.security.scram.ScramLoginModule";
                    case KafkaOptions.OAUTHBEARER ->
                        "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule";
                    default ->
                        throw KafkaErrors.refused(
                                Status.INVALID_ARGUMENT,
                                ErrorReasons.INVALID_ARGUMENT,
                                "The SASL mechanism " + mechanism + " is not supported.");
                };
        return mechanism.equals(KafkaOptions.OAUTHBEARER)
                ? module + " required owner=\"" + owner + "\";"
                : module + " required;";
    }

    /**
     * Checks that the credentials are the form the mechanism takes, so a mismatch fails when the
     * client is configured, naming the form, rather than at the first authentication.
     *
     * @throws io.github.sudoitir.openbroker.BrokerException with {@code INVALID_ARGUMENT} when they are not
     */
    static void requireForm(String mechanism, Credentials credentials) {
        boolean token = mechanism.equals(KafkaOptions.OAUTHBEARER);
        boolean fits = token
                ? credentials instanceof Credentials.BearerToken
                : credentials instanceof Credentials.UsernamePassword;
        if (!fits) {
            throw KafkaErrors.refused(
                    Status.INVALID_ARGUMENT,
                    ErrorReasons.INVALID_ARGUMENT,
                    "SASL " + mechanism + " takes " + (token ? "a bearer token" : "a user name and password")
                            + " as credentials.");
        }
        if (credentials instanceof Credentials.BearerToken bearer) {
            bearer.extensions().forEach(Sasl::requireExtension);
        }
    }

    /** RFC 7628: Kafka's client refuses the others at each connection, which would read as a rejected token. */
    private static void requireExtension(String name, String value) {
        if (!EXTENSION_NAME.matcher(name).matches()
                || name.equals("auth")
                || !EXTENSION_VALUE.matcher(value).matches()) {
            throw KafkaErrors.refused(
                    Status.INVALID_ARGUMENT,
                    ErrorReasons.INVALID_ARGUMENT,
                    "The SASL extension \"" + name
                            + "\" is not valid: a name is letters only and not \"auth\", and a value"
                            + " is printable ASCII and not empty.");
        }
    }
}
