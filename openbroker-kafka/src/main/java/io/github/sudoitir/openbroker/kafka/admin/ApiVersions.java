package io.github.sudoitir.openbroker.kafka.admin;

import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.TlsMaterial;
import io.github.sudoitir.openbroker.TlsProvider;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;

/**
 * The API keys a cluster's brokers serve, read from the wire.
 *
 * <p>A cluster below Kafka 3.3 cannot be named through {@code Admin}: it reports no {@code metadata.version}, and the
 * API version table is behind internal Kafka classes that change between releases (ADR-0031). Yet that table is what
 * says whether such a cluster is one this driver supports, so it is read here, in the v0 shape of
 * {@code ApiVersions} that the protocol has fixed since Kafka 0.10. Kafka answers that request before it asks for
 * credentials, so the probe needs none.
 *
 * <p>This is not a general release oracle. It answers what {@code metadata.version} cannot, and only with keys and
 * versions whose release is a protocol fact (ADR-0051): the newest {@code Produce} and {@code Fetch} versions mark
 * Kafka 2.1, {@code DescribeProducers} Kafka 2.8 and {@code ListTransactions} 3.0. Every broker is asked, and a
 * feature is present only when every broker that answered serves it ({@link ClusterApis}).
 */
final class ApiVersions {

    /** {@code ApiVersions}, whose v0 every broker from Kafka 0.10 on answers. */
    private static final short API_VERSIONS = 18;

    private static final short V0 = 0;

    /** A null client id in the v0 request header. */
    private static final short NO_CLIENT_ID = -1;

    /** A response shorter than the header plus the error and the count of keys is not an answer. */
    private static final int MIN_RESPONSE = Integer.BYTES + Short.BYTES + Integer.BYTES;

    /** The largest answer that is still an API table; anything bigger is not one. */
    private static final int MAX_RESPONSE = 1 << 20;

    /** The most brokers one table asks: a cluster larger than this is assessed on the first ones and says so. */
    static final int MAX_BROKERS = 64;

    /** The longest one probe may take: a broker that has not answered by then is silent. */
    static final Duration PROBE_LIMIT = Duration.ofSeconds(3);

    private ApiVersions() {}

    /**
     * Asks every one of {@code addresses} in parallel, within {@code limit}, and keeps what each answered. A broker
     * that does not answer is counted, never guessed: the table is the intersection of the answers.
     */
    static ClusterApis readAll(
            Collection<String> addresses, TlsProvider tls, boolean secure, Deadline limit, Clock clock) {
        List<String> asked = cap(addresses);
        Map<String, Keys> answered = readEach(asked, tls, secure, limit, clock);
        return ClusterApis.of(
                answered.values(), asked.size(), addresses.stream().distinct().count() > asked.size());
    }

    /** The addresses one table asks: no repeats, and no more than {@link #MAX_BROKERS}. */
    static List<String> cap(Collection<String> addresses) {
        List<String> unique = new ArrayList<>(new LinkedHashSet<>(addresses));
        return unique.subList(0, Math.min(unique.size(), MAX_BROKERS));
    }

    /**
     * What each of {@code addresses} answered, asked in parallel. No probe waits longer than {@link #PROBE_LIMIT} or
     * than {@code limit}: a host that accepts and never replies costs that, not the caller's whole deadline. An address
     * that did not answer is absent from the result.
     */
    static Map<String, Keys> readEach(
            List<String> addresses, TlsProvider tls, boolean secure, Deadline limit, Clock clock) {
        Optional<TlsMaterial> material = secure ? tls.current() : Optional.empty();
        Deadline each = Deadline.after(min(limit.remaining(clock), PROBE_LIMIT), clock);
        Map<String, Keys> answered = new LinkedHashMap<>();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            Map<String, Future<Keys>> pending = new LinkedHashMap<>();
            for (String address : addresses) {
                pending.put(address, pool.submit(() -> read(address, material, secure, each, clock)));
            }
            for (Map.Entry<String, Future<Keys>> e : pending.entrySet()) {
                try {
                    answered.put(
                            e.getKey(),
                            e.getValue().get(Math.max(1, each.remaining(clock).toMillis()), TimeUnit.MILLISECONDS));
                } catch (ExecutionException | TimeoutException _) {
                    // Not a broker that speaks the protocol, or not one that answered in time: counted as silent.
                    e.getValue().cancel(true);
                } catch (InterruptedException _) {
                    Thread.currentThread().interrupt();
                    pending.values().forEach(f -> f.cancel(true));
                    break;
                }
            }
        }
        return answered;
    }

    private static Duration min(Duration a, Duration b) {
        return a.compareTo(b) <= 0 ? a : b;
    }

    /** One broker's answer, or empty when none of {@code addresses} answered within {@code limit}. */
    static Optional<Keys> read(
            Iterable<String> addresses, TlsProvider tls, boolean secure, Deadline limit, Clock clock) {
        Optional<TlsMaterial> material = secure ? tls.current() : Optional.empty();
        for (String address : addresses) {
            if (limit.expired(clock)) {
                return Optional.empty();
            }
            try {
                return Optional.of(read(address, material, secure, limit, clock));
            } catch (IOException | RuntimeException _) {
                // Not a broker that speaks the protocol, or not one that answered in time: the next may.
            }
        }
        return Optional.empty();
    }

    private static Keys read(
            String address, Optional<TlsMaterial> material, boolean secure, Deadline limit, Clock clock)
            throws IOException {
        try (Socket socket = connect(address, material, secure, limit, clock)) {
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            out.writeInt(Short.BYTES * 2 + Integer.BYTES + Short.BYTES);
            out.writeShort(API_VERSIONS);
            out.writeShort(V0);
            out.writeInt(0);
            out.writeShort(NO_CLIENT_ID);
            out.flush();
            DataInputStream in = new DataInputStream(socket.getInputStream());
            int length = in.readInt();
            if (length < MIN_RESPONSE || length > MAX_RESPONSE) {
                throw new IOException("Not an ApiVersions response: " + length + " bytes");
            }
            if (in.readInt() != 0) {
                throw new IOException("Not the answer to this request");
            }
            short error = in.readShort();
            if (error != 0) {
                throw new IOException("The broker refused ApiVersions with error " + error);
            }
            int count = in.readInt();
            if (count < 0 || count > (length - MIN_RESPONSE) / (Short.BYTES * 3)) {
                throw new IOException("An ApiVersions response cannot list " + count + " keys");
            }
            Map<Short, Integer> newest = new TreeMap<>();
            for (int i = 0; i < count; i++) {
                short key = in.readShort();
                in.readShort();
                newest.put(key, (int) in.readShort());
            }
            return new Keys(newest);
        } catch (EOFException _) {
            throw new IOException("The broker closed the connection before answering");
        }
    }

    private static Socket connect(
            String address, Optional<TlsMaterial> material, boolean secure, Deadline limit, Clock clock)
            throws IOException {
        String host = Sockets.host(address);
        int port = Sockets.port(address);
        int millis = Math.clamp(limit.remaining(clock).toMillis(), 1, Integer.MAX_VALUE);
        Socket socket = new Socket();
        socket.connect(new InetSocketAddress(host, port), millis);
        socket.setSoTimeout(millis);
        if (!secure) {
            return socket;
        }
        SSLSocket tls = (SSLSocket) context(material).getSocketFactory().createSocket(socket, host, port, true);
        SSLParameters parameters = tls.getSSLParameters();
        // The same host-name check Kafka's client makes by default: a probe must not be laxer than the client.
        parameters.setEndpointIdentificationAlgorithm("HTTPS");
        tls.setSSLParameters(parameters);
        tls.startHandshake();
        return tls;
    }

    private static SSLContext context(Optional<TlsMaterial> material) {
        if (material.isPresent()) {
            return material.get().context();
        }
        try {
            return SSLContext.getDefault();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("The JVM has no default TLS context", e);
        }
    }

    /** What one broker serves: the newest version of each API key, by key. */
    record Keys(Map<Short, Integer> newest) {

        Keys {
            newest = Map.copyOf(newest);
        }

        /** Whether the broker serves {@code key} at any version. */
        boolean serves(int key) {
            return newest.containsKey((short) key);
        }

        /** Whether the broker serves {@code key} at {@code version} or newer. */
        boolean serves(int key, int version) {
            return newest(key) >= version;
        }

        /** The newest version of {@code key} the broker serves, or -1 when it does not serve it. */
        int newest(int key) {
            return newest.getOrDefault((short) key, -1);
        }

        /** What every one of {@code answers} serves: a key only when all serve it, at the lowest of their newest versions. */
        static Keys intersect(Collection<Keys> answers) {
            Map<Short, Integer> common = new TreeMap<>();
            boolean first = true;
            for (Keys answer : answers) {
                if (first) {
                    common.putAll(answer.newest);
                    first = false;
                    continue;
                }
                common.keySet().retainAll(answer.newest.keySet());
                common.replaceAll((key, version) -> Math.min(version, answer.newest.get(key)));
            }
            return new Keys(common);
        }

        /** The keys the broker serves. */
        Set<Integer> keys() {
            return newest.keySet().stream()
                    .map(Short::intValue)
                    .collect(java.util.stream.Collectors.toUnmodifiableSet());
        }
    }
}
