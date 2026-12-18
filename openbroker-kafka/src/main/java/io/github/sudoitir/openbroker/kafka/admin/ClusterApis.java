package io.github.sudoitir.openbroker.kafka.admin;

/**
 * What the brokers of a cluster serve together, from the API table each one answers (ADR-0051).
 *
 * <p>A feature is present only when <em>every</em> broker that answered serves it, at the lowest of their newest
 * versions: a cluster in the middle of a rolling upgrade is assessed at what all of its brokers can do. A broker that
 * did not answer is never guessed, so a feature every answering broker serves is unknown, not available, while one
 * that an answering broker lacks is unavailable whatever the silent ones would say.
 *
 * @param keys the keys every answering broker serves, each at the lowest newest version among them
 * @param reached how many brokers answered
 * @param silent how many did not
 * @param truncated whether the cluster has more brokers than one table asks ({@link ApiVersions#MAX_BROKERS})
 */
record ClusterApis(ApiVersions.Keys keys, int reached, int silent, boolean truncated) {

    /** The table of {@code asked} brokers of which {@code answers} replied. */
    static ClusterApis of(java.util.Collection<ApiVersions.Keys> answers, int asked, boolean truncated) {
        return new ClusterApis(ApiVersions.Keys.intersect(answers), answers.size(), asked - answers.size(), truncated);
    }

    /** Whether a broker answered at all: without one the table says nothing. */
    boolean any() {
        return reached > 0;
    }

    /** Whether every broker of the cluster answered, so that what it says holds for all of them. */
    boolean complete() {
        return reached > 0 && silent == 0 && !truncated;
    }
}
