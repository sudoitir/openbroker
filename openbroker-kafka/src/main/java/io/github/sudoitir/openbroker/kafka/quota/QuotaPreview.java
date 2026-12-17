package io.github.sudoitir.openbroker.kafka.quota;

import io.github.sudoitir.openbroker.operation.Preview;
import java.util.List;
import java.util.Objects;

/**
 * What a quota change would do, with nothing written.
 *
 * @param preview the change, how many entities it reaches (unavailable for a default, whose reach cannot be listed),
 *     and the etag over every quota on the cluster
 * @param affected the entities with a quota of their own whose effective limit changes
 * @param errors what the cluster refused when asked to validate the change
 * @param valid whether the cluster would accept the change
 * @param lowers whether any limit is lowered or removed
 */
public record QuotaPreview(
        Preview preview, List<EffectiveQuotaChange> affected, List<String> errors, boolean valid, boolean lowers) {

    public QuotaPreview {
        Objects.requireNonNull(preview, "preview");
        affected = List.copyOf(affected);
        errors = List.copyOf(errors);
    }
}
