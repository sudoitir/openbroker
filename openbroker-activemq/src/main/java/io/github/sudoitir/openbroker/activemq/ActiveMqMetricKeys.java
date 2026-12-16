package io.github.sudoitir.openbroker.activemq;

import io.github.sudoitir.openbroker.model.AttributeKey;
import io.github.sudoitir.openbroker.model.MetricValue;

/**
 * Node measures only ActiveMQ Classic has. The temporary store spools non-persistent messages that no longer fit in
 * memory; when it reaches its limit, producers of non-persistent messages block. No other system has the concept,
 * so the keys sit under the driver's own prefix rather than among the SDK's.
 */
public final class ActiveMqMetricKeys {

    /** Bytes the temporary store holds against its limit. Gauge, {@code By}. */
    public static final AttributeKey<MetricValue> TEMP_STORE_USED =
            AttributeKey.of("activemq.node.temp_store.used", MetricValue.class);
    /** The bytes the temporary store may hold before non-persistent producers block. Gauge, {@code By}. */
    public static final AttributeKey<MetricValue> TEMP_STORE_LIMIT =
            AttributeKey.of("activemq.node.temp_store.limit", MetricValue.class);

    private ActiveMqMetricKeys() {}
}
