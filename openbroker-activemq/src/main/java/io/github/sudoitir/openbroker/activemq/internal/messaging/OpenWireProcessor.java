package io.github.sudoitir.openbroker.activemq.internal.messaging;

import io.github.sudoitir.openbroker.messaging.LinkState;
import io.github.sudoitir.openbroker.messaging.Processor;
import io.github.sudoitir.openbroker.messaging.RetryPolicy;
import java.time.Duration;

/** A processor with the lanes' shared resources, released when it stops. */
final class OpenWireProcessor implements Processor {

    private final Links links;
    private final Processor engine;
    private final OpenWireLanes lanes;

    OpenWireProcessor(Links links, Processor engine, OpenWireLanes lanes) {
        this.links = links;
        this.engine = engine;
        this.lanes = lanes;
    }

    @Override
    public String id() {
        return engine.id();
    }

    @Override
    public LinkState state() {
        return engine.state();
    }

    @Override
    public RetryPolicy retry() {
        return engine.retry();
    }

    @Override
    public void stop(Duration grace) {
        try {
            engine.stop(grace);
        } finally {
            lanes.close();
            links.forget(this);
        }
    }

    @Override
    public void close() {
        try {
            engine.close();
        } finally {
            lanes.close();
            links.forget(this);
        }
    }
}
