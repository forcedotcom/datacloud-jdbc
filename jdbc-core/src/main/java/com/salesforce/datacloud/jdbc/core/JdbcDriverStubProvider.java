/**
 * This file is part of https://github.com/forcedotcom/datacloud-jdbc which is released under the
 * Apache 2.0 license. See https://github.com/forcedotcom/datacloud-jdbc/blob/main/LICENSE.txt
 */
package com.salesforce.datacloud.jdbc.core;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.util.concurrent.TimeUnit;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import salesforce.cdp.hyperdb.v1.HyperServiceGrpc;

/**
 * This class is used to provide a stub for the Hyper gRPC client used by the JDBC Connection.
 *
 * It sets up the provided  {@link io.grpc.ManagedChannel} using the default settings
 * for the JDBC driver. Alternatively, you can implement your own {@link HyperGrpcStubProvider}
 * to customize the stub creation.
 */
@Slf4j
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
public class JdbcDriverStubProvider implements HyperGrpcStubProvider {
    private final ManagedChannel channel;

    // Used to lazily build a second channel without retries, see getStubWithoutRetries. Null if retries are disabled.
    private final ManagedChannelBuilder<?> builder;

    private ManagedChannel noRetryChannel;

    /**
     * Configure required settings (inbound message size and user agent) in addition to optional keep alive and retry settings based on the provided properties.
     */
    public static JdbcDriverStubProvider of(ManagedChannelBuilder<?> builder, GrpcChannelProperties properties) {
        properties.applyToChannel(builder);
        return new JdbcDriverStubProvider(builder.build(), properties.isRetryEnabled() ? builder : null);
    }

    /**
     * Configure only required settings ({@link ManagedChannelBuilder#maxInboundMessageSize(int)} and {@link ManagedChannelBuilder#userAgent(String)}) and immediately builds and stores a {@link ManagedChannel}.
     */
    public static JdbcDriverStubProvider of(ManagedChannelBuilder<?> builder) {
        return of(builder, GrpcChannelProperties.defaultProperties());
    }

    /**
     * Returns a new HyperServiceGrpc.HyperServiceBlockingStub using the configured channel.
     */
    @Override
    public HyperServiceGrpc.HyperServiceStub getStub() {
        return HyperServiceGrpc.newStub(channel);
    }

    /**
     * Returns a stub on a second channel that has retries disabled. The channel is built lazily from the same
     * builder on first use, so connections that never run transactional statements pay nothing for it. If retries are
     * disabled anyway this is simply the regular channel.
     */
    @Override
    public synchronized HyperServiceGrpc.HyperServiceStub getStubWithoutRetries() {
        if (builder == null) {
            return getStub();
        }
        if (noRetryChannel == null) {
            builder.disableRetry();
            noRetryChannel = builder.build();
        }
        return HyperServiceGrpc.newStub(noRetryChannel);
    }

    @Override
    public void close() {
        final ManagedChannel other;
        synchronized (this) {
            other = noRetryChannel;
        }
        if (other != null && !other.isShutdown()) {
            other.shutdownNow();
        }
        if (channel == null || channel.isShutdown() || channel.isTerminated()) {
            return;
        }

        // Use shutdownNow() to cancel any in-flight RPCs. A JDBC Connection.close() means the
        // caller is done with the connection, so immediate cancellation is appropriate.
        // Note: With gRPC 1.80+, graceful shutdown() can hang if streams aren't fully closed,
        // e.g., when result sets are not explicitly closed before closing the connection.
        channel.shutdownNow();

        try {
            // Brief wait after forceful shutdown. Any remaining transport cleanup happens
            // asynchronously in the background and will be handled by the JVM.
            if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                log.debug("Channel transport still shutting down in background after shutdownNow");
            }
        } catch (InterruptedException e) {
            log.warn("Channel shutdown interrupted", e);
            Thread.currentThread().interrupt();
        }
    }
}
