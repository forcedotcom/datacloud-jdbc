/**
 * This file is part of https://github.com/forcedotcom/datacloud-jdbc which is released under the
 * Apache 2.0 license. See https://github.com/forcedotcom/datacloud-jdbc/blob/main/LICENSE.txt
 */
package com.salesforce.datacloud.jdbc.core;

import salesforce.cdp.hyperdb.v1.HyperServiceGrpc;

/**
 * Interface used to generate a stub for the DataCloudConnection.
 *
 * Implement this interface to customize the stub creation, e.g., using custom
 * interceptors or using a custom pool of grpc channels.
 *
 * To allow proper cleanup, the interface extends AutoCloseable and the driver will
 * call close() on the provider when the DataCloudConnection is closed.
 */
public interface HyperGrpcStubProvider extends AutoCloseable {
    /**
     * Returns a new HyperServiceGrpc.HyperServiceStub
     *
     * @return the stub
     */
    HyperServiceGrpc.HyperServiceStub getStub();

    /**
     * Returns a stub whose calls are never transparently retried by the channel.
     *
     * <p>The driver uses this stub for ExecuteQuery calls that must not be replayed: transaction control statements
     * (BEGIN / COMMIT / ROLLBACK), any statement inside a transaction block, and DML. A replay of such a call after
     * an uncertain failure could apply it twice or commit/rollback an unexpected state.
     *
     * <p>The default implementation returns {@link #getStub()}. Providers that configure retries on their channel
     * must override this method, otherwise transactional statements may be retried by the channel.
     *
     * @return the stub
     */
    default HyperServiceGrpc.HyperServiceStub getStubWithoutRetries() {
        return getStub();
    }
}
