/**
 * This file is part of https://github.com/forcedotcom/datacloud-jdbc which is released under the
 * Apache 2.0 license. See https://github.com/forcedotcom/datacloud-jdbc/blob/main/LICENSE.txt
 */
package com.salesforce.datacloud.jdbc.protocol;

import com.salesforce.datacloud.jdbc.protocol.async.core.AsyncStreamObserverIterator;
import com.salesforce.datacloud.jdbc.protocol.async.core.SyncIteratorAdapter;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import lombok.val;
import salesforce.cdp.hyperdb.v1.ExecuteQueryResponse;
import salesforce.cdp.hyperdb.v1.HyperServiceGrpc;
import salesforce.cdp.hyperdb.v1.QueryParam;
import salesforce.cdp.hyperdb.v1.QueryStatus;

@Slf4j
@AllArgsConstructor
public class AsyncQueryAccessHandle implements RawQueryHandle {
    /** The first status of the execute stream (carries the query id). */
    @Getter
    private final QueryStatus queryStatus;

    /** The last status seen on the execute stream; may carry a transaction session token. */
    @Getter
    private final QueryStatus latestStatus;

    public static AsyncQueryAccessHandle of(HyperServiceGrpc.HyperServiceStub executeQueryStub, QueryParam param) {
        val message = "executeQuery. mode=" + param.getTransferMode();
        // Submit request to start feeding the iterator
        val asyncIterator = new AsyncStreamObserverIterator<QueryParam, ExecuteQueryResponse>(message, log);
        executeQueryStub.executeQuery(param, asyncIterator.getObserver());
        val messages = new SyncIteratorAdapter<>(asyncIterator);

        // The protocol guarantees that the first message is a Query Status message with a Query Id.
        val queryStatus = messages.next().getQueryInfo().getQueryStatus();
        // Consume all the remaining messages to ensure that the initial compilation succeeded.
        QueryStatus latest = queryStatus;
        while (messages.hasNext()) {
            val next = messages.next();
            if (next.hasQueryInfo() && next.getQueryInfo().hasQueryStatus()) {
                latest = next.getQueryInfo().getQueryStatus();
            }
        }
        return new AsyncQueryAccessHandle(queryStatus, latest);
    }
}
