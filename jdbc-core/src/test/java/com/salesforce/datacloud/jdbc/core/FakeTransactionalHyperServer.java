/**
 * This file is part of https://github.com/forcedotcom/datacloud-jdbc which is released under the
 * Apache 2.0 license. See https://github.com/forcedotcom/datacloud-jdbc/blob/main/LICENSE.txt
 */
package com.salesforce.datacloud.jdbc.core;

import com.google.protobuf.Any;
import com.salesforce.datacloud.jdbc.util.RealisticArrowGenerator;
import io.grpc.Server;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.StreamObserver;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;
import lombok.SneakyThrows;
import lombok.val;
import salesforce.cdp.hyperdb.v1.ErrorInfo;
import salesforce.cdp.hyperdb.v1.ExecuteQueryResponse;
import salesforce.cdp.hyperdb.v1.HyperServiceGrpc;
import salesforce.cdp.hyperdb.v1.QueryExecutionStatistics;
import salesforce.cdp.hyperdb.v1.QueryInfo;
import salesforce.cdp.hyperdb.v1.QueryInfoParam;
import salesforce.cdp.hyperdb.v1.QueryParam;
import salesforce.cdp.hyperdb.v1.QueryResult;
import salesforce.cdp.hyperdb.v1.QueryResultParam;
import salesforce.cdp.hyperdb.v1.QueryStatus;

/**
 * In-process fake Hyper server for statement level write/transaction tests. It records every
 * {@link QueryParam} it receives and answers according to a pluggable script, so tests can assert
 * on the session token and settings that the driver sends without needing a real {@code hyperd}.
 *
 * <p>Default script (override with {@link #respondWith(Function)}):
 * <ul>
 *   <li>{@code BEGIN} opens a block and returns token {@code T1}</li>
 *   <li>{@code COMMIT} / {@code ROLLBACK} return a status without a token (block ends)</li>
 *   <li>{@code INSERT} returns 1 affected row via QueryStatus.row_count and echoes the request token (or none)</li>
 *   <li>{@code SELECT} returns one Arrow row and echoes the request token</li>
 * </ul>
 */
final class FakeTransactionalHyperServer implements AutoCloseable {
    static final String OPT_IN_SETTING = "v3_session_support";

    private final String name = InProcessServerBuilder.generateName();
    private final List<QueryParam> requests = Collections.synchronizedList(new ArrayList<>());
    private final List<DataCloudConnection> connections = new ArrayList<>();
    private final java.util.Map<String, QueryStatus> finalStatuses = new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.Map<String, StatusRuntimeException> pollErrors =
            new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.Set<String> abortedTokens = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private final java.util.Set<String> resultIds = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private final java.util.concurrent.atomic.AtomicInteger queryCounter =
            new java.util.concurrent.atomic.AtomicInteger();
    private volatile boolean pollOnly;
    private final Server server;
    private volatile Function<QueryParam, List<ExecuteQueryResponse>> script = FakeTransactionalHyperServer::defaults;

    @SneakyThrows
    FakeTransactionalHyperServer() {
        server = InProcessServerBuilder.forName(name)
                .addService(new HyperServiceGrpc.HyperServiceImplBase() {
                    @Override
                    public void executeQuery(QueryParam request, StreamObserver<ExecuteQueryResponse> observer) {
                        requests.add(request);
                        final String token = request.hasSessionToken() ? request.getSessionToken() : null;
                        final List<ExecuteQueryResponse> responses;
                        try {
                            if (token != null && abortedTokens.contains(token)) {
                                if (!request.getSql().trim().equalsIgnoreCase("ROLLBACK")) {
                                    throw serverError(
                                            io.grpc.Status.Code.INVALID_ARGUMENT,
                                            "25P02",
                                            "current transaction is aborted, commands ignored until end of "
                                                    + "transaction block");
                                }
                                responses = statusOnly(null);
                            } else {
                                responses = script.apply(request);
                            }
                        } catch (PollFailure pf) {
                            // Real server (ASYNC): the execute stream looks fine, the error only shows on GetQueryInfo
                            val id = nextQueryId();
                            pollErrors.put(id, pf.error);
                            if (token != null) {
                                abortedTokens.add(token);
                            }
                            observer.onNext(idOnly(id));
                            observer.onCompleted();
                            return;
                        } catch (StatusRuntimeException ex) {
                            observer.onError(ex);
                            return;
                        }
                        val id = nextQueryId();
                        QueryStatus terminal = null;
                        val rest = new ArrayList<ExecuteQueryResponse>();
                        for (ExecuteQueryResponse r : responses) {
                            if (r.hasQueryInfo()) {
                                terminal = r.getQueryInfo().getQueryStatus();
                            } else {
                                rest.add(r);
                            }
                        }
                        val finished = terminal.toBuilder()
                                .setQueryId(id)
                                .setCompletionStatus(QueryStatus.CompletionStatus.FINISHED)
                                .build();
                        finalStatuses.put(id, finished);
                        if (rest.stream().anyMatch(ExecuteQueryResponse::hasQueryResult)) {
                            resultIds.add(id);
                        }
                        // first message only carries the query id
                        observer.onNext(idOnly(id));
                        if (!pollOnly) {
                            observer.onNext(ExecuteQueryResponse.newBuilder()
                                    .setQueryInfo(QueryInfo.newBuilder()
                                            .setQueryStatus(finished.toBuilder()
                                                    .setCompletionStatus(
                                                            QueryStatus.CompletionStatus.RESULTS_PRODUCED)))
                                    .build());
                        }
                        rest.forEach(observer::onNext);
                        observer.onCompleted();
                    }

                    @Override
                    public void getQueryInfo(QueryInfoParam request, StreamObserver<QueryInfo> observer) {
                        val err = pollErrors.get(request.getQueryId());
                        if (err != null) {
                            observer.onError(err);
                            return;
                        }
                        val finalStatus = finalStatuses.get(request.getQueryId());
                        if (finalStatus == null) {
                            observer.onError(serverError(io.grpc.Status.Code.NOT_FOUND, "02000", "unknown query"));
                            return;
                        }
                        observer.onNext(QueryInfo.newBuilder()
                                .setQueryStatus(finalStatus)
                                .build());
                        observer.onCompleted();
                    }

                    @Override
                    public void getQueryResult(QueryResultParam request, StreamObserver<QueryResult> observer) {
                        if (!resultIds.contains(request.getQueryId())) {
                            observer.onError(serverError(
                                    io.grpc.Status.Code.FAILED_PRECONDITION,
                                    "55000",
                                    "query has not produced a schema"));
                            return;
                        }
                        observer.onCompleted();
                    }
                })
                .build()
                .start();
    }

    /**
     * By default the session token arrives on the ExecuteQuery stream (second message, RESULTS_PRODUCED) and also on
     * GetQueryInfo (FINISHED). With poll-only, the stream carries just the query id and the token only appears via
     * GetQueryInfo.
     */
    void setPollOnly(boolean pollOnly) {
        this.pollOnly = pollOnly;
    }

    private String nextQueryId() {
        return "q-" + queryCounter.incrementAndGet();
    }

    private static ExecuteQueryResponse idOnly(String id) {
        return ExecuteQueryResponse.newBuilder()
                .setQueryInfo(QueryInfo.newBuilder()
                        .setQueryStatus(QueryStatus.newBuilder().setQueryId(id)))
                .build();
    }

    /** Thrown from a script to model a statement that fails asynchronously: the error shows up on GetQueryInfo. */
    static final class PollFailure extends RuntimeException {
        final StatusRuntimeException error;

        PollFailure(StatusRuntimeException error) {
            super(error);
            this.error = error;
        }
    }

    static PollFailure failOnPoll(String sqlState, String message) {
        return new PollFailure(serverError(io.grpc.Status.Code.FAILED_PRECONDITION, sqlState, message));
    }

    void respondWith(Function<QueryParam, List<ExecuteQueryResponse>> script) {
        this.script = script;
    }

    List<QueryParam> requests() {
        synchronized (requests) {
            return new ArrayList<>(requests);
        }
    }

    /** All received requests whose SQL equals {@code sql}. */
    List<QueryParam> requestsFor(String sql) {
        return requests().stream().filter(r -> r.getSql().equals(sql)).collect(Collectors.toList());
    }

    QueryParam lastRequestFor(String sql) {
        val matches = requestsFor(sql);
        if (matches.isEmpty()) {
            throw new AssertionError("server never received sql: " + sql + ", saw " + sqls());
        }
        return matches.get(matches.size() - 1);
    }

    List<String> sqls() {
        return requests().stream().map(QueryParam::getSql).collect(Collectors.toList());
    }

    /** Connection that opted into session support via the query setting, with autoCommit=false. */
    DataCloudConnection transactionalConnection() throws SQLException {
        val conn = connection(true);
        conn.setAutoCommit(false);
        return conn;
    }

    DataCloudConnection connection(boolean optIn) throws SQLException {
        val props = new Properties();
        if (optIn) {
            props.setProperty("querySetting." + OPT_IN_SETTING, "true");
        }
        val conn = DataCloudConnection.of(
                JdbcDriverStubProvider.of(InProcessChannelBuilder.forName(name).usePlaintext()),
                ConnectionProperties.ofDestructive(props),
                null);
        connections.add(conn);
        return conn;
    }

    @Override
    public void close() throws Exception {
        for (val c : connections) {
            try {
                c.close();
            } catch (Exception ignored) {
                // best effort
            }
        }
        server.shutdownNow();
        server.awaitTermination(5, TimeUnit.SECONDS);
    }

    // ------------------------------------------------------------------ response builders

    static QueryStatus.Builder status(String queryId, String tokenOrNull) {
        val b = QueryStatus.newBuilder()
                .setQueryId(queryId)
                .setCompletionStatus(QueryStatus.CompletionStatus.FINISHED)
                .setProgress(1.0);
        if (tokenOrNull != null) {
            b.setSessionToken(tokenOrNull);
        }
        return b;
    }

    static ExecuteQueryResponse info(QueryStatus.Builder status) {
        return ExecuteQueryResponse.newBuilder()
                .setQueryInfo(QueryInfo.newBuilder().setQueryStatus(status))
                .build();
    }

    /** A write: affected rows are QueryStatus.row_count, exactly as the real server answers INSERT/UPDATE/DELETE. */
    static List<ExecuteQueryResponse> writeWithRowCount(String tokenOrNull, long rows) {
        return Collections.singletonList(info(status("q-write", tokenOrNull)
                .setRowCount(rows)
                .setExecutionStats(QueryExecutionStatistics.newBuilder().setRowsProcessed(rows))));
    }

    /** BEGIN / COMMIT / ROLLBACK / DDL as the real server answers: a status only, no command header, no row_count. */
    static List<ExecuteQueryResponse> statusOnly(String tokenOrNull) {
        return Collections.singletonList(info(status("q-cmd", tokenOrNull)));
    }

    static List<ExecuteQueryResponse> oneRowSelect(String tokenOrNull) {
        val out = new ArrayList<ExecuteQueryResponse>();
        out.add(info(status("q-select", tokenOrNull)));
        RealisticArrowGenerator.getMockedData(
                        Collections.singletonList(new RealisticArrowGenerator.Student(1, "a", 1.0)))
                .forEach(r -> out.add(
                        ExecuteQueryResponse.newBuilder().setQueryResult(r).build()));
        return out;
    }

    static StatusRuntimeException serverError(io.grpc.Status.Code code, String sqlState, String message) {
        val status = com.google.rpc.Status.newBuilder()
                .setCode(code.value())
                .setMessage(message)
                .addDetails(Any.pack(ErrorInfo.newBuilder()
                        .setSqlstate(sqlState)
                        .setPrimaryMessage(message)
                        .build()))
                .build();
        return StatusProto.toStatusRuntimeException(status);
    }

    private static List<ExecuteQueryResponse> defaults(QueryParam p) {
        val sql = p.getSql().trim().toUpperCase();
        val echo = p.hasSessionToken() ? p.getSessionToken() : null;
        if (sql.startsWith("BEGIN")) {
            return statusOnly("T1");
        } else if (sql.startsWith("COMMIT") || sql.startsWith("ROLLBACK")) {
            return statusOnly(null);
        } else if (sql.startsWith("INSERT")) {
            return writeWithRowCount(echo, 1);
        } else if (sql.startsWith("SELECT")) {
            return oneRowSelect(echo);
        }
        return statusOnly(echo);
    }
}
