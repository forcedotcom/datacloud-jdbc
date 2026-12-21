/**
 * This file is part of https://github.com/forcedotcom/datacloud-jdbc which is released under the
 * Apache 2.0 license. See https://github.com/forcedotcom/datacloud-jdbc/blob/main/LICENSE.txt
 */
package com.salesforce.datacloud.jdbc.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableList;
import com.salesforce.datacloud.jdbc.util.RealisticArrowGenerator;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import salesforce.cdp.hyperdb.v1.CancelQueryParam;
import salesforce.cdp.hyperdb.v1.ExecuteQueryResponse;
import salesforce.cdp.hyperdb.v1.HyperServiceGrpc;
import salesforce.cdp.hyperdb.v1.QueryInfo;
import salesforce.cdp.hyperdb.v1.QueryInfoParam;
import salesforce.cdp.hyperdb.v1.QueryParam;
import salesforce.cdp.hyperdb.v1.QueryResult;
import salesforce.cdp.hyperdb.v1.QueryResultParam;
import salesforce.cdp.hyperdb.v1.QueryStatus;

/**
 * Drives {@link DataCloudConnection} transaction behavior against an in-process fake HyperService that implements
 * the session-token contract: BEGIN returns a session_token, the token is echoed while the block is open, and a
 * status without a session_token ends the block.
 */
class DataCloudConnectionTransactionTest {
    private static final String TOKEN = "T-sess-1";
    private static final Metadata.Key<String> QUERY_ID_HEADER =
            Metadata.Key.of("x-hyperdb-query-id", Metadata.ASCII_STRING_MARSHALLER);

    /** One recorded gRPC call. */
    private static final class Call {
        final String method;
        final String sql;
        final String sessionToken;
        final Map<String, String> settings;
        final List<String> queryIdHeaders;

        Call(String method, String sql, String sessionToken, Map<String, String> settings, List<String> headers) {
            this.method = method;
            this.sql = sql;
            this.sessionToken = sessionToken;
            this.settings = settings;
            this.queryIdHeaders = headers;
        }

        @Override
        public String toString() {
            return method + "[" + sql + ", token=" + sessionToken + ", hdr=" + queryIdHeaders + "]";
        }
    }

    private static final Context.Key<List<String>> HEADER_CTX = Context.key("query-id-headers");

    private final List<Call> calls = Collections.synchronizedList(new ArrayList<>());
    /** SQL (upper-cased, trimmed) to the status failing that ExecuteQuery with the given status once. */
    private final Map<String, Status> failOnce = new ConcurrentHashMap<>();

    private Server server;
    private ManagedChannel channel;
    private DataCloudConnection conn;

    private final HyperServiceGrpc.HyperServiceImplBase fake = new HyperServiceGrpc.HyperServiceImplBase() {
        @Override
        public void executeQuery(QueryParam request, StreamObserver<ExecuteQueryResponse> out) {
            calls.add(new Call(
                    "ExecuteQuery",
                    request.getSql(),
                    request.hasSessionToken() ? request.getSessionToken() : null,
                    new HashMap<>(request.getSettingsMap()),
                    HEADER_CTX.get()));

            final String key = request.getSql().trim().toUpperCase(Locale.ROOT);
            final Status failure = failOnce.remove(key);
            if (failure != null) {
                out.onError(failure.asRuntimeException());
                return;
            }

            final QueryStatus.Builder status = QueryStatus.newBuilder()
                    .setQueryId("q-" + calls.size())
                    .setCompletionStatus(QueryStatus.CompletionStatus.FINISHED);
            final boolean control = key.equals("BEGIN") || key.equals("COMMIT") || key.equals("ROLLBACK");
            if (key.equals("BEGIN")) {
                status.setSessionToken(TOKEN);
            } else if (!control && request.hasSessionToken()) {
                // the block stays open while statements echo the token
                status.setSessionToken(request.getSessionToken());
            } // COMMIT / ROLLBACK: no token -> block ended

            out.onNext(ExecuteQueryResponse.newBuilder()
                    .setQueryInfo(QueryInfo.newBuilder().setQueryStatus(status).build())
                    .build());
            if (!control) {
                final QueryResult data = RealisticArrowGenerator.getMockedData(
                                ImmutableList.of(new RealisticArrowGenerator.Student(1, "a", 1.0)))
                        .findFirst()
                        .get();
                out.onNext(
                        ExecuteQueryResponse.newBuilder().setQueryResult(data).build());
            }
            out.onCompleted();
        }

        @Override
        public void getQueryInfo(QueryInfoParam request, StreamObserver<QueryInfo> out) {
            calls.add(new Call("GetQueryInfo", request.getQueryId(), null, Collections.emptyMap(), HEADER_CTX.get()));
            out.onNext(QueryInfo.newBuilder()
                    .setQueryStatus(QueryStatus.newBuilder()
                            .setQueryId(request.getQueryId())
                            .setCompletionStatus(QueryStatus.CompletionStatus.FINISHED)
                            .setChunkCount(1))
                    .build());
            out.onCompleted();
        }

        @Override
        public void getQueryResult(QueryResultParam request, StreamObserver<QueryResult> out) {
            calls.add(new Call("GetQueryResult", request.getQueryId(), null, Collections.emptyMap(), HEADER_CTX.get()));
            out.onCompleted();
        }

        @Override
        public void cancelQuery(CancelQueryParam request, StreamObserver<com.google.protobuf.Empty> out) {
            calls.add(new Call("CancelQuery", request.getQueryId(), null, Collections.emptyMap(), HEADER_CTX.get()));
            out.onNext(com.google.protobuf.Empty.getDefaultInstance());
            out.onCompleted();
        }
    };

    @BeforeEach
    void setUp() throws Exception {
        final String name = InProcessServerBuilder.generateName();
        final ServerInterceptor capture = new ServerInterceptor() {
            @Override
            public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                    ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
                final Iterable<String> all = headers.getAll(QUERY_ID_HEADER);
                final List<String> values = new ArrayList<>();
                if (all != null) {
                    all.forEach(values::add);
                }
                return Contexts.interceptCall(Context.current().withValue(HEADER_CTX, values), call, headers, next);
            }
        };
        server = InProcessServerBuilder.forName(name)
                .directExecutor()
                .addService(io.grpc.ServerInterceptors.intercept(fake, capture))
                .build()
                .start();
        channel = InProcessChannelBuilder.forName(name).usePlaintext().build();
        conn = DataCloudConnection.of(
                JdbcDriverStubProvider.of(InProcessChannelBuilder.forName(name).usePlaintext()),
                ConnectionProperties.defaultProperties(),
                null);
    }

    @AfterEach
    void tearDown() throws Exception {
        try {
            if (conn != null) {
                conn.close();
            }
        } finally {
            channel.shutdownNow();
            server.shutdownNow();
        }
    }

    // ---- helpers -------------------------------------------------------------------------------------------

    private void runQuery(String sql) throws SQLException {
        try (Statement st = conn.createStatement();
                java.sql.ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) {
                // drain
            }
        }
    }

    private List<Call> executeCalls() {
        synchronized (calls) {
            return calls.stream().filter(c -> c.method.equals("ExecuteQuery")).collect(Collectors.toList());
        }
    }

    private List<String> executedSql() {
        return executeCalls().stream()
                .map(c -> c.sql.trim().toUpperCase(Locale.ROOT))
                .collect(Collectors.toList());
    }

    private Call lastExecute(String sql) {
        final List<Call> matching = executeCalls().stream()
                .filter(c -> c.sql.trim().equalsIgnoreCase(sql))
                .collect(Collectors.toList());
        assertThat(matching).as("ExecuteQuery calls for %s in %s", sql, calls).isNotEmpty();
        return matching.get(matching.size() - 1);
    }

    // ---- opt-in and autocommit ---------------------------------------------------------------------------

    @Test
    void autoCommitDefaultsToTrue() throws SQLException {
        assertThat(conn.getAutoCommit()).isTrue();
    }

    @Test
    void getAutoCommitReflectsSetAutoCommit() throws SQLException {
        conn.setAutoCommit(false);
        assertThat(conn.getAutoCommit()).isFalse();
        conn.setAutoCommit(true);
        assertThat(conn.getAutoCommit()).isTrue();
    }

    @Test
    void everyTransactionalExecuteQueryCarriesSessionSupportSetting() throws SQLException {
        conn.setAutoCommit(false);
        runQuery("SELECT 1");
        conn.commit();

        assertThat(executeCalls()).hasSize(3);
        for (Call c : executeCalls()) {
            assertThat(c.settings).as(c.toString()).containsEntry("v3_session_support", "true");
        }
    }

    @Test
    void autoCommitStatementsSendNoSessionToken() throws SQLException {
        runQuery("SELECT 1");
        assertThat(executedSql()).containsExactly("SELECT 1");
        assertThat(executeCalls().get(0).sessionToken).isNull();
        assertThat(executeCalls().get(0).queryIdHeaders).isEmpty();
    }

    // ---- BEGIN / token propagation -----------------------------------------------------------------------

    @Test
    void setAutoCommitFalseDoesNotSendBeginUntilFirstStatement() throws SQLException {
        conn.setAutoCommit(false);
        assertThat(executeCalls()).isEmpty();
    }

    @Test
    void firstStatementLazilySendsSeparateBegin() throws SQLException {
        conn.setAutoCommit(false);
        runQuery("SELECT 1");

        assertThat(executedSql()).containsExactly("BEGIN", "SELECT 1");
        assertThat(lastExecute("BEGIN").sessionToken).isNull();
    }

    @Test
    void statementAfterBeginCarriesSessionTokenInParam() throws SQLException {
        conn.setAutoCommit(false);
        runQuery("SELECT 1");
        assertThat(lastExecute("SELECT 1").sessionToken).isEqualTo(TOKEN);
    }

    @Test
    void statementAfterBeginCarriesExactlyOneQueryIdHeader() throws SQLException {
        conn.setAutoCommit(false);
        runQuery("SELECT 1");
        assertThat(lastExecute("SELECT 1").queryIdHeaders).containsExactly(TOKEN);
    }

    @Test
    void queryIdHeaderIsOnlyOnExecuteQueryNotOnFollowUpCalls() throws SQLException {
        conn.setAutoCommit(false);
        runQuery("SELECT 1");

        final List<Call> followUps;
        synchronized (calls) {
            followUps =
                    calls.stream().filter(c -> !c.method.equals("ExecuteQuery")).collect(Collectors.toList());
        }
        // Whatever follow-ups the driver made (GetQueryInfo / GetQueryResult / CancelQuery), none may carry the
        // session token as x-hyperdb-query-id; the header there must be the real query id (or absent).
        for (Call c : followUps) {
            assertThat(c.queryIdHeaders).as(c.toString()).doesNotContain(TOKEN);
        }
    }

    @Test
    void beginIsSentOncePerBlock() throws SQLException {
        conn.setAutoCommit(false);
        runQuery("SELECT 1");
        runQuery("SELECT 2");
        assertThat(executedSql()).containsExactly("BEGIN", "SELECT 1", "SELECT 2");
        assertThat(lastExecute("SELECT 2").sessionToken).isEqualTo(TOKEN);
    }

    // ---- commit / rollback -------------------------------------------------------------------------------

    @Test
    void commitSendsCommitWithToken() throws SQLException {
        conn.setAutoCommit(false);
        runQuery("SELECT 1");
        conn.commit();

        final Call commit = lastExecute("COMMIT");
        assertThat(commit.sessionToken).isEqualTo(TOKEN);
        assertThat(commit.queryIdHeaders).containsExactly(TOKEN);
    }

    @Test
    void statementAfterCommitStartsNewBegin() throws SQLException {
        conn.setAutoCommit(false);
        runQuery("SELECT 1");
        conn.commit();
        runQuery("SELECT 2");

        assertThat(executedSql()).containsExactly("BEGIN", "SELECT 1", "COMMIT", "BEGIN", "SELECT 2");
    }

    @Test
    void rollbackSendsRollbackWithToken() throws SQLException {
        conn.setAutoCommit(false);
        runQuery("SELECT 1");
        conn.rollback();

        final Call rollback = lastExecute("ROLLBACK");
        assertThat(rollback.sessionToken).isEqualTo(TOKEN);
        assertThat(rollback.queryIdHeaders).containsExactly(TOKEN);
    }

    @Test
    void statementAfterRollbackStartsNewBegin() throws SQLException {
        conn.setAutoCommit(false);
        runQuery("SELECT 1");
        conn.rollback();
        runQuery("SELECT 2");

        assertThat(executedSql()).containsExactly("BEGIN", "SELECT 1", "ROLLBACK", "BEGIN", "SELECT 2");
    }

    @Test
    void commitWithAutoCommitTrueThrows() {
        assertThatThrownBy(() -> conn.commit()).isInstanceOf(SQLException.class);
        assertThat(executeCalls()).isEmpty();
    }

    @Test
    void rollbackWithAutoCommitTrueThrows() {
        assertThatThrownBy(() -> conn.rollback()).isInstanceOf(SQLException.class);
        assertThat(executeCalls()).isEmpty();
    }

    @Test
    void commitWithNoOpenBlockIsSilentNoOp() throws SQLException {
        conn.setAutoCommit(false);
        conn.commit();
        assertThat(executeCalls()).isEmpty();
    }

    @Test
    void readOnlyIsNeverEnabledAndSettingAutoCommitToItsCurrentValueDoesNothing() throws SQLException {
        conn.setReadOnly(true);
        assertThat(conn.isReadOnly()).isFalse();
        conn.setAutoCommit(true);
        assertThat(executeCalls()).isEmpty();
    }

    @Test
    void observeStatusAndSqlHelpersIgnoreNullAndNonTransactionalInput() throws SQLException {
        conn.observeStatus(null, true);
        conn.observeStatus(QueryStatus.newBuilder().setSessionToken("X").build(), false);
        assertThat(conn.getSessionToken()).isNull();
        assertThat(DataCloudConnection.isTransactionControl(null)).isFalse();
        assertThat(DataCloudConnection.endsTransactionBlock(null)).isFalse();
    }

    @Test
    void observeStatusKeepsTokenWhenResponseCarriesNoneAndBlockDidNotEnd() throws SQLException {
        conn.setAutoCommit(false);
        conn.observeStatus(QueryStatus.newBuilder().setSessionToken("T").build(), false);
        // empty token, statement ends the block but the status is not terminal: token must stay
        conn.observeStatus(QueryStatus.newBuilder().setSessionToken("").build(), true);
        assertThat(conn.getSessionToken()).isEqualTo("T");
        // transaction control and an already open block never trigger BEGIN
        conn.beginIfNeeded("COMMIT");
        conn.beginIfNeeded("SELECT 1");
        assertThat(executeCalls()).isEmpty();
    }

    @Test
    void defaultNoRetryStubIsTheRegularStub() {
        HyperGrpcStubProvider provider = mock(HyperGrpcStubProvider.class, CALLS_REAL_METHODS);
        HyperServiceGrpc.HyperServiceStub stub = HyperServiceGrpc.newStub(mock(io.grpc.Channel.class));
        when(provider.getStub()).thenReturn(stub);
        assertThat(provider.getStubWithoutRetries()).isSameAs(stub);
    }

    @Test
    void rollbackWithNoOpenBlockIsSilentNoOp() throws SQLException {
        conn.setAutoCommit(false);
        conn.rollback();
        assertThat(executeCalls()).isEmpty();
    }

    @Test
    void commitTwiceSendsOnlyOneCommit() throws SQLException {
        conn.setAutoCommit(false);
        runQuery("SELECT 1");
        conn.commit();
        conn.commit();
        assertThat(executedSql()).containsExactly("BEGIN", "SELECT 1", "COMMIT");
    }

    @Test
    void enablingAutoCommitWithOpenBlockCommitsFirst() throws SQLException {
        conn.setAutoCommit(false);
        runQuery("SELECT 1");
        conn.setAutoCommit(true);

        assertThat(executedSql()).containsExactly("BEGIN", "SELECT 1", "COMMIT");
        assertThat(lastExecute("COMMIT").sessionToken).isEqualTo(TOKEN);
        assertThat(conn.getAutoCommit()).isTrue();
    }

    @Test
    void enablingAutoCommitWithNoOpenBlockSendsNothing() throws SQLException {
        conn.setAutoCommit(false);
        conn.setAutoCommit(true);
        assertThat(executeCalls()).isEmpty();
    }

    // ---- errors ------------------------------------------------------------------------------------------

    @Test
    void failedStatementKeepsPreviousTokenForRollback() throws SQLException {
        conn.setAutoCommit(false);
        runQuery("SELECT 1");
        failOnce.put("SELECT BAD", Status.INVALID_ARGUMENT.withDescription("boom"));

        assertThatThrownBy(() -> runQuery("SELECT bad")).isInstanceOf(SQLException.class);
        conn.rollback();

        assertThat(executedSql()).containsExactly("BEGIN", "SELECT 1", "SELECT BAD", "ROLLBACK");
        assertThat(lastExecute("SELECT bad").sessionToken).isEqualTo(TOKEN);
        assertThat(lastExecute("ROLLBACK").sessionToken).isEqualTo(TOKEN);
    }

    // ---- close -------------------------------------------------------------------------------------------

    @Test
    void closeWithOpenBlockSendsBestEffortRollback() throws SQLException {
        conn.setAutoCommit(false);
        runQuery("SELECT 1");
        conn.close();

        assertThat(executedSql()).containsExactly("BEGIN", "SELECT 1", "ROLLBACK");
        assertThat(lastExecute("ROLLBACK").sessionToken).isEqualTo(TOKEN);
    }

    @Test
    void closeNeverThrowsWhenRollbackFails() throws SQLException {
        conn.setAutoCommit(false);
        runQuery("SELECT 1");
        failOnce.put("ROLLBACK", Status.INTERNAL.withDescription("server exploded"));
        assertThatCode(() -> conn.close()).doesNotThrowAnyException();
    }

    @Test
    void closeWithNoOpenBlockSendsNothing() throws SQLException {
        conn.setAutoCommit(false);
        conn.close();
        assertThat(executeCalls()).isEmpty();
    }

    // ---- unsupported capabilities ------------------------------------------------------------------------

    @Test
    void setSavepointThrowsFeatureNotSupported() {
        assertThatThrownBy(() -> conn.setSavepoint()).isInstanceOf(SQLFeatureNotSupportedException.class);
    }

    @Test
    void setNamedSavepointThrowsFeatureNotSupported() {
        assertThatThrownBy(() -> conn.setSavepoint("sp")).isInstanceOf(SQLFeatureNotSupportedException.class);
    }

    @Test
    void rollbackToSavepointThrowsFeatureNotSupported() {
        assertThatThrownBy(() -> conn.rollback(null)).isInstanceOf(SQLFeatureNotSupportedException.class);
    }

    @Test
    void releaseSavepointThrowsFeatureNotSupported() {
        assertThatThrownBy(() -> conn.releaseSavepoint(null)).isInstanceOf(SQLFeatureNotSupportedException.class);
    }

    @Test
    void metadataDoesNotClaimSavepoints() throws SQLException {
        assertThat(conn.getMetaData().supportsSavepoints()).isFalse();
    }

    @Test
    void metadataClaimsTransactionsOnceImplemented() throws SQLException {
        assertThat(conn.getMetaData().supportsTransactions()).isTrue();
    }

    @Test
    void transactionIsolationDoesNotClaimUnsupportedLevels() throws SQLException {
        final int level = conn.getTransactionIsolation();
        assertThat(conn.getMetaData().supportsTransactionIsolationLevel(level)).isTrue();
        assertThat(conn.getMetaData().getDefaultTransactionIsolation()).isEqualTo(level);
        assertThat(conn.getMetaData().supportsTransactionIsolationLevel(java.sql.Connection.TRANSACTION_NONE))
                .isFalse();
    }

    // ---- retry safety ------------------------------------------------------------------------------------

    @Test
    void transientUnavailableOnBeginIsNotReplayed() throws SQLException {
        conn.setAutoCommit(false);
        failOnce.put("BEGIN", Status.UNAVAILABLE);

        assertThatThrownBy(() -> runQuery("SELECT 1")).isInstanceOf(SQLException.class);
        assertThat(executedSql().stream().filter("BEGIN"::equals).count()).isEqualTo(1);
        assertThat(executedSql()).doesNotContain("SELECT 1");
    }

    @Test
    void transientUnavailableOnCommitSurfacesAsSqlExceptionAndIsNotReplayed() throws SQLException {
        conn.setAutoCommit(false);
        runQuery("SELECT 1");
        failOnce.put("COMMIT", Status.UNAVAILABLE);

        assertThatThrownBy(() -> conn.commit()).isInstanceOf(SQLException.class);
        assertThat(executedSql().stream().filter("COMMIT"::equals).count()).isEqualTo(1);
    }

    @Test
    void uncertainCommitIsNeverReportedAsRollback() throws SQLException {
        conn.setAutoCommit(false);
        runQuery("SELECT 1");
        failOnce.put("COMMIT", Status.UNAVAILABLE);

        assertThatThrownBy(() -> conn.commit()).isInstanceOf(SQLException.class);
        assertThat(executedSql()).doesNotContain("ROLLBACK");
    }

    @Test
    void transientUnavailableOnRollbackIsNotReplayed() throws SQLException {
        conn.setAutoCommit(false);
        runQuery("SELECT 1");
        failOnce.put("ROLLBACK", Status.UNAVAILABLE);

        assertThatThrownBy(() -> conn.rollback()).isInstanceOf(SQLException.class);
        assertThat(executedSql().stream().filter("ROLLBACK"::equals).count()).isEqualTo(1);
    }
}
