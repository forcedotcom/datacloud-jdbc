/**
 * This file is part of https://github.com/forcedotcom/datacloud-jdbc which is released under the
 * Apache 2.0 license. See https://github.com/forcedotcom/datacloud-jdbc/blob/main/LICENSE.txt
 */
package com.salesforce.datacloud.jdbc.core;

import static com.salesforce.datacloud.jdbc.config.DriverVersion.formatDriverInfo;
import static com.salesforce.datacloud.jdbc.exception.QueryExceptionHandler.createException;
import static com.salesforce.datacloud.jdbc.logging.ElapsedLogger.logTimedValue;
import static com.salesforce.datacloud.jdbc.protocol.data.ArrowUtils.toColumnMetaData;

import com.google.protobuf.Empty;
import com.salesforce.datacloud.jdbc.core.metadata.DataCloudResultSetMetaData;
import com.salesforce.datacloud.jdbc.core.partial.DataCloudQueryPolling;
import com.salesforce.datacloud.jdbc.exception.DataCloudJDBCException;
import com.salesforce.datacloud.jdbc.exception.QueryExceptionHandler;
import com.salesforce.datacloud.jdbc.interceptor.NetworkTimeoutInterceptor;
import com.salesforce.datacloud.jdbc.protocol.ChunkRangeIterator;
import com.salesforce.datacloud.jdbc.protocol.QueryResultArrowStream;
import com.salesforce.datacloud.jdbc.protocol.QuerySchemaAccessor;
import com.salesforce.datacloud.jdbc.protocol.RowRangeIterator;
import com.salesforce.datacloud.jdbc.protocol.async.core.AsyncStreamObserverIterator;
import com.salesforce.datacloud.jdbc.protocol.async.core.SyncIteratorAdapter;
import com.salesforce.datacloud.jdbc.protocol.data.ColumnMetadata;
import com.salesforce.datacloud.jdbc.protocol.grpc.QueryAccessGrpcClient;
import com.salesforce.datacloud.jdbc.util.Deadline;
import com.salesforce.datacloud.jdbc.util.JdbcURL;
import com.salesforce.datacloud.jdbc.util.ThrowingJdbcSupplier;
import com.salesforce.datacloud.query.v3.QueryStatus;
import io.grpc.Metadata;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import java.sql.Array;
import java.sql.Blob;
import java.sql.CallableStatement;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.NClob;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLClientInfoException;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLWarning;
import java.sql.SQLXML;
import java.sql.Savepoint;
import java.sql.Statement;
import java.sql.Struct;
import java.time.Duration;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import lombok.AccessLevel;
import lombok.Builder;
import lombok.Getter;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import lombok.val;
import salesforce.cdp.hyperdb.v1.CancelQueryParam;
import salesforce.cdp.hyperdb.v1.HyperServiceGrpc;

@Slf4j
@Builder(access = AccessLevel.PRIVATE)
public class DataCloudConnection implements Connection {
    private final HyperGrpcStubProvider stubProvider;

    private final AtomicBoolean closed = new AtomicBoolean(false);

    // Returned by DatabaseMetadata.getURL().
    private final JdbcURL jdbcUrl;

    // Returned by DatabaseMetadata.getUserName().
    private final String userName;

    @NonNull private final ThrowingJdbcSupplier<String> lakehouseSupplier;

    @NonNull private final ThrowingJdbcSupplier<List<String>> dataspacesSupplier;

    // The timeout used for network operations. This can be used as a last resort safety net to protect against
    // hanging connections. The default is zero which means no timeout.
    @Builder.Default
    private Duration networkTimeout = Duration.ZERO;

    @Getter(AccessLevel.PACKAGE)
    private ConnectionProperties connectionProperties;

    // ---- transaction state --------------------------------------------------------------------------------------
    // The driver opts into server side sessions (v3_session_support) only while autoCommit is false. A block is
    // opened lazily with the first statement and is identified by the opaque session token the server returns.

    /** Setting that opts a query into session (transaction) support on the server. */
    static final String SESSION_SUPPORT_SETTING = "v3_session_support";

    private static final Metadata.Key<String> QUERY_ID_HEADER =
            Metadata.Key.of("x-hyperdb-query-id", Metadata.ASCII_STRING_MARSHALLER);

    private static final Pattern TRANSACTION_CONTROL =
            Pattern.compile("^\\s*(BEGIN|START\\s+TRANSACTION|COMMIT|ROLLBACK|END|ABORT)\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern BLOCK_END =
            Pattern.compile("^\\s*(COMMIT|ROLLBACK|END|ABORT)\\b", Pattern.CASE_INSENSITIVE);

    private static final int CLOSE_ROLLBACK_TIMEOUT_SECONDS = 5;

    private final AtomicBoolean autoCommit = new AtomicBoolean(true);
    private final AtomicReference<String> sessionToken = new AtomicReference<>();
    /** Set when a statement failed inside the open block: the server then ignores everything but ROLLBACK. */
    private final AtomicBoolean blockAborted = new AtomicBoolean(false);

    // Serializes statement execution (and commit / rollback) on this connection: statements of one block must not
    // overlap, the server rejects a statement that is sent before the previous one on the same token completed.
    private final ReentrantLock statementLock = new ReentrantLock();

    /**
     * Creates a DataCloudConnection with the given stub provider, properties, lakehouse supplier, dataspaces supplier, and connection string.
     *
     * For the external-facing JDBC driver, we use JdbcDriverStubProvider as the `stubProvider`.
     * For internal, more flexible uses, we use a custom HyperGrpcStubProvider as the `stubProvider`.
     * The stub provider must be already wired up to set the authentication and tracing interceptors.
     *
     * @param stubProvider The stub provider to use for the connection
     * @param properties The properties to use for the connection
     * @param lakehouseSupplier a supplier that acquires the lakehouse name
     * @param dataspacesSupplier a supplier that acquires available dataspace names
     * @param jdbcUrl The connection URL to use for the connection
     * @return A DataCloudConnection with the given channel and properties
     */
    public static DataCloudConnection of(
            @NonNull HyperGrpcStubProvider stubProvider,
            @NonNull ConnectionProperties properties,
            JdbcURL jdbcUrl,
            String userName,
            @NonNull ThrowingJdbcSupplier<String> lakehouseSupplier,
            @NonNull ThrowingJdbcSupplier<List<String>> dataspacesSupplier)
            throws SQLException {
        return logTimedValue(
                () -> {
                    return DataCloudConnection.builder()
                            .stubProvider(stubProvider)
                            .connectionProperties(properties)
                            .jdbcUrl(jdbcUrl)
                            .userName(userName)
                            .lakehouseSupplier(lakehouseSupplier)
                            .dataspacesSupplier(dataspacesSupplier)
                            .build();
                },
                "DataCloudConnection::of creation",
                log);
    }

    /**
     * Convenience overload without `userName`, `lakehouseSupplier`, `dataspacesSupplier`.
     */
    public static DataCloudConnection of(
            @NonNull HyperGrpcStubProvider stubProvider, @NonNull ConnectionProperties properties, JdbcURL jdbcUrl)
            throws SQLException {
        return of(stubProvider, properties, jdbcUrl, "", () -> "", () -> Arrays.asList());
    }

    /**
     * Initializes a stub with the appropriate interceptors based on the properties and timeout configured in the JDBC Connection.
     * @return the initialized stub
     */
    HyperServiceGrpc.HyperServiceStub getStub() {
        return getStub(false);
    }

    /**
     * Same as {@link #getStub()}; if {@code withoutRetries} is set the stub is based on
     * {@link HyperGrpcStubProvider#getStubWithoutRetries()}.
     */
    HyperServiceGrpc.HyperServiceStub getStub(boolean withoutRetries) {
        HyperServiceGrpc.HyperServiceStub stub =
                withoutRetries ? stubProvider.getStubWithoutRetries() : stubProvider.getStub();

        // Attach headers derived from properties to the stub
        val metadata = deriveHeadersFromProperties(connectionProperties);
        stub = stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata));

        // The interceptor will enforce the network timeout per gRPC call
        if (!networkTimeout.isZero()) {
            stub = stub.withInterceptors(new NetworkTimeoutInterceptor(networkTimeout));
        }

        log.info("Built stub with networkTimeout={}, headers={}", networkTimeout, metadata.keys());
        return stub;
    }

    static Metadata deriveHeadersFromProperties(ConnectionProperties connectionProperties) {
        Metadata metadata = new Metadata();
        metadata.put(Metadata.Key.of("User-Agent", Metadata.ASCII_STRING_MARSHALLER), formatDriverInfo());
        // We always add a workload name, if the property is not set we use the default value
        metadata.put(
                Metadata.Key.of("x-hyperdb-workload", Metadata.ASCII_STRING_MARSHALLER),
                connectionProperties.getWorkload());
        if (!connectionProperties.getExternalClientContext().isEmpty()) {
            metadata.put(
                    Metadata.Key.of("x-hyperdb-external-client-context", Metadata.ASCII_STRING_MARSHALLER),
                    connectionProperties.getExternalClientContext());
        }
        return metadata;
    }

    @Override
    public Statement createStatement() {
        return createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY);
    }

    @Override
    public PreparedStatement prepareStatement(String sql) {
        return getQueryPreparedStatement(sql);
    }

    private DataCloudPreparedStatement getQueryPreparedStatement(String sql) {
        return new DataCloudPreparedStatement(this, sql);
    }

    /**
     * Creates a prepared statement for SQL containing named parameters such as
     * {@code SELECT :accountId}.
     */
    public DataCloudNamedParameterStatement prepareNamedParameterStatement(String sql) {
        return new DataCloudNamedParameterStatement(this, sql);
    }

    /**
     * Retrieves a collection of rows for the specified query within the specified range.
     * <b>Important:</b> Before calling this method, you must ensure that the requested row range is available on the server.
     * Use {@link #waitFor(String, Duration, Predicate)} with an appropriate predicate to wait until the desired number of rows
     * (based on <code>offset</code> and <code>limit</code>) are available for the given <code>queryId</code>.
     * <p>
     * For example, to wait until at least <code>offset + limit</code> rows are available, use a predicate like:
     * <pre>
     *     status -> status.allResultsProduced() || status.getRowCount() >= offset + limit
     * </pre>
     * <p>
     * If you call this method before the specified range of rows are available (e.g., the query is still running and hasn't produced enough rows),
     * or if the query completes without ever producing enough rows, this method will throw a {@link DataCloudJDBCException}.
     * <p>
     * The <code>queryId</code> can be obtained from {@link DataCloudResultSet#getQueryId()} or {@link DataCloudStatement#getQueryId()}.
     *
     * @see #waitFor(String, Duration, Predicate)
     *
     * @param queryId The identifier of the query to fetch results for.
     * @param offset  The starting row offset.
     * @param limit   The maximum number of rows to retrieve.
     * @return A {@link DataCloudResultSet} containing the query results.
     * @throws SQLException if the specified range of rows is not available on the server
     */
    public DataCloudResultSet getRowBasedResultSet(String queryId, long offset, long limit) throws SQLException {
        try {
            log.info("Get row-based result set. queryId={}, offset={}, limit={}", queryId, offset, limit);
            val iterator = RowRangeIterator.of(
                    QueryAccessGrpcClient.of(queryId, getStub()),
                    offset,
                    limit,
                    false,
                    QueryResultArrowStream.OUTPUT_FORMAT);
            val arrowStream = SQLExceptionQueryResultIterator.createSqlExceptionArrowStreamReader(
                    iterator, connectionProperties.isIncludeCustomerDetailInReason(), queryId, null);
            return DataCloudResultSet.of(arrowStream, queryId, ZoneId.systemDefault());
        } catch (StatusRuntimeException ex) {
            throw QueryExceptionHandler.createException(
                    connectionProperties.isIncludeCustomerDetailInReason(), null, queryId, ex);
        }
    }

    /**
     * Retrieves a collection of chunks for the specified query within the specified range.
     * <p>
     * <b>Important:</b> Before calling this method, you must ensure that the requested chunk range is available on the server.
     * Use {@link #waitFor(String, Duration, Predicate)} with an appropriate predicate to wait until the desired number of chunks
     * (based on <code>chunkId</code> and <code>limit</code>) are available for the given <code>queryId</code>.
     * <p>
     * For example, to wait until at least <code>chunkId + limit</code> chunks are available, use a predicate like:
     * <pre>
     *     status -> status.allResultsProduced() || status.getChunkCount() >= chunkId + limit
     * </pre>
     * <p>
     * If you call this method before the specified range of chunks are available (e.g., the query is still running and hasn't produced enough chunks),
     * or if the query completes without ever producing enough chunks, this method will throw a {@link DataCloudJDBCException}.
     * <p>
     * The <code>queryId</code> can be obtained from {@link DataCloudResultSet#getQueryId()} or {@link DataCloudStatement#getQueryId()}.
     *
     * @see #waitFor(String, Duration, Predicate)
     *
     * @param queryId The identifier of the query to fetch results for.
     * @param chunkId The starting chunk offset.
     * @param limit   The maximum number of chunks to retrieve.
     * @return A {@link DataCloudResultSet} containing the query results.
     * @throws SQLException if the specified range of chunks is not available on the server
     */
    public DataCloudResultSet getChunkBasedResultSet(String queryId, long chunkId, long limit) throws SQLException {
        log.info("Get chunk-based result set. queryId={}, chunkId={}, limit={}", queryId, chunkId, limit);
        try {
            val iterator = ChunkRangeIterator.of(
                    QueryAccessGrpcClient.of(queryId, getStub()),
                    chunkId,
                    limit,
                    false,
                    QueryResultArrowStream.OUTPUT_FORMAT);
            val arrowStream = SQLExceptionQueryResultIterator.createSqlExceptionArrowStreamReader(
                    iterator, connectionProperties.isIncludeCustomerDetailInReason(), queryId, null);
            return DataCloudResultSet.of(arrowStream, queryId, ZoneId.systemDefault());
        } catch (StatusRuntimeException ex) {
            throw QueryExceptionHandler.createException(
                    connectionProperties.isIncludeCustomerDetailInReason(), null, queryId, ex);
        }
    }

    public DataCloudResultSet getChunkBasedResultSet(String queryId, long chunkId) throws SQLException {
        return getChunkBasedResultSet(queryId, chunkId, 1);
    }

    public ResultSetMetaData getSchemaForQueryId(String queryId) throws SQLException {
        try {
            val schema = QuerySchemaAccessor.getArrowSchema(QueryAccessGrpcClient.of(queryId, getStub()));
            List<ColumnMetadata> columns = toColumnMetaData(schema.getFields());
            return new DataCloudResultSetMetaData(columns);
        } catch (StatusRuntimeException ex) {
            throw createException(connectionProperties.isIncludeCustomerDetailInReason(), null, queryId, ex);
        } catch (IllegalArgumentException ex) {
            // Thrown by ArrowToHyperTypeMapper for Arrow types the driver does not model.
            throw new SQLException(
                    "Unsupported column type in query schema for queryId=" + queryId + ": " + ex.getMessage(),
                    "0A000",
                    ex);
        }
    }

    /**
     * Waits indefinitely (see {@link Deadline#infinite()}) for the status of the specified query to satisfy the given predicate,
     * polling until the predicate returns true or the query completes.
     * The predicate determines what condition you are waiting for. For example, to wait until at least a certain number of rows are available, use:
     * <pre>
     *     status -> status.allResultsProduced() || status.getRowCount() >= targetRows
     * </pre>
     * Or, to wait for enough chunks:
     * <pre>
     *     status -> status.allResultsProduced() || status.getChunkCount() >= targetChunks
     * </pre>
     *
     * @param queryId The identifier of the query to check
     * @param predicate The condition to check against the query status
     * @return The first status that satisfies the predicate
     * @throws SQLException if the server reports all results produced but the predicate returns false or if the query fails
     * @see #waitFor(String, Duration, Predicate)
     */
    public QueryStatus waitFor(String queryId, Predicate<QueryStatus> predicate) throws SQLException {
        return waitFor(queryId, Deadline.infinite().getRemaining(), predicate);
    }

    /**
     * Waits for the status of the specified query to satisfy the given predicate,
     * polling until the predicate returns true, the query completes, or the timeout is reached.
     * The predicate determines what condition you are waiting for. For example, to wait until at least a certain number of rows are available, use:
     * <pre>
     *     status -> status.allResultsProduced() || status.getRowCount() >= targetRows
     * </pre>
     * Or, to wait for enough chunks:
     * <pre>
     *     status -> status.allResultsProduced() || status.getChunkCount() >= targetChunks
     * </pre>
     *
     * @param queryId The identifier of the query to check
     * @param waitTimeout the maximum time to wait for the predicate to be satisfied before timing out
     * @param predicate The condition to check against the query status
     * @return The first status that satisfies the predicate
     * @throws SQLException if the server reports all results produced but the predicate returns false, if the query fails, or if the timeout is exceeded
     * @see #waitFor(String, Duration, Predicate)
     */
    public QueryStatus waitFor(String queryId, Duration waitTimeout, Predicate<QueryStatus> predicate)
            throws SQLException {
        val deadline = Deadline.of(waitTimeout);
        val stub = getStub().withDeadlineAfter(deadline.getRemaining().toMillis(), TimeUnit.MILLISECONDS);
        return DataCloudQueryPolling.of(
                        QueryAccessGrpcClient.of(queryId, stub),
                        connectionProperties.isIncludeCustomerDetailInReason(),
                        predicate)
                .waitFor();
    }

    /**
     * Sends a command to the server to cancel the query with the specified query id.
     * @param queryId The query id for the query you want to cancel
     */
    public void cancelQuery(String queryId) throws SQLException {
        try {
            val client = QueryAccessGrpcClient.of(queryId, getStub());
            val message = "cancel queryId=" + queryId;
            val asyncIterator = new AsyncStreamObserverIterator<CancelQueryParam, Empty>(message, log);
            client.getStub().cancelQuery(client.getCancelQueryParamBuilder().build(), asyncIterator.getObserver());
            val iterator = new SyncIteratorAdapter<>(asyncIterator);
            // Check hasNext to ensure that the call completes
            val ignored = iterator.hasNext();
        } catch (Exception ex) {
            throw new SQLException("Failed to cancel query, queryId=" + queryId, ex);
        }
    }

    // ---- transaction support ------------------------------------------------------------------------------------

    ReentrantLock getStatementLock() {
        return statementLock;
    }

    /** True if statements currently run inside server side transaction blocks (autoCommit=false). */
    boolean isTransactional() {
        return !autoCommit.get();
    }

    /** The token of the open transaction block or null if there is none. */
    String getSessionToken() {
        return sessionToken.get();
    }

    static boolean isTransactionControl(String sql) {
        return sql != null && TRANSACTION_CONTROL.matcher(sql).find();
    }

    static boolean endsTransactionBlock(String sql) {
        return sql != null && BLOCK_END.matcher(sql).find();
    }

    /**
     * Returns the stub to use for the ExecuteQuery call. If {@code token} is set it carries the token as the
     * x-hyperdb-query-id header. The header must only be sent on ExecuteQuery: follow-up calls attach their own
     * per-query header via {@link QueryAccessGrpcClient}, so this stub is never used for those.
     */
    HyperServiceGrpc.HyperServiceStub getExecuteQueryStub(String token, boolean withoutRetries) {
        val stub = getStub(withoutRetries);
        if (token == null) {
            return stub;
        }
        val headers = new Metadata();
        headers.put(QUERY_ID_HEADER, token);
        return stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
    }

    /**
     * Feeds a status observed for a statement of this connection into the transaction state. Must be called with
     * the statement lock held.
     *
     * <ul>
     *   <li>a status carrying a token always replaces the current token (the server echoes it unchanged while the
     *       block is open, BEGIN introduces it)</li>
     *   <li>a terminal status without token after COMMIT / ROLLBACK ends the block</li>
     *   <li>anything else (errors, running statuses, statuses without token for other statements) keeps the token</li>
     * </ul>
     */
    void observeStatus(salesforce.cdp.hyperdb.v1.QueryStatus status, boolean statementEndsBlock) {
        if (status == null || !isTransactional()) {
            return;
        }
        if (status.hasSessionToken() && !status.getSessionToken().isEmpty()) {
            sessionToken.set(status.getSessionToken());
        } else if (statementEndsBlock && isTerminal(status)) {
            sessionToken.set(null);
        }
    }

    static boolean isTerminal(salesforce.cdp.hyperdb.v1.QueryStatus status) {
        return status.getCompletionStatus() == salesforce.cdp.hyperdb.v1.QueryStatus.CompletionStatus.FINISHED
                || status.getCompletionStatus()
                        == salesforce.cdp.hyperdb.v1.QueryStatus.CompletionStatus.RESULTS_PRODUCED;
    }

    /**
     * Polls the status of a query until all results are produced (the statement completed), feeding every status
     * into the transaction state. Used for transactional statements so the next statement on the same token is not
     * sent while this one is still running.
     */
    void waitForCompletion(String queryId, Deadline deadline, boolean statementEndsBlock) throws SQLException {
        val stub = getStub().withDeadlineAfter(deadline.getRemaining().toMillis(), TimeUnit.MILLISECONDS);
        DataCloudQueryPolling.of(
                        QueryAccessGrpcClient.of(queryId, stub),
                        connectionProperties.isIncludeCustomerDetailInReason(),
                        QueryStatus::allResultsProduced,
                        status -> observeStatus(status, statementEndsBlock))
                .waitFor();
    }

    /** Runs a transaction control statement (BEGIN / COMMIT / ROLLBACK) through a plain statement. */
    private void runControlStatement(String sql, int timeoutSeconds) throws SQLException {
        try (DataCloudStatement statement = new DataCloudStatement(this)) {
            if (timeoutSeconds > 0) {
                statement.setQueryTimeout(timeoutSeconds);
            }
            statement.execute(sql);
        }
    }

    /**
     * Opens a transaction block if autoCommit is off and none is open. Called with the statement lock held before a
     * statement is sent. BEGIN is sent as its own ExecuteQuery.
     */
    void beginIfNeeded(String sql) throws SQLException {
        if (!isTransactional() || sessionToken.get() != null || isTransactionControl(sql)) {
            return;
        }
        runControlStatement("BEGIN", 0);
        if (sessionToken.get() == null) {
            throw new SQLException(
                    "The server did not return a session token for BEGIN, it does not support transactions", "25000");
        }
    }

    /** Records that a statement failed inside the open block (control statements do not count). */
    void markFailure(String sql) {
        if (isTransactional() && sessionToken.get() != null && !isTransactionControl(sql)) {
            blockAborted.set(true);
        }
    }

    /**
     * Hyper answers COMMIT of an aborted block with success but rolls it back. Roll back explicitly and report it,
     * so the caller does not believe its writes were committed.
     */
    private void commitBlock() throws SQLException {
        if (blockAborted.get()) {
            runControlStatement("ROLLBACK", 0);
            blockAborted.set(false);
            throw new SQLException(
                    "The transaction was aborted by an earlier error and has been rolled back, nothing was committed",
                    "40001");
        }
        runControlStatement("COMMIT", 0);
    }

    private void endTransaction(String sql) throws SQLException {
        statementLock.lock();
        try {
            if (sessionToken.get() == null) {
                return;
            }
            if ("COMMIT".equals(sql)) {
                commitBlock();
            } else {
                runControlStatement(sql, 0);
                blockAborted.set(false);
            }
        } finally {
            statementLock.unlock();
        }
    }

    @Override
    public CallableStatement prepareCall(String sql) {
        return null;
    }

    @Override
    public String nativeSQL(String sql) {
        return sql;
    }

    /**
     * Enables or disables auto-commit. With auto-commit disabled every statement runs inside a server side
     * transaction block that is opened lazily with the first statement (as a separate BEGIN) and ended by
     * {@link #commit()} or {@link #rollback()}. Enabling auto-commit while a block is open commits it first.
     */
    @Override
    public void setAutoCommit(boolean autoCommit) throws SQLException {
        statementLock.lock();
        try {
            if (autoCommit == this.autoCommit.get()) {
                return;
            }
            if (autoCommit && sessionToken.get() != null) {
                // JDBC: changing to auto-commit while in a transaction commits it. If that fails we stay in
                // manual commit mode with the block still open.
                commitBlock();
            }
            this.autoCommit.set(autoCommit);
            if (autoCommit) {
                sessionToken.set(null);
            }
        } finally {
            statementLock.unlock();
        }
    }

    @Override
    public boolean getAutoCommit() {
        return autoCommit.get();
    }

    /**
     * Commits the open transaction block. A no-op if no statement ran since the last commit / rollback.
     * An error (including an uncertain outcome such as a lost connection) is reported as SQLException; the driver
     * never retries COMMIT on its own and never reports an uncertain COMMIT as a rollback.
     */
    @Override
    public void commit() throws SQLException {
        if (autoCommit.get()) {
            throw new SQLException("Cannot commit when auto-commit is enabled", "25000");
        }
        endTransaction("COMMIT");
    }

    @Override
    public void rollback() throws SQLException {
        if (autoCommit.get()) {
            throw new SQLException("Cannot rollback when auto-commit is enabled", "25000");
        }
        endTransaction("ROLLBACK");
    }

    @Override
    public void close() {
        if (isClosed()) {
            return;
        }
        rollbackOpenBlockBestEffort();
        try {
            if (closed.compareAndSet(false, true)) {
                stubProvider.close();
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private void rollbackOpenBlockBestEffort() {
        if (sessionToken.get() == null) {
            return;
        }
        boolean locked = false;
        try {
            locked = statementLock.tryLock(CLOSE_ROLLBACK_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            if (locked && sessionToken.get() != null) {
                runControlStatement("ROLLBACK", CLOSE_ROLLBACK_TIMEOUT_SECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while rolling back open transaction on close");
        } catch (Exception | Error e) {
            log.warn("Best-effort rollback of open transaction on close failed", e);
        } finally {
            if (locked) {
                sessionToken.set(null);
                statementLock.unlock();
            }
        }
    }

    @Override
    public boolean isClosed() {
        return closed.get();
    }

    @Override
    public DatabaseMetaData getMetaData() {
        return new DataCloudDatabaseMetadata(this, jdbcUrl, lakehouseSupplier, dataspacesSupplier, userName);
    }

    @Override
    public void setReadOnly(boolean readOnly) {}

    @Override
    public boolean isReadOnly() {
        return false;
    }

    @Override
    public void setCatalog(String catalog) {}

    @Override
    public String getCatalog() {
        return "";
    }

    /**
     * Hyper transactions are snapshot isolated: a transaction keeps reading the same snapshot, so other connections'
     * later commits stay invisible, and a concurrent write to the same row fails with "conflict with concurrent
     * transaction". They are not serializable (write skew is possible) and Hyper rejects
     * {@code BEGIN ISOLATION LEVEL SERIALIZABLE} over gRPC. {@link Connection#TRANSACTION_REPEATABLE_READ} is the closest
     * JDBC level. Hyper's own {@code SHOW transaction_isolation} says "read committed", which understates it.
     * Requesting READ_COMMITTED is accepted because the actual guarantee is at least that strong.
     */
    @Override
    public void setTransactionIsolation(int level) throws SQLException {
        if (level != Connection.TRANSACTION_REPEATABLE_READ && level != Connection.TRANSACTION_READ_COMMITTED) {
            throw new SQLFeatureNotSupportedException(
                    "Only TRANSACTION_REPEATABLE_READ and TRANSACTION_READ_COMMITTED are supported, requested "
                            + "isolation level " + level,
                    "0A000");
        }
    }

    @Override
    public int getTransactionIsolation() {
        return Connection.TRANSACTION_REPEATABLE_READ;
    }

    @Override
    public SQLWarning getWarnings() {
        return null;
    }

    @Override
    public void clearWarnings() {}

    @Override
    public Statement createStatement(int resultSetType, int resultSetConcurrency) {
        return new DataCloudStatement(this);
    }

    @Override
    public PreparedStatement prepareStatement(String sql, int resultSetType, int resultSetConcurrency) {
        return getQueryPreparedStatement(sql);
    }

    @Override
    public CallableStatement prepareCall(String sql, int resultSetType, int resultSetConcurrency) {
        return null;
    }

    @Override
    public Map<String, Class<?>> getTypeMap() {
        return null;
    }

    @Override
    public void setTypeMap(Map<String, Class<?>> map) {}

    @Override
    public void setHoldability(int holdability) {}

    @Override
    public int getHoldability() {
        return 0;
    }

    private static final String SAVEPOINTS_NOT_SUPPORTED = "Savepoints are not supported in Data Cloud query";

    @Override
    public Savepoint setSavepoint() throws SQLException {
        throw new SQLFeatureNotSupportedException(SAVEPOINTS_NOT_SUPPORTED, "0A000");
    }

    @Override
    public Savepoint setSavepoint(String name) throws SQLException {
        throw new SQLFeatureNotSupportedException(SAVEPOINTS_NOT_SUPPORTED, "0A000");
    }

    @Override
    public void rollback(Savepoint savepoint) throws SQLException {
        throw new SQLFeatureNotSupportedException(SAVEPOINTS_NOT_SUPPORTED, "0A000");
    }

    @Override
    public void releaseSavepoint(Savepoint savepoint) throws SQLException {
        throw new SQLFeatureNotSupportedException(SAVEPOINTS_NOT_SUPPORTED, "0A000");
    }

    @Override
    public Statement createStatement(int resultSetType, int resultSetConcurrency, int resultSetHoldability) {
        return null;
    }

    @Override
    public PreparedStatement prepareStatement(
            String sql, int resultSetType, int resultSetConcurrency, int resultSetHoldability) {
        return getQueryPreparedStatement(sql);
    }

    @Override
    public CallableStatement prepareCall(
            String sql, int resultSetType, int resultSetConcurrency, int resultSetHoldability) {
        return null;
    }

    @Override
    public PreparedStatement prepareStatement(String sql, int autoGeneratedKeys) {
        return null;
    }

    @Override
    public PreparedStatement prepareStatement(String sql, int[] columnIndexes) {
        return null;
    }

    @Override
    public PreparedStatement prepareStatement(String sql, String[] columnNames) {
        return null;
    }

    @Override
    public Clob createClob() {
        return null;
    }

    @Override
    public Blob createBlob() {
        return null;
    }

    @Override
    public NClob createNClob() {
        return null;
    }

    @Override
    public SQLXML createSQLXML() {
        return null;
    }

    @Override
    public boolean isValid(int timeout) throws SQLException {
        if (timeout < 0) {
            throw new SQLException(String.format("Invalid timeout value: %d", timeout));
        }
        return !isClosed();
    }

    /**
     * The driver doesn't support any client info properties and thus this method does nothing
     */
    @Override
    public void setClientInfo(String name, String value) {
        return;
    }

    /**
     * The driver doesn't support any client info properties and thus this method does nothing
     */
    @Override
    public void setClientInfo(Properties properties) throws SQLClientInfoException {
        return;
    }

    /**
     * The driver doesn't support any client info properties and thus returns null
     */
    @Override
    public String getClientInfo(String name) {
        return null;
    }
    /**
     * The driver doesn't support any client info properties and thus returns an empty properties object
     */
    @Override
    public Properties getClientInfo() throws SQLException {
        return new Properties();
    }

    @Override
    public Array createArrayOf(String typeName, Object[] elements) {
        return null;
    }

    @Override
    public Struct createStruct(String typeName, Object[] attributes) {
        return null;
    }

    @Override
    public void setSchema(String schema) {}

    @Override
    public String getSchema() {
        return "";
    }

    @Override
    public void abort(Executor executor) {}

    /**
     * Set the network timeout for network operations in this connection. This is a safety net to protect against hanging connections.
     * To enforce a query timeout rather use {@link DataCloudStatement#setQueryTimeout(int)}.
     * A too low network timeout might cause the JDBC driver to fail to operate properly.
     * @param executor This will be ignored
     * @param milliseconds The network timeout in milliseconds.
     */
    @Override
    public void setNetworkTimeout(Executor executor, int milliseconds) {
        networkTimeout = Duration.ofMillis(milliseconds);
    }

    /**
     * Returns the network timeout for this connection.
     * @return The network timeout for this connection in milliseconds.
     */
    @Override
    public int getNetworkTimeout() {
        return (int) networkTimeout.toMillis();
    }

    @Override
    public <T> T unwrap(Class<T> iface) throws SQLException {
        if (!iface.isInstance(this)) {
            throw new SQLException(this.getClass().getName() + " not unwrappable from " + iface.getName());
        }
        return (T) this;
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) {
        return iface.isInstance(this);
    }
}
