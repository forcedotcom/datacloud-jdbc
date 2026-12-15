/**
 * This file is part of https://github.com/forcedotcom/datacloud-jdbc which is released under the
 * Apache 2.0 license. See https://github.com/forcedotcom/datacloud-jdbc/blob/main/LICENSE.txt
 */
package com.salesforce.datacloud.jdbc.core;

import static com.salesforce.datacloud.jdbc.logging.ElapsedLogger.logTimedValue;

import com.salesforce.datacloud.jdbc.exception.QueryExceptionHandler;
import com.salesforce.datacloud.jdbc.protocol.*;
import com.salesforce.datacloud.jdbc.util.QueryTimeout;
import com.salesforce.datacloud.jdbc.util.SqlErrorCodes;
import com.salesforce.datacloud.query.v3.QueryStatus;
import io.grpc.StatusRuntimeException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLWarning;
import java.sql.Statement;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.ZoneId;
import java.util.HashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import lombok.val;
import salesforce.cdp.hyperdb.v1.QueryParam;
import salesforce.cdp.hyperdb.v1.ResultRange;

@Slf4j
public class DataCloudStatement implements Statement, AutoCloseable {
    @Getter
    protected final DataCloudConnection connection;

    protected ResultSet resultSet;

    protected static final String NOT_SUPPORTED_IN_DATACLOUD_QUERY = "Feature is not supported in Data Cloud query";
    protected static final String BATCH_EXECUTION_IS_NOT_SUPPORTED =
            "Batch execution is not supported in Data Cloud query";
    protected static final String CHANGE_FETCH_DIRECTION_IS_NOT_SUPPORTED = "Changing fetch direction is not supported";

    protected StatementProperties statementProperties;

    /**
     * The target maximum number of rows for a query. The default means disabled.
     */
    @Getter(AccessLevel.PACKAGE)
    private int targetMaxRows = 0;

    /**
     * The target maximum number of bytes per RPC response. This is only relevant when `targetMaxRows > 0`.
     * The default means disabled.
     */
    @Getter(AccessLevel.PACKAGE)
    private int targetMaxBytes = 0;

    public DataCloudStatement(@NonNull DataCloudConnection connection) {
        this.connection = connection;
        this.statementProperties = connection.getConnectionProperties().getStatementProperties();
    }

    /**
     * Resolves the session timezone from query settings.
     * Uses PostgreSQL standard time zone ID format (e.g., "America/New_York", "Asia/Tokyo").
     *
     * Precedence:
     * 1. Query setting "time_zone" if present
     * 2. System default as fallback
     *
     * @return The resolved ZoneId for this session, never null
     */
    protected ZoneId resolveSessionTimeZone() throws SQLException {
        val querySettings = statementProperties.getQuerySettings();
        if (querySettings == null) {
            return ZoneId.systemDefault();
        }

        String timezoneSetting = querySettings.get("time_zone");
        if (timezoneSetting != null && !timezoneSetting.trim().isEmpty()) {
            try {
                return ZoneId.of(timezoneSetting);
            } catch (DateTimeException e) {
                throw new SQLException(
                        "Invalid timezone setting '" + timezoneSetting + "': " + e.getMessage(), "22023", e);
            }
        }

        return ZoneId.systemDefault();
    }

    protected QueryParam.Builder getQueryParamBuilder(
            String sql, QueryTimeout queryTimeout, QueryParam.TransferMode transferMode) throws SQLException {
        val builder = QueryParam.newBuilder()
                .setSql(sql)
                .setOutputFormat(QueryResultArrowStream.OUTPUT_FORMAT)
                .setTransferMode(transferMode);

        val querySettings = new HashMap<>(statementProperties.getQuerySettings());
        if (!queryTimeout.getServerQueryTimeout().isZero()) {
            querySettings.put(
                    "query_timeout", queryTimeout.getServerQueryTimeout().toMillis() + "ms");
        }
        if (connection.isTransactional()) {
            // Opt into server side sessions, see DataCloudConnection#observeStatus.
            // never override a value the user set explicitly
            querySettings.putIfAbsent(DataCloudConnection.SESSION_SUPPORT_SETTING, "true");
            val token = connection.getSessionToken();
            if (token != null) {
                builder.setSessionToken(token);
            }
        }
        if (!querySettings.isEmpty()) {
            builder.putAllSettings(querySettings);
        }

        return builder;
    }

    /**
     * Single per-execution handle. Exposes the proto status via {@link QueryHandle#getQueryStatus()}
     * (used internally for query-id extraction and exception reporting) and the wrapper status via
     * {@link QueryHandle#getStatus()} (used by the public {@link #getQueryStatus()} accessor).
     */
    @Getter
    protected QueryHandle queryHandle;

    /**
     * Latest wrapper status observed by this statement on the async path. Updated from
     * {@link #getResultSet()} after {@link DataCloudConnection#waitFor}, and read by the async
     * path's anonymous {@link QueryHandle} via {@link QueryHandle#getStatus()}. Null on the
     * adaptive path, where the wrapper is derived from the iterator's proto on each read.
     */
    private final AtomicReference<QueryStatus> asyncLatestStatus = new AtomicReference<>();

    /** Set on the adaptive path; null on the async path. Used by {@link #getResultSet()}. */
    private QueryResultIterator adaptiveIterator;

    /** Affected rows of the last statement or -1 if it produced a result set / nothing was executed. */
    private long updateCount = -1;

    private static final String NO_RESULT_SET = "The statement did not produce a result set";

    private void assertQueryExecuted() throws SQLException {
        if (queryHandle == null) {
            throw new SQLException("a query was not executed before attempting to access results");
        }
    }

    /**
     * @return The Data Cloud query id of the last executed query from this statement.
     * @throws SQLException throws an exception if a query has not been executed from this statement
     */
    public String getQueryId() throws SQLException {
        assertQueryExecuted();
        return queryHandle.getQueryStatus().getQueryId();
    }

    /**
     * Returns the most recent {@link QueryStatus} observed by this statement for the last executed query.
     *
     * <p>This is a non-blocking accessor that reflects what the driver has already seen via the
     * {@code ExecuteQuery} streaming response or, for async queries, via a previous
     * {@link DataCloudConnection#waitFor} call made by the driver. It issues no additional RPCs.
     *
     * <p>Guarantees:
     * <ul>
     *   <li>After {@link #executeQuery(String)} completes and the caller has iterated the
     *       {@link ResultSet} to completion ({@code next()} returns {@code false}), the returned
     *       status is terminal ({@code FINISHED} or {@code RESULTS_PRODUCED}) with
     *       {@link QueryStatus#getExecutionStatistics()} populated when the server supplied it.</li>
     *   <li>For queries launched via {@link #executeAsyncQuery(String)}, the status reflects the
     *       initial server response until the caller either retrieves results via {@link #getResultSet()}
     *       (which waits for completion) or independently calls
     *       {@link DataCloudConnection#waitFor(String, java.util.function.Predicate)}.</li>
     * </ul>
     *
     * @return the latest observed wrapper {@link QueryStatus}; never {@code null} once a query has been executed.
     * @throws SQLException if a query has not been executed from this statement.
     */
    public QueryStatus getQueryStatus() throws SQLException {
        assertQueryExecuted();
        return queryHandle.getStatus();
    }

    @Override
    public boolean execute(String sql) throws SQLException {
        log.debug("Entering execute");
        try {
            executeAdaptiveQuery(sql, false);
        } catch (StatusRuntimeException ex) {
            String queryId = null;
            if (queryHandle != null && queryHandle.getQueryStatus() != null) {
                queryId = queryHandle.getQueryStatus().getQueryId();
            }
            val includeCustomerDetail = connection.getConnectionProperties().isIncludeCustomerDetailInReason();
            throw QueryExceptionHandler.createException(includeCustomerDetail, sql, queryId, ex);
        }
        // True only if the first result is a result set (JDBC); otherwise getUpdateCount() has the affected rows.
        return adaptiveIterator != null;
    }

    @Override
    public ResultSet executeQuery(String sql) throws SQLException {
        log.debug("Entering executeQuery");
        val includeCustomerDetail = connection.getConnectionProperties().isIncludeCustomerDetailInReason();
        try {
            val sessionZone = resolveSessionTimeZone();
            val iterator = executeAdaptiveQuery(sql, false);
            if (adaptiveIterator == null) {
                throw new SQLException(
                        NO_RESULT_SET + ", use executeUpdate or execute for statements that do not return rows",
                        "HY000");
            }
            // Resolve queryId once before allocator construction so a throw between arrowStream
            // creation and DataCloudResultSet.of can't strand the allocator outside its try/catch.
            val queryId = iterator.getQueryStatus().getQueryId();
            val arrowStream = SQLExceptionQueryResultIterator.createSqlExceptionArrowStreamReader(
                    iterator, includeCustomerDetail, queryId, sql);
            resultSet = DataCloudResultSet.of(arrowStream, queryId, sessionZone);
            log.info(
                    "executeAdaptiveQuery completed. queryId={}, sessionZone={}",
                    queryHandle.getQueryStatus().getQueryId(),
                    sessionZone);
            return resultSet;
        } catch (StatusRuntimeException ex) {
            String queryId = null;
            if (queryHandle != null && queryHandle.getQueryStatus() != null) {
                queryId = queryHandle.getQueryStatus().getQueryId();
            }
            throw QueryExceptionHandler.createException(includeCustomerDetail, sql, queryId, ex);
        }
    }

    /**
     * Runs the statement. Sets {@link #adaptiveIterator} only if the statement produced a result set; otherwise
     * {@link #updateCount} holds the affected rows. In a transaction (autoCommit=false) the statement runs under the
     * connection's statement lock, BEGIN is sent first if needed, ExecuteQuery is never retried and the statement is
     * run to completion before returning so the next statement can reuse the session token.
     */
    private QueryResultIterator executeAdaptiveQuery(String sql, boolean forWrite) throws SQLException {
        resultSet = null;
        adaptiveIterator = null;
        updateCount = -1;
        val transactional = connection.isTransactional();
        val lock = connection.getStatementLock();
        if (transactional) {
            lock.lock();
        }
        try {
            if (transactional) {
                connection.beginIfNeeded(sql);
            }
            return executeAdaptiveQueryLocked(sql, transactional, forWrite);
        } catch (SQLException | RuntimeException e) {
            connection.markFailure(sql);
            throw e;
        } finally {
            if (transactional) {
                lock.unlock();
            }
        }
    }

    private QueryResultIterator executeAdaptiveQueryLocked(String sql, boolean transactional, boolean forWrite)
            throws SQLException {
        val queryTimeout = QueryTimeout.of(
                statementProperties.getQueryTimeout(), statementProperties.getQueryTimeoutLocalEnforcementDelay());
        val paramBuilder = getQueryParamBuilder(sql, queryTimeout, QueryParam.TransferMode.ADAPTIVE);
        if (targetMaxRows > 0) {
            val range = ResultRange.newBuilder().setRowLimit(targetMaxRows).setByteLimit(targetMaxBytes);
            paramBuilder.setResultRange(range);
            log.info("setting row limit query. maxRows={}, maxBytes={}", (long) targetMaxRows, (long) targetMaxBytes);
        }
        QueryParam queryParam = paramBuilder.build();

        val stub = connection
                .getStub()
                .withDeadlineAfter(
                        queryTimeout.getLocalDeadline().getRemaining().toMillis(), TimeUnit.MILLISECONDS);
        // The initial ExecuteQuery must not be replayed by the channel retry policy if it carries a session token or
        // changes data. The token header is attached to that call only, follow-up calls use `stub`.
        val noRetry = transactional || forWrite;
        val executeStub = noRetry
                ? connection
                        .getExecuteQueryStub(transactional ? connection.getSessionToken() : null, true)
                        .withDeadlineAfter(
                                queryTimeout.getLocalDeadline().getRemaining().toMillis(), TimeUnit.MILLISECONDS)
                : stub;
        val iterator = QueryResultIterator.of(stub, executeStub, queryParam);
        queryHandle = new QueryHandle() {
            @Override
            public salesforce.cdp.hyperdb.v1.QueryStatus getQueryStatus() {
                return iterator.getQueryStatus();
            }

            @Override
            public QueryStatus getStatus() throws SQLException {
                val proto = iterator.getQueryStatus();
                return proto == null ? null : QueryStatus.of(proto);
            }
        };
        // Ensure query status is initialized. For statements without a result set this also drives the statement to
        // completion, we must never fetch results for them (the server rejects GetQueryResult).
        val hasResult = iterator.hasNext();
        val proto = iterator.getQueryStatus();
        if (transactional) {
            val endsBlock = DataCloudConnection.endsTransactionBlock(sql);
            connection.observeStatus(proto, endsBlock);
            if (proto != null && !DataCloudConnection.isTerminal(proto)) {
                connection.waitForCompletion(proto.getQueryId(), queryTimeout.getLocalDeadline(), endsBlock);
            }
        }
        if (hasResult) {
            adaptiveIterator = iterator;
        } else {
            updateCount = proto == null ? 0 : proto.getRowCount();
        }
        return iterator;
    }

    protected void executeAsyncQueryInternal(String sql) throws SQLException {
        resultSet = null;
        adaptiveIterator = null;
        updateCount = -1;
        val transactional = connection.isTransactional();
        val lock = connection.getStatementLock();
        if (transactional) {
            lock.lock();
        }
        try {
            if (transactional) {
                connection.beginIfNeeded(sql);
            }
            executeAsyncQueryLocked(sql, transactional);
        } catch (SQLException | RuntimeException e) {
            connection.markFailure(sql);
            throw e;
        } finally {
            if (transactional) {
                lock.unlock();
            }
        }
    }

    private void executeAsyncQueryLocked(String sql, boolean transactional) throws SQLException {
        val includeCustomerDetail = connection.getConnectionProperties().isIncludeCustomerDetailInReason();
        try {
            val queryTimeout = QueryTimeout.of(
                    statementProperties.getQueryTimeout(), statementProperties.getQueryTimeoutLocalEnforcementDelay());
            val paramBuilder = getQueryParamBuilder(sql, queryTimeout, QueryParam.TransferMode.ASYNC);
            QueryParam queryParam = paramBuilder.build();
            val stub = connection
                    .getStub()
                    .withDeadlineAfter(
                            queryTimeout.getLocalDeadline().getRemaining().toMillis(), TimeUnit.MILLISECONDS);
            val executeStub = transactional
                    ? connection
                            .getExecuteQueryStub(connection.getSessionToken(), true)
                            .withDeadlineAfter(
                                    queryTimeout
                                            .getLocalDeadline()
                                            .getRemaining()
                                            .toMillis(),
                                    TimeUnit.MILLISECONDS)
                    : stub;

            // We set the deadline based off the query timeout here as the server-side doesn't properly enforce
            // the query timeout during the initial compilation phase. By setting the deadline, we can ensure
            // that the query timeout is enforced also when the server hangs during compilation.
            val handle = AsyncQueryAccessHandle.of(executeStub, queryParam);
            if (transactional) {
                val endsBlock = DataCloudConnection.endsTransactionBlock(sql);
                connection.observeStatus(handle.getLatestStatus(), endsBlock);
                // Must wait for each transactional statement to complete (failures of async statements surface on
                // the follow-up calls), and before the next statement uses the token.
                if (!DataCloudConnection.isTerminal(handle.getLatestStatus())) {
                    connection.waitForCompletion(
                            handle.getQueryStatus().getQueryId(), queryTimeout.getLocalDeadline(), endsBlock);
                }
            }
            // Seed the observable wrapper from the initial proto so callers see a non-null wrapper
            // before the result set is consumed.
            asyncLatestStatus.set(QueryStatus.of(handle.getQueryStatus()));
            queryHandle = new QueryHandle() {
                @Override
                public salesforce.cdp.hyperdb.v1.QueryStatus getQueryStatus() {
                    return handle.getQueryStatus();
                }

                @Override
                public QueryStatus getStatus() {
                    return asyncLatestStatus.get();
                }
            };
            log.info(
                    "executeAsyncQuery completed. queryId={}",
                    queryHandle.getQueryStatus().getQueryId());
        } catch (StatusRuntimeException ex) {
            String queryId = null;
            if (queryHandle != null && queryHandle.getQueryStatus() != null) {
                queryId = queryHandle.getQueryStatus().getQueryId();
            }
            throw QueryExceptionHandler.createException(includeCustomerDetail, sql, queryId, ex);
        }
    }

    public DataCloudStatement executeAsyncQuery(String sql) throws SQLException {
        executeAsyncQueryInternal(sql);
        return this;
    }

    @Override
    public int executeUpdate(String sql) throws SQLException {
        log.debug("Entering executeUpdate");
        return executeUpdateInternal(sql);
    }

    /** Runs a statement that must not return a result set and returns the number of affected rows. */
    protected int executeUpdateInternal(String sql) throws SQLException {
        try {
            executeAdaptiveQuery(sql, true);
        } catch (StatusRuntimeException ex) {
            String queryId = null;
            if (queryHandle != null && queryHandle.getQueryStatus() != null) {
                queryId = queryHandle.getQueryStatus().getQueryId();
            }
            val includeCustomerDetail = connection.getConnectionProperties().isIncludeCustomerDetailInReason();
            throw QueryExceptionHandler.createException(includeCustomerDetail, sql, queryId, ex);
        }
        if (adaptiveIterator != null) {
            adaptiveIterator = null;
            throw new SQLException("executeUpdate produced a result set, use executeQuery or execute instead", "HY000");
        }
        return (int) Math.min(updateCount, Integer.MAX_VALUE);
    }

    /**
     * Closes the statement and releases any resources associated with it. Might cancel the query
     * if it was not yet completed.
     *
     * @throws SQLException
     */
    @Override
    public void close() throws SQLException {
        log.debug("Entering close");
        if (resultSet != null) {
            resultSet.close();
            resultSet = null;
        }
        log.debug("Exiting close");
    }

    @Override
    public int getMaxFieldSize() {
        return 0;
    }

    @Override
    public void setMaxFieldSize(int max) {}

    public void clearResultSetConstraints() throws SQLException {
        targetMaxRows = 0;
        targetMaxBytes = 0;
    }

    /**
     * Sets the constraints that would limit the number of rows and overall bytes in any ResultSet object generated by this Statement.
     * This is used to tell the database the maximum number of rows and bytes to return, you may get less than expected because of this.
     *
     * @param maxRows The maximum number of rows a ResultSet can have, zero means there is no limit.
     * @param maxBytes The maximum byte size a ResultSet can be,
     *                 must fall in the range {@link RowRangeIterator#HYPER_MIN_ROW_LIMIT_BYTE_SIZE}
     *                 and {@link RowRangeIterator#HYPER_MAX_ROW_LIMIT_BYTE_SIZE}
     * @throws SQLException If the target maximum byte size is outside the aforementioned range
     */
    public void setResultSetConstraints(int maxRows, int maxBytes) throws SQLException {
        if (maxRows < 0) {
            throw new SQLException(
                    "setResultSetConstraints maxRows must be set to 0 to be disabled but was " + maxRows);
        }

        if (maxBytes < RowRangeIterator.HYPER_MIN_ROW_LIMIT_BYTE_SIZE
                || maxBytes > RowRangeIterator.HYPER_MAX_ROW_LIMIT_BYTE_SIZE) {
            throw new SQLException(String.format(
                    "The specified maxBytes (%d) must satisfy the following constraints: %d >= x >= %d",
                    maxBytes,
                    RowRangeIterator.HYPER_MIN_ROW_LIMIT_BYTE_SIZE,
                    RowRangeIterator.HYPER_MAX_ROW_LIMIT_BYTE_SIZE));
        }

        targetMaxRows = maxRows;
        targetMaxBytes = maxBytes;
    }

    /**
     * @see DataCloudStatement#setResultSetConstraints
     * @param maxRows The target maximum number of rows a ResultSet can have, zero means there is no limit.
     */
    public void setResultSetConstraints(int maxRows) throws SQLException {
        setResultSetConstraints(maxRows, RowRangeIterator.HYPER_MAX_ROW_LIMIT_BYTE_SIZE);
    }

    @Override
    public int getMaxRows() {
        return 0;
    }

    @Override
    public void setMaxRows(int max) {}

    @Override
    public void setEscapeProcessing(boolean enable) {}

    /**
     * @return The query timeout for this statement in seconds.
     */
    @Override
    public int getQueryTimeout() {
        return (int) statementProperties.getQueryTimeout().getSeconds();
    }

    /**
     * Sets the query timeout for this statement. A zero or negative value is interpreted as infinite timeout.
     * @param seconds The query timeout in seconds.
     */
    @Override
    public void setQueryTimeout(int seconds) {
        // We use the ``withQueryTimeout`` method to create a new statement properties object with the updated timeout
        // to avoid changing the shared object with the default connection query timeout.
        if (seconds <= 0) {
            statementProperties = statementProperties.withQueryTimeout(Duration.ZERO);
        } else {
            statementProperties = statementProperties.withQueryTimeout(Duration.ofSeconds(seconds));
        }
    }

    /**
     * Cancels the most recently executed query from this statement.
     */
    @Override
    public void cancel() throws SQLException {
        if (queryHandle == null) {
            log.warn("There was no in-progress query registered with this statement to cancel");
            return;
        }

        connection.cancelQuery(getQueryId());
    }

    @Override
    public SQLWarning getWarnings() {
        return null;
    }

    @Override
    public void clearWarnings() {}

    @Override
    public void setCursorName(String name) {}

    @Override
    public ResultSet getResultSet() throws SQLException {
        assertQueryExecuted();
        if (updateCount >= 0 && resultSet == null) {
            // The last statement produced no result set (write / DDL / transaction control).
            return null;
        }
        val includeCustomerDetail = connection.getConnectionProperties().isIncludeCustomerDetailInReason();
        try {
            val sessionZone = resolveSessionTimeZone();
            return logTimedValue(
                    () -> {
                        if (resultSet == null && adaptiveIterator != null) {
                            // Resolve queryId once before allocator construction; see executeQuery
                            // above for the same hoist.
                            val queryId = adaptiveIterator.getQueryStatus().getQueryId();
                            val arrowStream = SQLExceptionQueryResultIterator.createSqlExceptionArrowStreamReader(
                                    adaptiveIterator, includeCustomerDetail, queryId, null);
                            resultSet = DataCloudResultSet.of(arrowStream, queryId, sessionZone);
                        } else if (resultSet == null) {
                            log.warn(
                                    "Prefer acquiring async result sets from helper methods DataCloudConnection::getChunkBasedResultSet and DataCloudConnection::getRowBasedResultSet. We will wait for the query's results to be produced in their entirety before returning a result set.");
                            val status = connection.waitFor(
                                    queryHandle.getQueryStatus().getQueryId(), QueryStatus::allResultsProduced);
                            // Update the observable wrapper so later getQueryStatus() reflects the
                            // terminal status (including execution stats). The async-path anonymous
                            // QueryHandle reads from this same AtomicReference.
                            asyncLatestStatus.set(status);
                            resultSet = connection.getChunkBasedResultSet(
                                    queryHandle.getQueryStatus().getQueryId(), 0, status.getChunkCount());
                        }
                        log.info(
                                "resultSet created for queryId={}",
                                queryHandle.getQueryStatus().getQueryId());
                        return resultSet;
                    },
                    "getResultSet",
                    log);
        } catch (StatusRuntimeException ex) {
            if (ex.getStatus().getCode() == io.grpc.Status.Code.FAILED_PRECONDITION
                    && String.valueOf(ex.getStatus().getDescription()).contains("has not produced a schema")) {
                return null;
            }
            throw QueryExceptionHandler.createException(
                    includeCustomerDetail, null, queryHandle.getQueryStatus().getQueryId(), ex);
        }
    }

    @Override
    public int getUpdateCount() {
        return (int) Math.min(updateCount, Integer.MAX_VALUE);
    }

    @Override
    public boolean getMoreResults() {
        // A statement has at most one result: moving past it consumes the update count.
        updateCount = -1;
        return false;
    }

    @Override
    public void setFetchDirection(int direction) throws SQLException {
        throw new SQLException(CHANGE_FETCH_DIRECTION_IS_NOT_SUPPORTED, SqlErrorCodes.FEATURE_NOT_SUPPORTED);
    }

    @Override
    public int getFetchDirection() throws SQLException {
        assertQueryExecuted();
        return resultSet.getFetchDirection();
    }

    @Override
    public void setFetchSize(int rows) {}

    @Override
    public int getFetchSize() {
        return 0;
    }

    @Override
    public int getResultSetConcurrency() throws SQLException {
        assertQueryExecuted();
        return resultSet.getConcurrency();
    }

    @Override
    public int getResultSetType() throws SQLException {
        assertQueryExecuted();
        return resultSet.getType();
    }

    @Override
    public void addBatch(String sql) throws SQLException {
        throw new SQLFeatureNotSupportedException(
                BATCH_EXECUTION_IS_NOT_SUPPORTED, SqlErrorCodes.FEATURE_NOT_SUPPORTED);
    }

    @Override
    public void clearBatch() throws SQLException {
        throw new SQLFeatureNotSupportedException(
                BATCH_EXECUTION_IS_NOT_SUPPORTED, SqlErrorCodes.FEATURE_NOT_SUPPORTED);
    }

    @Override
    public int[] executeBatch() throws SQLException {
        throw new SQLFeatureNotSupportedException(
                BATCH_EXECUTION_IS_NOT_SUPPORTED, SqlErrorCodes.FEATURE_NOT_SUPPORTED);
    }

    @Override
    public boolean getMoreResults(int current) {
        updateCount = -1;
        return false;
    }

    @Override
    public ResultSet getGeneratedKeys() {
        return null;
    }

    @Override
    public int executeUpdate(String sql, int autoGeneratedKeys) throws SQLException {
        throw new SQLException(BATCH_EXECUTION_IS_NOT_SUPPORTED, SqlErrorCodes.FEATURE_NOT_SUPPORTED);
    }

    @Override
    public int executeUpdate(String sql, int[] columnIndexes) throws SQLException {
        throw new SQLException(BATCH_EXECUTION_IS_NOT_SUPPORTED, SqlErrorCodes.FEATURE_NOT_SUPPORTED);
    }

    @Override
    public int executeUpdate(String sql, String[] columnNames) throws SQLException {
        throw new SQLException(BATCH_EXECUTION_IS_NOT_SUPPORTED, SqlErrorCodes.FEATURE_NOT_SUPPORTED);
    }

    @Override
    public boolean execute(String sql, int autoGeneratedKeys) throws SQLException {
        throw new SQLException(BATCH_EXECUTION_IS_NOT_SUPPORTED, SqlErrorCodes.FEATURE_NOT_SUPPORTED);
    }

    @Override
    public boolean execute(String sql, int[] columnIndexes) throws SQLException {
        throw new SQLException(BATCH_EXECUTION_IS_NOT_SUPPORTED, SqlErrorCodes.FEATURE_NOT_SUPPORTED);
    }

    @Override
    public boolean execute(String sql, String[] columnNames) throws SQLException {
        throw new SQLException(BATCH_EXECUTION_IS_NOT_SUPPORTED, SqlErrorCodes.FEATURE_NOT_SUPPORTED);
    }

    @Override
    public int getResultSetHoldability() {
        return 0;
    }

    @Override
    public boolean isClosed() {
        return false;
    }

    @Override
    public void setPoolable(boolean poolable) {}

    @Override
    public boolean isPoolable() {
        return false;
    }

    @Override
    public void closeOnCompletion() {}

    @Override
    public boolean isCloseOnCompletion() {
        return false;
    }

    @Override
    public <T> T unwrap(Class<T> iFace) throws SQLException {
        if (iFace.isInstance(this)) {
            return iFace.cast(this);
        }
        throw new SQLException("Cannot unwrap to " + iFace.getName());
    }

    @Override
    public boolean isWrapperFor(Class<?> iFace) {
        return iFace.isInstance(this);
    }
}
