/**
 * This file is part of https://github.com/forcedotcom/datacloud-jdbc which is released under the
 * Apache 2.0 license. See https://github.com/forcedotcom/datacloud-jdbc/blob/main/LICENSE.txt
 */
package com.salesforce.datacloud.jdbc.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import lombok.SneakyThrows;
import lombok.val;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Statement level write semantics: affected row counts, execute()/getResultSet()/getUpdateCount()
 * contract, the transaction token and opt-in setting on the wire, and server failures inside a block.
 * Uses {@link FakeTransactionalHyperServer}, so no hyperd is required.
 */
class DataCloudStatementWriteTest {
    private FakeTransactionalHyperServer server;

    @BeforeEach
    void setUp() {
        server = new FakeTransactionalHyperServer();
    }

    @AfterEach
    @SneakyThrows
    void tearDown() {
        server.close();
    }

    // ---------------------------------------------------------------- affected row counts

    @Test
    @SneakyThrows
    void executeUpdateInsertReturnsFromStatusRowCount() {
        // the real server reports affected rows in QueryStatus.row_count
        server.respondWith(p -> FakeTransactionalHyperServer.writeWithRowCount(null, 3));
        try (val conn = server.connection(false);
                val stmt = conn.createStatement()) {
            assertThat(stmt.executeUpdate("INSERT INTO t VALUES (1),(2),(3)")).isEqualTo(3);
        }
    }

    @Test
    @SneakyThrows
    void executeUpdateUpdateAndDeleteReturnAffectedRowsCounts() {
        server.respondWith(p -> p.getSql().startsWith("UPDATE")
                ? FakeTransactionalHyperServer.writeWithRowCount(null, 2)
                : FakeTransactionalHyperServer.writeWithRowCount(null, 4));
        try (val conn = server.connection(false);
                val stmt = conn.createStatement()) {
            assertThat(stmt.executeUpdate("UPDATE t SET a = 1")).isEqualTo(2);
            assertThat(stmt.executeUpdate("DELETE FROM t")).isEqualTo(4);
        }
    }

    @Test
    @SneakyThrows
    void executeUpdateDdlWithStatusOnlyReturnsZero() {
        server.respondWith(p -> FakeTransactionalHyperServer.statusOnly(null));
        try (val conn = server.connection(false);
                val stmt = conn.createStatement()) {
            assertThat(stmt.executeUpdate("CREATE TABLE t (a int)")).isEqualTo(0);
        }
    }

    @Test
    @SneakyThrows
    void executeUpdateRejectsStatementThatProducesAResultSet() {
        // JDBC: executeUpdate must throw if the statement returns a ResultSet
        try (val conn = server.connection(false);
                val stmt = conn.createStatement()) {
            assertThatThrownBy(() -> stmt.executeUpdate("SELECT 1"))
                    .isInstanceOf(SQLException.class)
                    .hasMessageNotContaining("not supported in Data Cloud query");
        }
    }

    // ---------------------------------------------------------------- execute / getUpdateCount / getResultSet

    @Test
    @SneakyThrows
    void executeReturnsFalseForInsertAndExposesUpdateCountOnce() {
        server.respondWith(p -> FakeTransactionalHyperServer.writeWithRowCount(null, 3));
        try (val conn = server.connection(false);
                val stmt = conn.createStatement()) {
            assertThat(stmt.execute("INSERT INTO t VALUES (1),(2),(3)")).isFalse();
            assertThat(stmt.getResultSet()).isNull();
            assertThat(stmt.getUpdateCount()).isEqualTo(3);
            // JDBC: getMoreResults() moves on; afterwards the count is consumed
            assertThat(stmt.getMoreResults()).isFalse();
            assertThat(stmt.getUpdateCount()).isEqualTo(-1);
        }
    }

    @Test
    @SneakyThrows
    void executeReturnsFalseForUpdateDeleteBeginAndCommit() {
        server.respondWith(p -> {
            val sql = p.getSql();
            if (sql.startsWith("UPDATE")) {
                return FakeTransactionalHyperServer.writeWithRowCount(null, 1);
            } else if (sql.startsWith("DELETE")) {
                return FakeTransactionalHyperServer.writeWithRowCount(null, 1);
            }
            return FakeTransactionalHyperServer.statusOnly(null);
        });
        try (val conn = server.connection(false);
                val stmt = conn.createStatement()) {
            for (val sql : new String[] {"UPDATE t SET a=1", "DELETE FROM t", "BEGIN", "COMMIT"}) {
                assertThat(stmt.execute(sql)).as(sql).isFalse();
                assertThat(stmt.getResultSet()).as(sql).isNull();
            }
        }
    }

    @Test
    @SneakyThrows
    void executeReturnsTrueForSelectWithResultSetAndUpdateCountIsMinusOne() {
        try (val conn = server.connection(false);
                val stmt = conn.createStatement()) {
            assertThat(stmt.execute("SELECT 1")).isTrue();
            assertThat(stmt.getUpdateCount()).isEqualTo(-1);
            assertThat(stmt.getResultSet()).isNotNull();
        }
    }

    @Test
    @SneakyThrows
    void updateCountResetsToMinusOneWhenAQueryFollowsAWrite() {
        try (val conn = server.connection(false);
                val stmt = conn.createStatement()) {
            stmt.executeUpdate("INSERT INTO t VALUES (1)");
            stmt.executeQuery("SELECT 1");
            assertThat(stmt.getUpdateCount()).isEqualTo(-1);
        }
    }

    @Test
    @SneakyThrows
    void getUpdateCountBeforeAnyExecutionIsMinusOne() {
        try (val conn = server.connection(false);
                val stmt = conn.createStatement()) {
            assertThat(stmt.getUpdateCount()).isEqualTo(-1);
        }
    }

    // ---------------------------------------------------------------- transaction token + opt-in on the wire

    @Test
    @SneakyThrows
    void insertInsideBlockCarriesSessionTokenAndOptInSetting() {
        try (val conn = server.transactionalConnection();
                val stmt = conn.createStatement()) {
            assertThat(stmt.executeUpdate("INSERT INTO t VALUES (1)")).isEqualTo(1);
        }
        // BEGIN is sent first without a token, INSERT then carries the token BEGIN returned
        val begin = server.requests().get(0);
        assertThat(begin.getSql()).isEqualToIgnoringCase("BEGIN");
        assertThat(begin.hasSessionToken()).isFalse();
        val insert = server.lastRequestFor("INSERT INTO t VALUES (1)");
        assertThat(insert.getSessionToken()).isEqualTo("T1");
        assertThat(insert.getSettingsMap()).containsEntry(FakeTransactionalHyperServer.OPT_IN_SETTING, "true");
    }

    @Test
    @SneakyThrows
    void tokenDeliveredViaGetQueryInfoPollingIsUsedOnTheNextStatement() {
        // ExecuteQuery stream shows RUNNING without token; the token only appears in the polled terminal status
        server.setPollOnly(true);
        try (val conn = server.transactionalConnection();
                val stmt = conn.createStatement()) {
            assertThat(stmt.executeUpdate("INSERT INTO t VALUES (1)")).isEqualTo(1);
            stmt.execute("COMMIT");
        }
        assertThat(server.lastRequestFor("INSERT INTO t VALUES (1)").getSessionToken())
                .isEqualTo("T1");
        assertThat(server.lastRequestFor("COMMIT").getSessionToken()).isEqualTo("T1");
    }

    @Test
    @SneakyThrows
    void autoCommitStatementsCarryNoSessionToken() {
        try (val conn = server.connection(true);
                val stmt = conn.createStatement()) {
            stmt.executeUpdate("INSERT INTO t VALUES (1)");
        }
        assertThat(server.sqls()).containsExactly("INSERT INTO t VALUES (1)");
        assertThat(server.requests().get(0).hasSessionToken()).isFalse();
    }

    @Test
    @SneakyThrows
    void tokenReturnedByEachStatementIsUsedOnTheNextOne() {
        server.respondWith(p -> {
            val sql = p.getSql();
            if (sql.equalsIgnoreCase("BEGIN")) {
                return FakeTransactionalHyperServer.statusOnly("T1");
            } else if (sql.contains("(1)")) {
                return FakeTransactionalHyperServer.writeWithRowCount("T2", 1);
            }
            return FakeTransactionalHyperServer.writeWithRowCount("T3", 1);
        });
        try (val conn = server.transactionalConnection();
                val stmt = conn.createStatement()) {
            stmt.executeUpdate("INSERT INTO t VALUES (1)");
            stmt.executeUpdate("INSERT INTO t VALUES (2)");
            stmt.executeUpdate("INSERT INTO t VALUES (3)");
        }
        assertThat(server.lastRequestFor("INSERT INTO t VALUES (1)").getSessionToken())
                .isEqualTo("T1");
        assertThat(server.lastRequestFor("INSERT INTO t VALUES (2)").getSessionToken())
                .isEqualTo("T2");
        assertThat(server.lastRequestFor("INSERT INTO t VALUES (3)").getSessionToken())
                .isEqualTo("T3");
    }

    // ---------------------------------------------------------------- failures

    @Test
    @SneakyThrows
    void serverErrorOnInsertInsideBlockSurfacesSqlStateAndKeepsEarlierToken() {
        server.respondWith(p -> {
            val sql = p.getSql();
            if (sql.equalsIgnoreCase("BEGIN")) {
                return FakeTransactionalHyperServer.statusOnly("T1");
            } else if (sql.contains("good")) {
                return FakeTransactionalHyperServer.writeWithRowCount("T2", 1);
            } else if (sql.contains("bad")) {
                throw FakeTransactionalHyperServer.failOnPoll("23505", "duplicate key");
            }
            return FakeTransactionalHyperServer.statusOnly(null);
        });
        try (val conn = server.transactionalConnection();
                val stmt = conn.createStatement()) {
            stmt.executeUpdate("INSERT INTO t VALUES ('good')");
            assertThatThrownBy(() -> stmt.executeUpdate("INSERT INTO t VALUES ('bad')"))
                    .isInstanceOf(SQLException.class)
                    .hasFieldOrPropertyWithValue("SQLState", "23505");

            // real server: the transaction is now aborted; the next statement with the same token is rejected
            assertThatThrownBy(() -> stmt.executeUpdate("INSERT INTO t VALUES ('good')"))
                    .isInstanceOf(SQLException.class)
                    .hasFieldOrPropertyWithValue("SQLState", "25P02");

            // the failed statement returned no token: the connection must keep T2 so ROLLBACK reaches the block
            stmt.execute("ROLLBACK");
        }
        assertThat(server.lastRequestFor("INSERT INTO t VALUES ('bad')").getSessionToken())
                .isEqualTo("T2");
        assertThat(server.lastRequestFor("ROLLBACK").getSessionToken()).isEqualTo("T2");
    }

    // ---------------------------------------------------------------- batch (decision: unsupported)

    @Test
    @SneakyThrows
    void batchIsUnsupportedAndThrowsSqlFeatureNotSupportedException() {
        // Decision: batching is not implemented; callers loop executeUpdate inside their block.
        try (val conn = server.connection(false);
                val stmt = conn.createStatement()) {
            assertThatThrownBy(() -> stmt.addBatch("INSERT INTO t VALUES (1)"))
                    .isInstanceOf(SQLFeatureNotSupportedException.class);
            assertThatThrownBy(stmt::executeBatch).isInstanceOf(SQLFeatureNotSupportedException.class);
        }
    }

    // ---------------------------------------------------------------- async, polling and edge paths

    @Test
    @SneakyThrows
    void executeAsyncQueryInsideTransactionBeginsLazilyAndCarriesTheToken() {
        try (val conn = server.transactionalConnection();
                val stmt = conn.createStatement().unwrap(DataCloudStatement.class)) {
            stmt.executeAsyncQuery("INSERT INTO t VALUES (1)");
        }
        assertThat(server.sqls()).containsExactly("BEGIN", "INSERT INTO t VALUES (1)", "ROLLBACK");
        assertThat(server.lastRequestFor("INSERT INTO t VALUES (1)").getSessionToken())
                .isEqualTo("T1");
    }

    @Test
    @SneakyThrows
    void executeAsyncQueryWaitsForPolledCompletionInsideTransaction() {
        server.setPollOnly(true);
        try (val conn = server.transactionalConnection();
                val stmt = conn.createStatement().unwrap(DataCloudStatement.class)) {
            stmt.executeAsyncQuery("INSERT INTO t VALUES (1)");
            stmt.execute("COMMIT");
        }
        assertThat(server.lastRequestFor("COMMIT").getSessionToken()).isEqualTo("T1");
    }

    @Test
    @SneakyThrows
    void beginWithoutSessionTokenFailsWithInvalidTransactionState() {
        server.respondWith(p -> FakeTransactionalHyperServer.statusOnly(null));
        try (val conn = server.transactionalConnection();
                val stmt = conn.createStatement()) {
            assertThatThrownBy(() -> stmt.executeUpdate("INSERT INTO t VALUES (1)"))
                    .isInstanceOf(SQLException.class)
                    .hasFieldOrPropertyWithValue("SQLState", "25000");
        }
    }

    @Test
    @SneakyThrows
    void executeQueryOnAWriteIsRejected() {
        try (val conn = server.connection(false);
                val stmt = conn.createStatement()) {
            assertThatThrownBy(() -> stmt.executeQuery("INSERT INTO t VALUES (1)"))
                    .isInstanceOf(SQLException.class)
                    .hasFieldOrPropertyWithValue("SQLState", "HY000");
        }
    }

    @Test
    @SneakyThrows
    void getMoreResultsWithFlagReportsNoMoreResults() {
        try (val conn = server.connection(false);
                val stmt = conn.createStatement()) {
            stmt.executeUpdate("INSERT INTO t VALUES (1)");
            assertThat(stmt.getMoreResults(java.sql.Statement.CLOSE_CURRENT_RESULT))
                    .isFalse();
            assertThat(stmt.getUpdateCount()).isEqualTo(-1);
        }
    }

    @Test
    @SneakyThrows
    void isolationAcceptsTheLevelsHyperActuallyProvidesAndRejectsSerializable() {
        try (val conn = server.connection(false)) {
            conn.setTransactionIsolation(java.sql.Connection.TRANSACTION_REPEATABLE_READ);
            conn.setTransactionIsolation(java.sql.Connection.TRANSACTION_READ_COMMITTED);
            assertThatThrownBy(() -> conn.setTransactionIsolation(java.sql.Connection.TRANSACTION_SERIALIZABLE))
                    .isInstanceOf(SQLFeatureNotSupportedException.class);
            assertThat(conn.getMetaData()
                            .supportsTransactionIsolationLevel(java.sql.Connection.TRANSACTION_READ_COMMITTED))
                    .isTrue();
        }
    }

    @Test
    @SneakyThrows
    void executeWaitsForPolledCompletionInsideTransaction() {
        server.setPollOnly(true);
        try (val conn = server.transactionalConnection();
                val stmt = conn.createStatement()) {
            stmt.execute("INSERT INTO t VALUES (1)");
            stmt.execute("COMMIT");
        }
        assertThat(server.lastRequestFor("COMMIT").getSessionToken()).isEqualTo("T1");
    }

    @Test
    @SneakyThrows
    void commitAfterAFailedStatementRollsBackAndThrows() {
        server.respondWith(p -> {
            val sql = p.getSql();
            if (sql.equalsIgnoreCase("BEGIN")) {
                return FakeTransactionalHyperServer.statusOnly("T1");
            } else if (sql.contains("bad")) {
                throw FakeTransactionalHyperServer.failOnPoll("23505", "duplicate key");
            } else if (sql.equalsIgnoreCase("ROLLBACK")) {
                return FakeTransactionalHyperServer.statusOnly(null);
            }
            return FakeTransactionalHyperServer.writeWithRowCount("T1", 1);
        });
        try (val conn = server.transactionalConnection();
                val stmt = conn.createStatement()) {
            stmt.executeUpdate("INSERT INTO t VALUES ('good')");
            assertThatThrownBy(() -> stmt.executeUpdate("INSERT INTO t VALUES ('bad')"))
                    .isInstanceOf(SQLException.class);
            assertThatThrownBy(conn::commit)
                    .isInstanceOf(SQLException.class)
                    .hasFieldOrPropertyWithValue("SQLState", "40001");
            assertThat(server.sqls()).doesNotContain("COMMIT").endsWith("ROLLBACK");
        }
    }
}
