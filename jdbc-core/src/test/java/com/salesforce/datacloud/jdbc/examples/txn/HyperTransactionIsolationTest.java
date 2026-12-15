/**
 * This file is part of https://github.com/forcedotcom/datacloud-jdbc which is released under the
 * Apache 2.0 license. See https://github.com/forcedotcom/datacloud-jdbc/blob/main/LICENSE.txt
 */
package com.salesforce.datacloud.jdbc.examples.txn;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * What Hyper's transactions actually guarantee, observed through the JDBC driver on a real Hyper started with
 * {@code --grpc_transactions=1}: snapshot isolation (stable reads, first-writer-wins conflicts, write skew allowed).
 * Skipped unless HYPER_TXN_IMAGE or HYPER_TXN_ENDPOINT is set.
 */
class HyperTransactionIsolationTest {

    private static HyperTxnDemoEnv env;

    @BeforeAll
    static void setUp() throws Exception {
        Assumptions.assumeTrue(HyperTxnDemoEnv.isConfigured(), "set HYPER_TXN_IMAGE or HYPER_TXN_ENDPOINT");
        env = HyperTxnDemoEnv.start();
    }

    @AfterAll
    static void tearDown() {
        if (env != null) env.close();
    }

    private static void exec(Connection c, String sql) throws SQLException {
        try (Statement s = c.createStatement()) {
            s.executeUpdate(sql);
        }
    }

    private static long count(Connection c, String where) throws SQLException {
        try (Statement s = c.createStatement();
                ResultSet rs = s.executeQuery("SELECT count(*) FROM " + HyperTxnDemoEnv.ORDERS + " WHERE " + where)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private static long total(Connection c, long id) throws SQLException {
        try (Statement s = c.createStatement();
                ResultSet rs = s.executeQuery(
                        "SELECT total_cents FROM " + HyperTxnDemoEnv.ORDERS + " WHERE order_id = " + id)) {
            return rs.next() ? rs.getLong(1) : -1;
        }
    }

    private static void insert(Connection c, long id, long total) throws SQLException {
        exec(c, "INSERT INTO " + HyperTxnDemoEnv.ORDERS + " VALUES (" + id + ", " + total + ")");
    }

    @Test
    void reportsRepeatableReadAndRejectsSerializable() throws Exception {
        try (Connection c = env.connect()) {
            assertThat(c.getTransactionIsolation()).isEqualTo(Connection.TRANSACTION_REPEATABLE_READ);
            assertThatThrownBy(() -> c.setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE))
                    .isInstanceOf(SQLFeatureNotSupportedException.class);
        }
    }

    @Test
    void transactionKeepsReadingItsSnapshotWhileOthersCommit() throws Exception {
        try (Connection a = env.connect();
                Connection b = env.connect()) {
            a.setAutoCommit(false);
            assertThat(count(a, "order_id = 2001")).isZero();
            insert(b, 2001, 100); // autocommit, committed immediately
            assertThat(count(b, "order_id = 2001")).isEqualTo(1);
            assertThat(count(a, "order_id = 2001"))
                    .as("A re-reads inside its transaction")
                    .isZero();
            a.commit();
            assertThat(count(a, "order_id = 2001"))
                    .as("a new transaction sees the commit")
                    .isEqualTo(1);
            a.commit();
        }
    }

    @Test
    void concurrentUpdateOfSameRowFailsFastAndLoserRollsBack() throws Exception {
        try (Connection seed = env.connect()) {
            insert(seed, 2002, 100);
        }
        try (Connection a = env.connect();
                Connection b = env.connect()) {
            a.setAutoCommit(false);
            b.setAutoCommit(false);
            exec(a, "UPDATE " + HyperTxnDemoEnv.ORDERS + " SET total_cents = total_cents + 1 WHERE order_id = 2002");
            assertThatThrownBy(() -> exec(
                            b,
                            "UPDATE " + HyperTxnDemoEnv.ORDERS
                                    + " SET total_cents = total_cents + 10 WHERE order_id = 2002"))
                    .isInstanceOf(SQLException.class)
                    .hasMessageContaining("conflict with concurrent transaction");
            a.commit();
            b.rollback();
            assertThat(total(env.connect(), 2002)).isEqualTo(101);
        }
    }

    @Test
    void commitAfterFailedStatementDoesNotPersistAnything() throws Exception {
        try (Connection seed = env.connect()) {
            insert(seed, 2003, 100);
        }
        try (Connection a = env.connect();
                Connection b = env.connect()) {
            a.setAutoCommit(false);
            b.setAutoCommit(false);
            exec(a, "UPDATE " + HyperTxnDemoEnv.ORDERS + " SET total_cents = 1 WHERE order_id = 2003");
            insert(b, 2004, 5);
            assertThatThrownBy(() ->
                            exec(b, "UPDATE " + HyperTxnDemoEnv.ORDERS + " SET total_cents = 2 WHERE order_id = 2003"))
                    .isInstanceOf(SQLException.class);
            a.commit();
            try {
                b.commit(); // Hyper turns COMMIT of an aborted block into a rollback
            } catch (SQLException expectedOrNot) {
                System.out.println("commit() after failure threw: " + expectedOrNot.getMessage());
            }
            try (Connection check = env.connect()) {
                assertThat(count(check, "order_id = 2004"))
                        .as("B's earlier insert is gone")
                        .isZero();
                assertThat(total(check, 2003)).isEqualTo(1);
            }
        }
    }

    @Test
    void writeSkewIsAllowedBecauseTheLevelIsNotSerializable() throws Exception {
        try (Connection seed = env.connect()) {
            insert(seed, 2005, 0);
            insert(seed, 2006, 0);
        }
        try (Connection a = env.connect();
                Connection b = env.connect()) {
            a.setAutoCommit(false);
            b.setAutoCommit(false);
            count(a, "order_id IN (2005, 2006)");
            count(b, "order_id IN (2005, 2006)");
            exec(a, "UPDATE " + HyperTxnDemoEnv.ORDERS + " SET total_cents = 1 WHERE order_id = 2005");
            exec(b, "UPDATE " + HyperTxnDemoEnv.ORDERS + " SET total_cents = 1 WHERE order_id = 2006");
            a.commit();
            b.commit(); // a serializable database would abort one of these
            try (Connection check = env.connect()) {
                assertThat(total(check, 2005)).isEqualTo(1);
                assertThat(total(check, 2006)).isEqualTo(1);
            }
        }
    }
}
