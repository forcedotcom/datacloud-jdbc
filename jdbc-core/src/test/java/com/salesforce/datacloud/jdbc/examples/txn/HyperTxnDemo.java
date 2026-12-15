/**
 * This file is part of https://github.com/forcedotcom/datacloud-jdbc which is released under the
 * Apache 2.0 license. See https://github.com/forcedotcom/datacloud-jdbc/blob/main/LICENSE.txt
 */
package com.salesforce.datacloud.jdbc.examples.txn;

import static com.salesforce.datacloud.jdbc.examples.txn.HyperTxnDemoEnv.EVENTS;
import static com.salesforce.datacloud.jdbc.examples.txn.HyperTxnDemoEnv.ORDERS;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.function.Consumer;

/**
 * The three demo scenes (commit, rollback, failure) against a two-connection setup. Used by both the
 * JUnit test and {@link #main}. Each scene returns what the observer saw so callers can assert.
 */
public final class HyperTxnDemo {

    /** Observer view of one order: row counts in each table. */
    public static final class Seen {
        public final long orders;
        public final long events;

        Seen(long orders, long events) {
            this.orders = orders;
            this.events = events;
        }

        @Override
        public String toString() {
            return orders + "/" + events;
        }
    }

    /** Observer view before commit/rollback and after. */
    public static final class Outcome {
        public final Seen before;
        public final Seen after;

        Outcome(Seen before, Seen after) {
            this.before = before;
            this.after = after;
        }
    }

    private final Connection writer;
    private final Connection observer;
    private final Consumer<String> out;

    /** @param writer connection with autoCommit=false; @param observer autoCommit=true */
    public HyperTxnDemo(Connection writer, Connection observer, Consumer<String> out) {
        this.writer = writer;
        this.observer = observer;
        this.out = out;
    }

    public static Connection openWriter(HyperTxnDemoEnv env) throws SQLException {
        Connection c = env.connect();
        c.setAutoCommit(false);
        return c;
    }

    public static Connection openObserver(HyperTxnDemoEnv env) throws SQLException {
        Connection c = env.connect();
        c.setAutoCommit(true);
        return c;
    }

    public Outcome commitScene(int orderId, int totalCents) throws SQLException {
        out.accept("Scene 1: commit (order " + orderId + ")");
        insertOrder(orderId, totalCents, "ORDER_CREATED");
        Seen before = observe(orderId, "before commit");
        out.accept("  writer.commit()");
        writer.commit();
        return new Outcome(before, observe(orderId, "after commit"));
    }

    public Outcome rollbackScene(int orderId, int totalCents) throws SQLException {
        out.accept("Scene 2: rollback (order " + orderId + ")");
        insertOrder(orderId, totalCents, "ORDER_CREATED");
        Seen before = observe(orderId, "before rollback");
        out.accept("  writer.rollback()");
        writer.rollback();
        return new Outcome(before, observe(orderId, "after rollback"));
    }

    public Outcome failureScene(int orderId, int totalCents) throws SQLException {
        out.accept("Scene 3: failure (order " + orderId + ")");
        writerExec("INSERT INTO " + ORDERS + " VALUES (" + orderId + ", " + totalCents + ")");
        Seen before = observe(orderId, "before failure");
        boolean failed = false;
        try {
            writerExec("SELECT 1 / 0");
        } catch (SQLException expected) {
            failed = true;
            out.accept("  writer got expected error: " + expected.getMessage());
        }
        if (!failed) {
            throw new AssertionError("SELECT 1 / 0 should have thrown SQLException");
        }
        out.accept("  writer.rollback()");
        writer.rollback();
        return new Outcome(before, observe(orderId, "after rollback"));
    }

    private void insertOrder(int orderId, int totalCents, String event) throws SQLException {
        writerExec("INSERT INTO " + ORDERS + " VALUES (" + orderId + ", " + totalCents + ")");
        writerExec("INSERT INTO " + EVENTS + " VALUES (" + orderId + ", '" + event + "')");
    }

    private void writerExec(String sql) throws SQLException {
        out.accept("  writer: " + sql);
        try (Statement s = writer.createStatement()) {
            s.execute(sql);
        }
    }

    private Seen observe(int orderId, String label) throws SQLException {
        Seen seen = new Seen(count(ORDERS, orderId), count(EVENTS, orderId));
        out.accept("  observer sees orders/events for " + orderId + " " + label + ": " + seen);
        return seen;
    }

    private long count(String table, int orderId) throws SQLException {
        try (Statement s = observer.createStatement();
                ResultSet rs = s.executeQuery("SELECT COUNT(*) FROM " + table + " WHERE order_id = " + orderId)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    /** Runnable demo: run from an IDE with HYPER_TXN_ENDPOINT=127.0.0.1:7483 (or HYPER_TXN_IMAGE) set. */
    public static void main(String[] args) throws Exception {
        if (!HyperTxnDemoEnv.isConfigured()) {
            System.err.println("Set " + HyperTxnDemoEnv.ENV_ENDPOINT + " or " + HyperTxnDemoEnv.ENV_IMAGE);
            System.exit(2);
        }
        try (HyperTxnDemoEnv env = HyperTxnDemoEnv.start();
                Connection w = openWriter(env);
                Connection o = openObserver(env)) {
            HyperTxnDemo demo = new HyperTxnDemo(w, o, System.out::println);
            demo.commitScene(1001, 2500);
            demo.rollbackScene(1002, 1800);
            demo.failureScene(1003, 999);
        }
    }
}
