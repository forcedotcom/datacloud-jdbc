/**
 * This file is part of https://github.com/forcedotcom/datacloud-jdbc which is released under the
 * Apache 2.0 license. See https://github.com/forcedotcom/datacloud-jdbc/blob/main/LICENSE.txt
 */
package com.salesforce.datacloud.jdbc.examples.txn;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

/**
 * End-to-end multi-statement transaction demo against a Hyper started with
 * {@code --grpc_transactions=1}. Skipped unless HYPER_TXN_IMAGE or HYPER_TXN_ENDPOINT is set.
 * Expected to fail until the driver implements transactions.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class HyperTransactionDemoTest {

    private static HyperTxnDemoEnv env;
    private static Connection writer;
    private static Connection observer;
    private static HyperTxnDemo demo;

    @BeforeAll
    static void setUp() throws Exception {
        Assumptions.assumeTrue(HyperTxnDemoEnv.isConfigured(), "set HYPER_TXN_IMAGE or HYPER_TXN_ENDPOINT");
        env = HyperTxnDemoEnv.start();
        writer = HyperTxnDemo.openWriter(env);
        observer = HyperTxnDemo.openObserver(env);
        demo = new HyperTxnDemo(writer, observer, System.out::println);
    }

    @AfterAll
    static void tearDown() throws Exception {
        if (writer != null) writer.close();
        if (observer != null) observer.close();
        if (env != null) env.close();
    }

    @Test
    @Order(1)
    void commitMakesRowsVisible() throws Exception {
        HyperTxnDemo.Outcome o = demo.commitScene(1001, 2500);
        assertThat(o.before.orders).isZero();
        assertThat(o.before.events).isZero();
        assertThat(o.after.orders).isEqualTo(1);
        assertThat(o.after.events).isEqualTo(1);
    }

    @Test
    @Order(2)
    void rollbackDiscardsRows() throws Exception {
        HyperTxnDemo.Outcome o = demo.rollbackScene(1002, 1800);
        assertThat(o.before.orders).isZero();
        assertThat(o.before.events).isZero();
        assertThat(o.after.orders).isZero();
        assertThat(o.after.events).isZero();
    }

    @Test
    @Order(3)
    void failureThenRollbackLeavesNothing() throws Exception {
        HyperTxnDemo.Outcome o = demo.failureScene(1003, 999);
        assertThat(o.before.orders).isZero();
        assertThat(o.before.events).isZero();
        assertThat(o.after.orders).isZero();
        assertThat(o.after.events).isZero();
    }
}
