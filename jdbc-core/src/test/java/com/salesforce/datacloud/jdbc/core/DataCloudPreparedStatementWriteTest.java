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

/** Prepared statement write semantics, mirroring {@link DataCloudStatementWriteTest}. */
class DataCloudPreparedStatementWriteTest {
    private static final String INSERT = "INSERT INTO t VALUES (?, ?)";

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

    @Test
    @SneakyThrows
    void executeUpdateWithBoundParametersReturnsAffectedRowsCount() {
        server.respondWith(p -> FakeTransactionalHyperServer.writeWithRowCount(null, 1));
        try (val conn = server.connection(false);
                val ps = conn.prepareStatement(INSERT)) {
            ps.setInt(1, 10);
            ps.setString(2, "x");
            assertThat(ps.executeUpdate()).isEqualTo(1);
        }
        val sent = server.lastRequestFor(INSERT);
        assertThat(sent.hasArrowParameters()).isTrue();
        assertThat(sent.getArrowParameters().getData()).isNotEmpty();
    }

    @Test
    @SneakyThrows
    void executeUpdateOnDdlWithStatusOnlyReturnsZero() {
        server.respondWith(p -> FakeTransactionalHyperServer.statusOnly(null));
        try (val conn = server.connection(false);
                val ps = conn.prepareStatement("CREATE TABLE t (a int)")) {
            assertThat(ps.executeUpdate()).isEqualTo(0);
        }
    }

    @Test
    @SneakyThrows
    void executeOnInsertReturnsFalseAndExposesUpdateCount() {
        server.respondWith(p -> FakeTransactionalHyperServer.writeWithRowCount(null, 2));
        try (val conn = server.connection(false);
                val ps = conn.prepareStatement(INSERT)) {
            ps.setInt(1, 10);
            ps.setString(2, "x");
            assertThat(ps.execute()).isFalse();
            assertThat(ps.getResultSet()).isNull();
            assertThat(ps.getUpdateCount()).isEqualTo(2);
            assertThat(ps.getMoreResults()).isFalse();
            assertThat(ps.getUpdateCount()).isEqualTo(-1);
        }
    }

    @Test
    @SneakyThrows
    void executeOnSelectReturnsTrueAndUpdateCountIsMinusOne() {
        try (val conn = server.connection(false);
                val ps = conn.prepareStatement("SELECT ?")) {
            ps.setInt(1, 1);
            assertThat(ps.execute()).isTrue();
            assertThat(ps.getUpdateCount()).isEqualTo(-1);
            assertThat(ps.getResultSet()).isNotNull();
        }
    }

    @Test
    @SneakyThrows
    void executeUpdateRejectsStatementThatProducesAResultSet() {
        try (val conn = server.connection(false);
                val ps = conn.prepareStatement("SELECT ?")) {
            ps.setInt(1, 1);
            assertThatThrownBy(ps::executeUpdate)
                    .isInstanceOf(SQLException.class)
                    .hasMessageNotContaining("not supported in Data Cloud query");
        }
    }

    @Test
    @SneakyThrows
    void boundInsertInsideBlockCarriesSessionTokenAndOptInSetting() {
        try (val conn = server.transactionalConnection();
                val ps = conn.prepareStatement(INSERT)) {
            ps.setInt(1, 10);
            ps.setString(2, "x");
            assertThat(ps.executeUpdate()).isEqualTo(1);
        }
        assertThat(server.requests().get(0).getSql()).isEqualToIgnoringCase("BEGIN");
        val insert = server.lastRequestFor(INSERT);
        assertThat(insert.getSessionToken()).isEqualTo("T1");
        assertThat(insert.getSettingsMap()).containsEntry(FakeTransactionalHyperServer.OPT_IN_SETTING, "true");
        assertThat(insert.hasArrowParameters()).isTrue();
    }

    @Test
    @SneakyThrows
    void tokenFromPreparedInsertIsUsedByNextPlainStatementInSameBlock() {
        server.respondWith(p -> {
            if (p.getSql().equalsIgnoreCase("BEGIN")) {
                return FakeTransactionalHyperServer.statusOnly("T1");
            } else if (p.getSql().equals(INSERT)) {
                return FakeTransactionalHyperServer.writeWithRowCount("T2", 1);
            }
            return FakeTransactionalHyperServer.statusOnly(null);
        });
        try (val conn = server.transactionalConnection();
                val ps = conn.prepareStatement(INSERT);
                val stmt = conn.createStatement()) {
            ps.setInt(1, 10);
            ps.setString(2, "x");
            ps.executeUpdate();
            stmt.execute("COMMIT");
        }
        assertThat(server.lastRequestFor("COMMIT").getSessionToken()).isEqualTo("T2");
    }

    @Test
    @SneakyThrows
    void serverErrorOnBoundInsertSurfacesSqlStateAndKeepsEarlierToken() {
        server.respondWith(p -> {
            if (p.getSql().equalsIgnoreCase("BEGIN")) {
                return FakeTransactionalHyperServer.statusOnly("T1");
            } else if (p.getSql().equals(INSERT)) {
                throw FakeTransactionalHyperServer.failOnPoll("23505", "duplicate key");
            }
            return FakeTransactionalHyperServer.statusOnly(null);
        });
        try (val conn = server.transactionalConnection();
                val ps = conn.prepareStatement(INSERT);
                val stmt = conn.createStatement()) {
            ps.setInt(1, 10);
            ps.setString(2, "x");
            assertThatThrownBy(ps::executeUpdate)
                    .isInstanceOf(SQLException.class)
                    .hasFieldOrPropertyWithValue("SQLState", "23505");
            stmt.execute("ROLLBACK");
        }
        assertThat(server.lastRequestFor(INSERT).getSessionToken()).isEqualTo("T1");
        assertThat(server.lastRequestFor("ROLLBACK").getSessionToken()).isEqualTo("T1");
    }

    @Test
    @SneakyThrows
    void batchIsUnsupportedAndThrowsSqlFeatureNotSupportedException() {
        // Decision: batching is not implemented; callers loop executeUpdate inside their block.
        try (val conn = server.connection(false);
                val ps = conn.prepareStatement(INSERT)) {
            assertThatThrownBy(ps::addBatch).isInstanceOf(SQLFeatureNotSupportedException.class);
            assertThatThrownBy(ps::executeBatch).isInstanceOf(SQLFeatureNotSupportedException.class);
        }
    }
}
