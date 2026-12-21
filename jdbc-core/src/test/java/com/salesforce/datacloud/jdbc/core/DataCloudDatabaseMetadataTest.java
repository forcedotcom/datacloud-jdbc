/**
 * This file is part of https://github.com/forcedotcom/datacloud-jdbc which is released under the
 * Apache 2.0 license. See https://github.com/forcedotcom/datacloud-jdbc/blob/main/LICENSE.txt
 */
package com.salesforce.datacloud.jdbc.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.lenient;

import com.google.common.collect.ImmutableList;
import com.salesforce.datacloud.jdbc.config.DriverVersion;
import com.salesforce.datacloud.jdbc.config.KeywordResources;
import com.salesforce.datacloud.jdbc.util.JdbcURL;
import com.salesforce.datacloud.jdbc.util.ThrowingJdbcSupplier;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import lombok.val;
import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
@Slf4j
public class DataCloudDatabaseMetadataTest {
    static final int NUM_TABLE_METADATA_COLUMNS = 10;
    static final int NUM_COLUMN_METADATA_COLUMNS = 24;
    static final int NUM_SCHEMA_METADATA_COLUMNS = 2;
    static final int NUM_TABLE_TYPES_METADATA_COLUMNS = 1;
    private static final String FAKE_TENANT_ID = "a360/falcondev/a6d726a73f534327a6a8e2e0f3cc3840";

    @Mock
    Connection connection;

    @Mock
    Statement statement;

    @Mock
    ResultSet resultSetMock;

    DataCloudDatabaseMetadata dataCloudDatabaseMetadata;

    @BeforeEach
    @SneakyThrows
    public void beforeEach() {
        val jdbcUrl = JdbcURL.of("jdbc:salesforce-datacloud://login.salesforce.com");
        dataCloudDatabaseMetadata = new DataCloudDatabaseMetadata(connection, jdbcUrl, null, null, "userName");
    }

    @Test
    public void testAllProceduresAreCallable() {
        assertThat(dataCloudDatabaseMetadata.allProceduresAreCallable()).isFalse();
    }

    @Test
    public void testAllTablesAreSelectable() {
        assertThat(dataCloudDatabaseMetadata.allTablesAreSelectable()).isTrue();
    }

    @Test
    public void testGetUserName() throws SQLException {
        assertThat(dataCloudDatabaseMetadata.getUserName()).isEqualTo("userName");
    }

    /**
     * When userName is null (e.g. refresh-token auth without userName), getUserName() throws SQLException.
     */
    @Test
    public void testGetUserName_throwsWhenNull() throws SQLException {
        DataCloudDatabaseMetadata metadataWithNullUser = new DataCloudDatabaseMetadata(
                connection, JdbcURL.of("jdbc:salesforce-datacloud://login.salesforce.com"), null, null, null);
        assertThatThrownBy(metadataWithNullUser::getUserName)
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("userName is not available for this connection")
                .satisfies(e -> assertThat(((SQLException) e).getSQLState()).isEqualTo("28000"));
    }

    @Test
    public void testIsReadOnly() {
        assertThat(dataCloudDatabaseMetadata.isReadOnly()).isFalse();
    }

    @Test
    public void testNullsAreSortedHigh() {
        assertThat(dataCloudDatabaseMetadata.nullsAreSortedHigh()).isFalse();
    }

    @Test
    public void testNullsAreSortedLow() {
        assertThat(dataCloudDatabaseMetadata.nullsAreSortedLow()).isTrue();
    }

    @Test
    public void testNullsAreSortedAtStart() {
        assertThat(dataCloudDatabaseMetadata.nullsAreSortedAtStart()).isFalse();
    }

    @Test
    public void testNullsAreSortedAtEnd() {
        assertThat(dataCloudDatabaseMetadata.nullsAreSortedAtEnd()).isFalse();
    }

    @Test
    public void testGetDatabaseProductName() {
        assertThat(dataCloudDatabaseMetadata.getDatabaseProductName()).isEqualTo(DriverVersion.getProductName());
    }

    @Test
    public void testGetDatabaseProductVersion() {
        assertThat(dataCloudDatabaseMetadata.getDatabaseProductVersion()).isEqualTo(DriverVersion.getProductVersion());
    }

    @Test
    public void testGetDriverName() {
        assertThat(dataCloudDatabaseMetadata.getDriverName()).isEqualTo(DriverVersion.getDriverName());
    }

    @Test
    public void testGetDriverVersion() {
        assertThat(dataCloudDatabaseMetadata.getDriverVersion()).isEqualTo(DriverVersion.getDriverVersion());
    }

    @Test
    public void testGetDriverMajorVersion() {
        assertThat(dataCloudDatabaseMetadata.getDriverMajorVersion()).isEqualTo(1);
    }

    @Test
    public void testGetDriverMinorVersion() {
        assertThat(dataCloudDatabaseMetadata.getDriverMinorVersion()).isEqualTo(0);
    }

    @Test
    public void testUsesLocalFiles() {
        assertThat(dataCloudDatabaseMetadata.usesLocalFiles()).isFalse();
    }

    @Test
    public void testUsesLocalFilePerTable() {
        assertThat(dataCloudDatabaseMetadata.usesLocalFilePerTable()).isFalse();
    }

    @Test
    public void testSupportsMixedCaseIdentifiers() {
        assertThat(dataCloudDatabaseMetadata.supportsMixedCaseIdentifiers()).isFalse();
    }

    @Test
    public void testStoresUpperCaseIdentifiers() {
        assertThat(dataCloudDatabaseMetadata.storesUpperCaseIdentifiers()).isFalse();
    }

    @Test
    public void testStoresLowerCaseIdentifiers() {
        assertThat(dataCloudDatabaseMetadata.storesLowerCaseIdentifiers()).isTrue();
    }

    @Test
    public void testStoresMixedCaseIdentifiers() {
        assertThat(dataCloudDatabaseMetadata.storesMixedCaseIdentifiers()).isFalse();
    }

    @Test
    public void testSupportsMixedCaseQuotedIdentifiers() {
        assertThat(dataCloudDatabaseMetadata.supportsMixedCaseQuotedIdentifiers())
                .isTrue();
    }

    @Test
    public void testStoresUpperCaseQuotedIdentifiers() {
        assertThat(dataCloudDatabaseMetadata.storesUpperCaseQuotedIdentifiers()).isFalse();
    }

    @Test
    public void testStoresLowerCaseQuotedIdentifiers() {
        assertThat(dataCloudDatabaseMetadata.storesLowerCaseQuotedIdentifiers()).isFalse();
    }

    @Test
    public void testStoresMixedCaseQuotedIdentifiers() {
        assertThat(dataCloudDatabaseMetadata.storesMixedCaseQuotedIdentifiers()).isFalse();
    }

    @Test
    public void testGetIdentifierQuoteString() {
        assertThat(dataCloudDatabaseMetadata.getIdentifierQuoteString()).isEqualTo("\"");
    }
    /**
     * The expected output of getSqlKeywords is an alphabetized, all-caps, comma-delimited String made up of all the
     * keywords found in Hyper's SQL Lexer, excluding: those that are also <a
     * href="https://firebirdsql.org/en/iso-9075-sql-standard-keywords-reserved-words/">SQL:2003 keywords</a>
     * pseudo-tokens like "<=", ">=", "==", "=>" tokens ending with "_la" Hyper-Script tokens like "break", "continue",
     * "throw", "var", "while", "yield" To add new keywords, adjust the file
     * src/main/resources/keywords/hyper_sql_lexer_keywords.txt
     */
    @Test
    public void testGetSQLKeywords() {
        val actual = dataCloudDatabaseMetadata.getSQLKeywords().split(",");
        assertThat(actual.length).isGreaterThan(250).isLessThan(300);
        KeywordResources.SQL_2003_KEYWORDS.forEach(k -> assertThat(actual).doesNotContain(k));
        val sorted = Arrays.stream(actual).sorted().collect(Collectors.toList());
        val uppercase = Arrays.stream(actual).map(String::toUpperCase).collect(Collectors.toList());
        val distinct = Arrays.stream(actual).distinct().collect(Collectors.toList());
        assertThat(sorted)
                .withFailMessage("SQL Keywords should be in alphabetical order.")
                .containsExactly(actual);
        assertThat(uppercase)
                .withFailMessage("SQL Keywords should contain uppercase values.")
                .containsExactly(actual);
        assertThat(distinct)
                .withFailMessage("SQL Keywords should have no duplicates.")
                .containsExactly(actual);
    }

    @Test
    public void testGetNumericFunctions() {
        assertThat(dataCloudDatabaseMetadata.getNumericFunctions()).isEmpty();
    }

    @Test
    public void testGetStringFunctions() {
        assertThat(dataCloudDatabaseMetadata.getStringFunctions()).isEmpty();
    }

    @Test
    public void testGetSystemFunctions() {
        assertThat(dataCloudDatabaseMetadata.getSystemFunctions()).isEmpty();
    }

    @Test
    public void testGetTimeDateFunctions() {
        assertThat(dataCloudDatabaseMetadata.getTimeDateFunctions()).isEmpty();
    }

    @Test
    public void testGetSearchStringEscape() {
        assertThat(dataCloudDatabaseMetadata.getSearchStringEscape()).isEqualTo("\\");
    }

    @Test
    public void testGetExtraNameCharacters() {
        assertThat(dataCloudDatabaseMetadata.getExtraNameCharacters()).isEmpty();
    }

    @Test
    public void testSupportsAlterTableWithAddColumn() {
        assertThat(dataCloudDatabaseMetadata.supportsAlterTableWithAddColumn()).isFalse();
    }

    @Test
    public void testSupportsAlterTableWithDropColumn() {
        assertThat(dataCloudDatabaseMetadata.supportsAlterTableWithDropColumn()).isFalse();
    }

    @Test
    public void testSupportsColumnAliasing() {
        assertThat(dataCloudDatabaseMetadata.supportsColumnAliasing()).isTrue();
    }

    @Test
    public void testNullPlusNonNullIsNull() {
        assertThat(dataCloudDatabaseMetadata.nullPlusNonNullIsNull()).isTrue();
    }

    @Test
    public void testSupportsConvert() {
        assertThat(dataCloudDatabaseMetadata.supportsConvert()).isTrue();
    }

    @Test
    public void testSupportsConvertFromTypeToType() {
        assertThat(dataCloudDatabaseMetadata.supportsConvert(1, 1)).isTrue();
    }

    @Test
    public void testSupportsTableCorrelationNames() {
        assertThat(dataCloudDatabaseMetadata.supportsTableCorrelationNames()).isTrue();
    }

    @Test
    public void testSupportsDifferentTableCorrelationNames() {
        assertThat(dataCloudDatabaseMetadata.supportsDifferentTableCorrelationNames())
                .isFalse();
    }

    @Test
    public void testSupportsExpressionsInOrderBy() {
        assertThat(dataCloudDatabaseMetadata.supportsExpressionsInOrderBy()).isTrue();
    }

    @Test
    public void testSupportsOrderByUnrelated() {
        assertThat(dataCloudDatabaseMetadata.supportsOrderByUnrelated()).isTrue();
    }

    @Test
    public void testSupportsGroupBy() {
        assertThat(dataCloudDatabaseMetadata.supportsGroupBy()).isTrue();
    }

    @Test
    public void testSupportsGroupByUnrelated() {
        assertThat(dataCloudDatabaseMetadata.supportsGroupByUnrelated()).isTrue();
    }

    @Test
    public void testSupportsGroupByBeyondSelect() {
        assertThat(dataCloudDatabaseMetadata.supportsGroupByBeyondSelect()).isTrue();
    }

    @Test
    public void testSupportsLikeEscapeClause() {
        assertThat(dataCloudDatabaseMetadata.supportsLikeEscapeClause()).isTrue();
    }

    @Test
    public void testSupportsMultipleResultSets() {
        assertThat(dataCloudDatabaseMetadata.supportsMultipleResultSets()).isFalse();
    }

    @Test
    public void testSupportsMultipleTransactions() {
        assertThat(dataCloudDatabaseMetadata.supportsMultipleTransactions()).isTrue();
    }

    @Test
    public void testSupportsNonNullableColumns() {
        assertThat(dataCloudDatabaseMetadata.supportsNonNullableColumns()).isTrue();
    }

    @Test
    public void testSupportsMinimumSQLGrammar() {
        assertThat(dataCloudDatabaseMetadata.supportsMinimumSQLGrammar()).isTrue();
    }

    @Test
    public void testSupportsCoreSQLGrammar() {
        assertThat(dataCloudDatabaseMetadata.supportsCoreSQLGrammar()).isFalse();
    }

    @Test
    public void testSupportsExtendedSQLGrammar() {
        assertThat(dataCloudDatabaseMetadata.supportsExtendedSQLGrammar()).isFalse();
    }

    @Test
    public void testSupportsANSI92EntryLevelSQL() {
        assertThat(dataCloudDatabaseMetadata.supportsANSI92EntryLevelSQL()).isTrue();
    }

    @Test
    public void testSupportsANSI92IntermediateSQL() {
        assertThat(dataCloudDatabaseMetadata.supportsANSI92IntermediateSQL()).isFalse();
    }

    @Test
    public void testSupportsANSI92FullSQL() {
        assertThat(dataCloudDatabaseMetadata.supportsANSI92FullSQL()).isFalse();
    }

    @Test
    public void testSupportsIntegrityEnhancementFacility() {
        assertThat(dataCloudDatabaseMetadata.supportsIntegrityEnhancementFacility())
                .isFalse();
    }

    @Test
    public void testSupportsOuterJoins() {
        assertThat(dataCloudDatabaseMetadata.supportsOuterJoins()).isTrue();
    }

    @Test
    public void testSupportsFullOuterJoins() {
        assertThat(dataCloudDatabaseMetadata.supportsFullOuterJoins()).isTrue();
    }

    @Test
    public void testSupportsLimitedOuterJoins() {
        assertThat(dataCloudDatabaseMetadata.supportsLimitedOuterJoins()).isTrue();
    }

    @Test
    public void testGetSchemaTerm() {
        assertThat(dataCloudDatabaseMetadata.getSchemaTerm()).isEqualTo("schema");
    }

    @Test
    public void testGetProcedureTerm() {
        assertThat(dataCloudDatabaseMetadata.getProcedureTerm()).isEqualTo("procedure");
    }

    @Test
    public void testGetCatalogTerm() {
        assertThat(dataCloudDatabaseMetadata.getCatalogTerm()).isEqualTo("database");
    }

    @Test
    public void testIsCatalogAtStart() {
        assertThat(dataCloudDatabaseMetadata.isCatalogAtStart()).isTrue();
    }

    @Test
    public void testGetCatalogSeparator() {
        assertThat(dataCloudDatabaseMetadata.getCatalogSeparator()).isEqualTo(".");
    }

    @Test
    public void testSupportsSchemasInDataManipulation() {
        assertThat(dataCloudDatabaseMetadata.supportsSchemasInDataManipulation())
                .isFalse();
    }

    @Test
    public void testSupportsSchemasInProcedureCalls() {
        assertThat(dataCloudDatabaseMetadata.supportsSchemasInProcedureCalls()).isFalse();
    }

    @Test
    public void testSupportsSchemasInTableDefinitions() {
        assertThat(dataCloudDatabaseMetadata.supportsSchemasInTableDefinitions())
                .isFalse();
    }

    @Test
    public void testSupportsSchemasInIndexDefinitions() {
        assertThat(dataCloudDatabaseMetadata.supportsSchemasInIndexDefinitions())
                .isFalse();
    }

    @Test
    public void testSupportsSchemasInPrivilegeDefinitions() {
        assertThat(dataCloudDatabaseMetadata.supportsSchemasInPrivilegeDefinitions())
                .isFalse();
    }

    @Test
    public void testSupportsCatalogsInDataManipulation() {
        assertThat(dataCloudDatabaseMetadata.supportsCatalogsInDataManipulation())
                .isFalse();
    }

    @Test
    public void testSupportsCatalogsInProcedureCalls() {
        assertThat(dataCloudDatabaseMetadata.supportsCatalogsInProcedureCalls()).isFalse();
    }

    @Test
    public void testSupportsCatalogsInTableDefinitions() {
        assertThat(dataCloudDatabaseMetadata.supportsCatalogsInTableDefinitions())
                .isFalse();
    }

    @Test
    public void testSupportsCatalogsInIndexDefinitions() {
        assertThat(dataCloudDatabaseMetadata.supportsCatalogsInIndexDefinitions())
                .isFalse();
    }

    @Test
    public void testSupportsCatalogsInPrivilegeDefinitions() {
        assertThat(dataCloudDatabaseMetadata.supportsCatalogsInPrivilegeDefinitions())
                .isFalse();
    }

    @Test
    public void testSupportsPositionedDelete() {
        assertThat(dataCloudDatabaseMetadata.supportsPositionedDelete()).isFalse();
    }

    @Test
    public void testSupportsPositionedUpdate() {
        assertThat(dataCloudDatabaseMetadata.supportsPositionedUpdate()).isFalse();
    }

    @Test
    public void testSupportsSelectForUpdate() {
        assertThat(dataCloudDatabaseMetadata.supportsSelectForUpdate()).isFalse();
    }

    @Test
    public void testSupportsStoredProcedures() {
        assertThat(dataCloudDatabaseMetadata.supportsStoredProcedures()).isFalse();
    }

    @Test
    public void testSupportsSubqueriesInComparisons() {
        assertThat(dataCloudDatabaseMetadata.supportsSubqueriesInComparisons()).isTrue();
    }

    @Test
    public void testSupportsSubqueriesInExists() {
        assertThat(dataCloudDatabaseMetadata.supportsSubqueriesInExists()).isTrue();
    }

    @Test
    public void testSupportsSubqueriesInIns() {
        assertThat(dataCloudDatabaseMetadata.supportsSubqueriesInIns()).isTrue();
    }

    @Test
    public void testSupportsSubqueriesInQuantifieds() {
        assertThat(dataCloudDatabaseMetadata.supportsSubqueriesInQuantifieds()).isTrue();
    }

    @Test
    public void testSupportsCorrelatedSubqueries() {
        assertThat(dataCloudDatabaseMetadata.supportsCorrelatedSubqueries()).isTrue();
    }

    @Test
    public void testSupportsUnion() {
        assertThat(dataCloudDatabaseMetadata.supportsUnion()).isTrue();
    }

    @Test
    public void testSupportsUnionAll() {
        assertThat(dataCloudDatabaseMetadata.supportsUnionAll()).isTrue();
    }

    @Test
    public void testSupportsOpenCursorsAcrossCommit() {
        assertThat(dataCloudDatabaseMetadata.supportsOpenCursorsAcrossCommit()).isFalse();
    }

    @Test
    public void testSupportsOpenCursorsAcrossRollback() {
        assertThat(dataCloudDatabaseMetadata.supportsOpenCursorsAcrossRollback())
                .isFalse();
    }

    @Test
    public void testSupportsOpenStatementsAcrossCommit() {
        assertThat(dataCloudDatabaseMetadata.supportsOpenStatementsAcrossCommit())
                .isFalse();
    }

    @Test
    public void testSupportsOpenStatementsAcrossRollback() {
        assertThat(dataCloudDatabaseMetadata.supportsOpenStatementsAcrossRollback())
                .isFalse();
    }

    @Test
    public void testGetMaxBinaryLiteralLength() {
        assertThat(dataCloudDatabaseMetadata.getMaxBinaryLiteralLength()).isEqualTo(0);
    }

    @Test
    public void testGetMaxCharLiteralLength() {
        assertThat(dataCloudDatabaseMetadata.getMaxCharLiteralLength()).isEqualTo(0);
    }

    @Test
    public void testGetMaxColumnNameLength() {
        assertThat(dataCloudDatabaseMetadata.getMaxColumnNameLength()).isEqualTo(0);
    }

    @Test
    public void testGetMaxColumnsInGroupBy() {
        assertThat(dataCloudDatabaseMetadata.getMaxColumnsInGroupBy()).isEqualTo(0);
    }

    @Test
    public void testGetMaxColumnsInIndex() {
        assertThat(dataCloudDatabaseMetadata.getMaxColumnsInIndex()).isEqualTo(0);
    }

    @Test
    public void testGetMaxColumnsInOrderBy() {
        assertThat(dataCloudDatabaseMetadata.getMaxColumnsInOrderBy()).isEqualTo(0);
    }

    @Test
    public void testGetMaxColumnsInSelect() {
        assertThat(dataCloudDatabaseMetadata.getMaxColumnsInSelect()).isEqualTo(0);
    }

    @Test
    public void testGetMaxColumnsInTable() {
        assertThat(dataCloudDatabaseMetadata.getMaxColumnsInTable()).isEqualTo(0);
    }

    @Test
    public void testGetMaxConnections() {
        assertThat(dataCloudDatabaseMetadata.getMaxConnections()).isEqualTo(0);
    }

    @Test
    public void testGetMaxCursorNameLength() {
        assertThat(dataCloudDatabaseMetadata.getMaxCursorNameLength()).isEqualTo(0);
    }

    @Test
    public void testGetMaxIndexLength() {
        assertThat(dataCloudDatabaseMetadata.getMaxIndexLength()).isEqualTo(0);
    }

    @Test
    public void testGetMaxSchemaNameLength() {
        assertThat(dataCloudDatabaseMetadata.getMaxSchemaNameLength()).isEqualTo(0);
    }

    @Test
    public void testGetMaxProcedureNameLength() {
        assertThat(dataCloudDatabaseMetadata.getMaxProcedureNameLength()).isEqualTo(0);
    }

    @Test
    public void testGetMaxCatalogNameLength() {
        assertThat(dataCloudDatabaseMetadata.getMaxCatalogNameLength()).isEqualTo(0);
    }

    @Test
    public void testGetMaxRowSize() {
        assertThat(dataCloudDatabaseMetadata.getMaxRowSize()).isEqualTo(0);
    }

    @Test
    public void testDoesMaxRowSizeIncludeBlobs() {
        assertThat(dataCloudDatabaseMetadata.doesMaxRowSizeIncludeBlobs()).isFalse();
    }

    @Test
    public void testGetMaxStatementLength() {
        assertThat(dataCloudDatabaseMetadata.getMaxStatementLength()).isEqualTo(0);
    }

    @Test
    public void testGetMaxStatements() {
        assertThat(dataCloudDatabaseMetadata.getMaxStatements()).isEqualTo(0);
    }

    @Test
    public void testGetMaxTableNameLength() {
        assertThat(dataCloudDatabaseMetadata.getMaxTableNameLength()).isEqualTo(0);
    }

    @Test
    public void testGetMaxTablesInSelect() {
        assertThat(dataCloudDatabaseMetadata.getMaxTablesInSelect()).isEqualTo(0);
    }

    @Test
    public void testGetMaxUserNameLength() {
        assertThat(dataCloudDatabaseMetadata.getMaxUserNameLength()).isEqualTo(0);
    }

    @Test
    public void testGetDefaultTransactionIsolation() {
        assertThat(dataCloudDatabaseMetadata.getDefaultTransactionIsolation())
                .isEqualTo(Connection.TRANSACTION_REPEATABLE_READ);
    }

    @Test
    public void testSupportsTransactions() {
        assertThat(dataCloudDatabaseMetadata.supportsTransactions()).isTrue();
    }

    @Test
    public void testSupportsTransactionIsolationLevel() {
        assertThat(dataCloudDatabaseMetadata.supportsTransactionIsolationLevel(1))
                .isFalse();
    }

    @Test
    public void testSupportsDataDefinitionAndDataManipulationTransactions() {
        assertThat(dataCloudDatabaseMetadata.supportsDataDefinitionAndDataManipulationTransactions())
                .isFalse();
    }

    @Test
    public void testSupportsDataManipulationTransactionsOnly() {
        assertThat(dataCloudDatabaseMetadata.supportsDataManipulationTransactionsOnly())
                .isFalse();
    }

    @Test
    public void testDataDefinitionCausesTransactionCommit() {
        assertThat(dataCloudDatabaseMetadata.dataDefinitionCausesTransactionCommit())
                .isFalse();
    }

    @Test
    public void testDataDefinitionIgnoredInTransactions() {
        assertThat(dataCloudDatabaseMetadata.dataDefinitionIgnoredInTransactions())
                .isFalse();
    }

    @Test
    public void testGetProcedures() {
        assertThatThrownBy(() -> dataCloudDatabaseMetadata.getProcedures(
                        StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY))
                .isInstanceOf(SQLFeatureNotSupportedException.class);
    }

    @Test
    public void testGetProcedureColumns() {
        assertThatThrownBy(() -> dataCloudDatabaseMetadata.getProcedureColumns(
                        StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY))
                .isInstanceOf(SQLFeatureNotSupportedException.class);
    }

    @Test
    @SneakyThrows
    public void testGetTables() {
        String[] types = new String[] {};
        Mockito.when(resultSetMock.next())
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(false);

        Mockito.when(statement.executeQuery(anyString())).thenReturn(resultSetMock);
        Mockito.when(connection.createStatement()).thenReturn(statement);

        ResultSet resultSet = dataCloudDatabaseMetadata.getTables(null, "schemaName", "tableName", types);
        assertThat(resultSet.getMetaData().getColumnCount()).isEqualTo(NUM_TABLE_METADATA_COLUMNS);
        assertThat(resultSet.getMetaData().getColumnName(1)).isEqualTo("TABLE_CAT");
        assertThat(resultSet.getMetaData().getColumnName(2)).isEqualTo("TABLE_SCHEM");
        assertThat(resultSet.getMetaData().getColumnName(3)).isEqualTo("TABLE_NAME");
        assertThat(resultSet.getMetaData().getColumnName(4)).isEqualTo("TABLE_TYPE");
        assertThat(resultSet.getMetaData().getColumnName(5)).isEqualTo("REMARKS");
        assertThat(resultSet.getMetaData().getColumnName(6)).isEqualTo("TYPE_CAT");
        assertThat(resultSet.getMetaData().getColumnName(7)).isEqualTo("TYPE_SCHEM");
        assertThat(resultSet.getMetaData().getColumnName(8)).isEqualTo("TYPE_NAME");
        assertThat(resultSet.getMetaData().getColumnName(9)).isEqualTo("SELF_REFERENCING_COL_NAME");
        assertThat(resultSet.getMetaData().getColumnName(10)).isEqualTo("REF_GENERATION");

        assertThat(resultSet.getMetaData().getColumnTypeName(1)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(2)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(3)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(4)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(5)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(6)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(7)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(8)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(9)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(10)).isEqualTo("VARCHAR");
    }

    @Test
    @SneakyThrows
    public void testGetTablesNullValues() {
        Mockito.when(resultSetMock.next())
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(false);

        Mockito.when(statement.executeQuery(anyString())).thenReturn(resultSetMock);
        Mockito.when(connection.createStatement()).thenReturn(statement);

        ResultSet resultSet = dataCloudDatabaseMetadata.getTables(null, null, null, null);
        assertThat(resultSet.getMetaData().getColumnCount()).isEqualTo(10);
        assertThat(resultSet.getMetaData().getColumnName(1)).isEqualTo("TABLE_CAT");
        assertThat(resultSet.getMetaData().getColumnName(2)).isEqualTo("TABLE_SCHEM");
        assertThat(resultSet.getMetaData().getColumnName(3)).isEqualTo("TABLE_NAME");
        assertThat(resultSet.getMetaData().getColumnName(4)).isEqualTo("TABLE_TYPE");
        assertThat(resultSet.getMetaData().getColumnName(5)).isEqualTo("REMARKS");
        assertThat(resultSet.getMetaData().getColumnName(6)).isEqualTo("TYPE_CAT");
        assertThat(resultSet.getMetaData().getColumnName(7)).isEqualTo("TYPE_SCHEM");
        assertThat(resultSet.getMetaData().getColumnName(8)).isEqualTo("TYPE_NAME");
        assertThat(resultSet.getMetaData().getColumnName(9)).isEqualTo("SELF_REFERENCING_COL_NAME");
        assertThat(resultSet.getMetaData().getColumnName(10)).isEqualTo("REF_GENERATION");

        assertThat(resultSet.getMetaData().getColumnTypeName(1)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(2)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(3)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(4)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(5)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(6)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(7)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(8)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(9)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(10)).isEqualTo("VARCHAR");
    }

    @Test
    @SneakyThrows
    public void testGetTablesEmptyValues() {
        String[] emptyTypes = new String[] {};
        Mockito.when(resultSetMock.next())
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(false);
        Mockito.when(statement.executeQuery(anyString())).thenReturn(resultSetMock);
        Mockito.when(connection.createStatement()).thenReturn(statement);

        ResultSet resultSet =
                dataCloudDatabaseMetadata.getTables(null, StringUtils.EMPTY, StringUtils.EMPTY, emptyTypes);
        assertThat(resultSet.getMetaData().getColumnCount()).isEqualTo(10);
        assertThat(resultSet.getMetaData().getColumnName(1)).isEqualTo("TABLE_CAT");
        assertThat(resultSet.getMetaData().getColumnName(2)).isEqualTo("TABLE_SCHEM");
        assertThat(resultSet.getMetaData().getColumnName(3)).isEqualTo("TABLE_NAME");
        assertThat(resultSet.getMetaData().getColumnName(4)).isEqualTo("TABLE_TYPE");
        assertThat(resultSet.getMetaData().getColumnName(5)).isEqualTo("REMARKS");
        assertThat(resultSet.getMetaData().getColumnName(6)).isEqualTo("TYPE_CAT");
        assertThat(resultSet.getMetaData().getColumnName(7)).isEqualTo("TYPE_SCHEM");
        assertThat(resultSet.getMetaData().getColumnName(8)).isEqualTo("TYPE_NAME");
        assertThat(resultSet.getMetaData().getColumnName(9)).isEqualTo("SELF_REFERENCING_COL_NAME");
        assertThat(resultSet.getMetaData().getColumnName(10)).isEqualTo("REF_GENERATION");

        assertThat(resultSet.getMetaData().getColumnTypeName(1)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(2)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(3)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(4)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(5)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(6)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(7)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(8)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(9)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(10)).isEqualTo("VARCHAR");
    }

    @SneakyThrows
    @Test
    public void testGetDataspacesHandlesNullSupplier() {
        val jdbcUrl = JdbcURL.of("jdbc:salesforce-datacloud://login.salesforce.com");
        val sut = new DataCloudDatabaseMetadata(connection, jdbcUrl, null, null, "userName");

        assertThat(sut.getDataspaces()).isEqualTo(ImmutableList.of());
    }

    @SneakyThrows
    @Test
    public void testGetDataspacesRespectsSupplier() {
        val actual = UUID.randomUUID().toString();
        val jdbcUrl = JdbcURL.of("jdbc:salesforce-datacloud://login.salesforce.com");
        val sut = new DataCloudDatabaseMetadata(connection, jdbcUrl, null, () -> ImmutableList.of(actual), "userName");

        assertThat(sut.getDataspaces()).isEqualTo(ImmutableList.of(actual));
    }

    @SneakyThrows
    @Test
    public void testGetCatalogsHandlesNullLakehouseSupplier() {
        val sut = new DataCloudDatabaseMetadata(null, null, null, null, null);
        val actual = sut.getCatalogs();

        assertThat(actual.next()).isFalse();
    }

    @SneakyThrows
    @Test
    public void testGetCatalogsRespectsLakehouseSupplier() {
        val dataSpaceName = UUID.randomUUID().toString();

        ThrowingJdbcSupplier<String> lakehouse = () -> "lakehouse:" + FAKE_TENANT_ID + ";" + dataSpaceName;

        val sut = new DataCloudDatabaseMetadata(null, null, lakehouse, null, null);

        val actual = sut.getCatalogs();

        assertThat(actual.next()).isTrue();
        assertThat(actual.getString(1)).isEqualTo("lakehouse:" + FAKE_TENANT_ID + ";" + dataSpaceName);
        assertThat(actual.getMetaData().getColumnName(1)).isEqualTo("TABLE_CAT");
        assertThat(actual.next()).isFalse();
    }

    @Test
    @SneakyThrows
    public void testGetTableTypes() {

        ResultSet resultSet = dataCloudDatabaseMetadata.getTableTypes();
        assertThat(resultSet.getMetaData().getColumnCount()).isEqualTo(NUM_TABLE_TYPES_METADATA_COLUMNS);
        assertThat(resultSet.getMetaData().getColumnName(1)).isEqualTo("TABLE_TYPE");

        assertThat(resultSet.getMetaData().getColumnTypeName(1)).isEqualTo("VARCHAR");
    }

    @Test
    @SneakyThrows
    public void testGetTableTypesReturnsActualData() {
        // This test verifies that getTableTypes() returns actual table type names, not Map objects
        ResultSet resultSet = dataCloudDatabaseMetadata.getTableTypes();

        assertThat(resultSet.getMetaData().getColumnCount()).isEqualTo(NUM_TABLE_TYPES_METADATA_COLUMNS);

        // Collect all table types returned
        Set<String> tableTypes = new HashSet<>();
        while (resultSet.next()) {
            String tableType = resultSet.getString("TABLE_TYPE");
            assertThat(tableType).isNotNull();
            tableTypes.add(tableType);
        }

        // Verify we got expected table types
        assertThat(tableTypes).contains("TABLE", "VIEW");
        assertThat(tableTypes.size()).isGreaterThan(0);

        log.info("Table types returned: {}", tableTypes);
    }

    @Test
    @SneakyThrows
    public void testGetColumnsContainsCorrectMetadata() {
        Mockito.when(resultSetMock.next())
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(false);
        lenient().when(resultSetMock.getString("datatype")).thenReturn("text");

        Mockito.when(statement.executeQuery(anyString())).thenReturn(resultSetMock);
        Mockito.when(connection.createStatement()).thenReturn(statement);

        ResultSet resultSet = dataCloudDatabaseMetadata.getColumns(null, "schemaName", "tableName", "columnName");
        assertThat(resultSet.getMetaData().getColumnCount()).isEqualTo(NUM_COLUMN_METADATA_COLUMNS);

        assertThat(resultSet.getMetaData().getColumnName(1)).isEqualTo("TABLE_CAT");
        assertThat(resultSet.getMetaData().getColumnTypeName(1)).isEqualTo("VARCHAR");

        assertThat(resultSet.getMetaData().getColumnName(2)).isEqualTo("TABLE_SCHEM");
        assertThat(resultSet.getMetaData().getColumnTypeName(2)).isEqualTo("VARCHAR");

        assertThat(resultSet.getMetaData().getColumnName(3)).isEqualTo("TABLE_NAME");
        assertThat(resultSet.getMetaData().getColumnTypeName(3)).isEqualTo("VARCHAR");

        assertThat(resultSet.getMetaData().getColumnName(4)).isEqualTo("COLUMN_NAME");
        assertThat(resultSet.getMetaData().getColumnTypeName(4)).isEqualTo("VARCHAR");

        assertThat(resultSet.getMetaData().getColumnName(5)).isEqualTo("DATA_TYPE");
        assertThat(resultSet.getMetaData().getColumnTypeName(5)).isEqualTo("INTEGER");

        assertThat(resultSet.getMetaData().getColumnName(6)).isEqualTo("TYPE_NAME");
        assertThat(resultSet.getMetaData().getColumnTypeName(6)).isEqualTo("VARCHAR");

        assertThat(resultSet.getMetaData().getColumnName(7)).isEqualTo("COLUMN_SIZE");
        assertThat(resultSet.getMetaData().getColumnTypeName(7)).isEqualTo("INTEGER");

        assertThat(resultSet.getMetaData().getColumnName(8)).isEqualTo("BUFFER_LENGTH");
        assertThat(resultSet.getMetaData().getColumnTypeName(8)).isEqualTo("INTEGER");

        assertThat(resultSet.getMetaData().getColumnName(9)).isEqualTo("DECIMAL_DIGITS");
        assertThat(resultSet.getMetaData().getColumnTypeName(9)).isEqualTo("INTEGER");

        assertThat(resultSet.getMetaData().getColumnName(10)).isEqualTo("NUM_PREC_RADIX");
        assertThat(resultSet.getMetaData().getColumnTypeName(10)).isEqualTo("INTEGER");

        assertThat(resultSet.getMetaData().getColumnName(11)).isEqualTo("NULLABLE");
        assertThat(resultSet.getMetaData().getColumnTypeName(11)).isEqualTo("INTEGER");

        assertThat(resultSet.getMetaData().getColumnName(12)).isEqualTo("REMARKS");
        assertThat(resultSet.getMetaData().getColumnTypeName(12)).isEqualTo("VARCHAR");

        assertThat(resultSet.getMetaData().getColumnName(13)).isEqualTo("COLUMN_DEF");
        assertThat(resultSet.getMetaData().getColumnTypeName(13)).isEqualTo("VARCHAR");

        assertThat(resultSet.getMetaData().getColumnName(14)).isEqualTo("SQL_DATA_TYPE");
        assertThat(resultSet.getMetaData().getColumnTypeName(14)).isEqualTo("INTEGER");

        assertThat(resultSet.getMetaData().getColumnName(15)).isEqualTo("SQL_DATETIME_SUB");
        assertThat(resultSet.getMetaData().getColumnTypeName(15)).isEqualTo("INTEGER");

        assertThat(resultSet.getMetaData().getColumnName(16)).isEqualTo("CHAR_OCTET_LENGTH");
        assertThat(resultSet.getMetaData().getColumnTypeName(16)).isEqualTo("INTEGER");

        assertThat(resultSet.getMetaData().getColumnName(17)).isEqualTo("ORDINAL_POSITION");
        assertThat(resultSet.getMetaData().getColumnTypeName(17)).isEqualTo("INTEGER");

        assertThat(resultSet.getMetaData().getColumnName(18)).isEqualTo("IS_NULLABLE");
        assertThat(resultSet.getMetaData().getColumnTypeName(18)).isEqualTo("VARCHAR");

        assertThat(resultSet.getMetaData().getColumnName(19)).isEqualTo("SCOPE_CATALOG");
        assertThat(resultSet.getMetaData().getColumnTypeName(19)).isEqualTo("VARCHAR");

        assertThat(resultSet.getMetaData().getColumnName(20)).isEqualTo("SCOPE_SCHEMA");
        assertThat(resultSet.getMetaData().getColumnTypeName(20)).isEqualTo("VARCHAR");

        assertThat(resultSet.getMetaData().getColumnName(21)).isEqualTo("SCOPE_TABLE");
        assertThat(resultSet.getMetaData().getColumnTypeName(21)).isEqualTo("VARCHAR");

        assertThat(resultSet.getMetaData().getColumnName(22)).isEqualTo("SOURCE_DATA_TYPE");
        assertThat(resultSet.getMetaData().getColumnTypeName(22)).isEqualTo("SMALLINT");

        assertThat(resultSet.getMetaData().getColumnName(23)).isEqualTo("IS_AUTOINCREMENT");
        assertThat(resultSet.getMetaData().getColumnTypeName(23)).isEqualTo("VARCHAR");

        assertThat(resultSet.getMetaData().getColumnName(24)).isEqualTo("IS_GENERATEDCOLUMN");
        assertThat(resultSet.getMetaData().getColumnTypeName(24)).isEqualTo("VARCHAR");
    }

    @Test
    @SneakyThrows
    public void testGetColumnsNullValues() {
        Mockito.when(statement.executeQuery(anyString())).thenReturn(resultSetMock);
        Mockito.when(connection.createStatement()).thenReturn(statement);
        Mockito.when(resultSetMock.next())
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(false);
        lenient().when(resultSetMock.getString("datatype")).thenReturn("text");
        Mockito.when(statement.executeQuery(anyString())).thenReturn(resultSetMock);

        ResultSet resultSet = dataCloudDatabaseMetadata.getColumns(null, null, null, null);
        assertThat(resultSet.getMetaData().getColumnCount()).isEqualTo(24);
        assertThat(resultSet.next()).isTrue();
    }

    @Test
    @SneakyThrows
    public void testGetColumnsEmptyValues() {
        Mockito.when(statement.executeQuery(anyString())).thenReturn(resultSetMock);
        Mockito.when(connection.createStatement()).thenReturn(statement);
        Mockito.when(resultSetMock.next())
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(false);
        lenient().when(resultSetMock.getString("datatype")).thenReturn("text");
        Mockito.when(statement.executeQuery(anyString())).thenReturn(resultSetMock);
        Mockito.when(connection.createStatement()).thenReturn(statement);

        ResultSet resultSet =
                dataCloudDatabaseMetadata.getColumns(null, StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY);
        assertThat(resultSet.getMetaData().getColumnCount()).isEqualTo(24);
        assertThat(resultSet.next()).isTrue();
    }

    @Test
    public void testTestTest() throws SQLException {
        Integer ordinalValue = 5;
        Mockito.when(statement.executeQuery(anyString())).thenReturn(resultSetMock);
        Mockito.when(connection.createStatement()).thenReturn(statement);
        Mockito.when(resultSetMock.next()).thenReturn(true).thenReturn(false);
        Mockito.when(resultSetMock.getString("nspname")).thenReturn(StringUtils.EMPTY);
        Mockito.when(resultSetMock.getString("relname")).thenReturn(StringUtils.EMPTY);
        Mockito.when(resultSetMock.getString("attname")).thenReturn(StringUtils.EMPTY);
        Mockito.when(resultSetMock.getString("attname")).thenReturn(StringUtils.EMPTY);
        Mockito.when(resultSetMock.getString("datatype")).thenReturn("TEXT");
        Mockito.when(resultSetMock.getBoolean("attnotnull")).thenReturn(true);
        Mockito.when(resultSetMock.getString("description")).thenReturn(StringUtils.EMPTY);
        Mockito.when(resultSetMock.getString("adsrc")).thenReturn(StringUtils.EMPTY);
        Mockito.when(resultSetMock.getInt("attnum")).thenReturn(ordinalValue);
        Mockito.when(resultSetMock.getBoolean("attnotnull")).thenReturn(true);
        Mockito.when(resultSetMock.getString("attidentity")).thenReturn(StringUtils.EMPTY);
        Mockito.when(resultSetMock.getString("adsrc")).thenReturn(StringUtils.EMPTY);
        Mockito.when(resultSetMock.getString("attgenerated")).thenReturn(StringUtils.EMPTY);

        ResultSet columnResultSet = QueryMetadataUtil.createColumnResultSet(
                StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY, connection);
        while (columnResultSet.next()) {
            // TYPE_NAME row value is the JDBC-derived type name for the column's HyperType.
            assertThat(columnResultSet.getString("TYPE_NAME")).isEqualTo("VARCHAR");
            assertThat(columnResultSet.getInt("DATA_TYPE")).isEqualTo(12);
            // NULLABLE is an INTEGER column. Arrow-backed getInt reports the nullability enum
            // (0 = columnNoNulls). BaseIntVectorAccessor.getBoolean follows ResultSet.getBoolean's
            // spec text strictly — only 0 and 1 coerce; any other integer throws.
            assertThat(columnResultSet.getInt("NULLABLE")).isEqualTo(0);
            assertThat(columnResultSet.getBoolean("NULLABLE")).isFalse();
            assertThat(columnResultSet.getInt("ORDINAL_POSITION")).isEqualTo(ordinalValue);
            assertThatThrownBy(() -> columnResultSet.getBoolean("ORDINAL_POSITION"))
                    .isInstanceOf(SQLException.class)
                    .hasMessageContaining("Cannot coerce integer value");
            assertThat(columnResultSet.getByte("ORDINAL_POSITION")).isEqualTo(ordinalValue.byteValue());
        }
    }

    @Test
    public void testMetadataColumnAccessors() throws SQLException {
        Integer ordinalValue = 500;
        String test = "12345678900835413263839";
        Mockito.when(statement.executeQuery(anyString())).thenReturn(resultSetMock);
        Mockito.when(connection.createStatement()).thenReturn(statement);
        Mockito.when(resultSetMock.next()).thenReturn(true).thenReturn(false);
        Mockito.when(resultSetMock.getString("nspname")).thenReturn(StringUtils.EMPTY);
        Mockito.when(resultSetMock.getString("relname")).thenReturn(StringUtils.EMPTY);
        Mockito.when(resultSetMock.getString("attname")).thenReturn(StringUtils.EMPTY);
        Mockito.when(resultSetMock.getString("attname")).thenReturn(StringUtils.EMPTY);
        Mockito.when(resultSetMock.getString("datatype")).thenReturn("TEXT");
        Mockito.when(resultSetMock.getBoolean("attnotnull")).thenReturn(true);
        Mockito.when(resultSetMock.getString("description")).thenReturn(test);
        Mockito.when(resultSetMock.getString("adsrc")).thenReturn(StringUtils.EMPTY);
        Mockito.when(resultSetMock.getInt("attnum")).thenReturn(ordinalValue);
        Mockito.when(resultSetMock.getBoolean("attnotnull")).thenReturn(true);
        Mockito.when(resultSetMock.getString("attidentity")).thenReturn(StringUtils.EMPTY);
        Mockito.when(resultSetMock.getString("adsrc")).thenReturn(StringUtils.EMPTY);
        Mockito.when(resultSetMock.getString("attgenerated")).thenReturn(StringUtils.EMPTY);

        ResultSet columnResultSet = QueryMetadataUtil.createColumnResultSet(
                StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY, connection);
        while (columnResultSet.next()) {
            // Integer accessor widens to all numeric getters.
            assertThat(columnResultSet.getDouble("DATA_TYPE")).isEqualTo(12);
            assertThat(columnResultSet.getShort("DATA_TYPE")).isEqualTo(new Short("12"));
            assertThat(columnResultSet.getFloat("DATA_TYPE")).isEqualTo(12);
            assertThat(columnResultSet.getBigDecimal("DATA_TYPE")).isEqualTo(new BigDecimal(12));
            assertThat(columnResultSet.getLong("DATA_TYPE")).isEqualTo(12);

            assertThat(columnResultSet.getObject("TYPE_NAME")).isEqualTo("VARCHAR");
            assertThat(columnResultSet.getObject("DATA_TYPE")).isEqualTo(12);
            assertThat(columnResultSet.getObject("DATA_TYPE", new HashMap<>())).isEqualTo(12);
            assertThat(columnResultSet.getObject("TYPE_NAME", String.class)).isEqualTo("VARCHAR");

            // Requesting an Integer column as Boolean is not supported by the Arrow int accessor.
            assertThrows(SQLException.class, () -> columnResultSet.getObject("ORDINAL_POSITION", Boolean.class));
            // Numeric accessors on a VARCHAR column are not supported by the Arrow varchar
            // accessor — they throw SQLFeatureNotSupportedException (a SQLException).
            assertThrows(SQLException.class, () -> columnResultSet.getBigDecimal("TYPE_NAME"));
            assertThrows(SQLException.class, () -> columnResultSet.getDouble("TYPE_NAME"));
            assertThrows(SQLException.class, () -> columnResultSet.getLong("TYPE_NAME"));
            assertThrows(SQLException.class, () -> columnResultSet.getInt("TYPE_NAME"));
            // getByte on an int column is supported by BaseIntVectorAccessor, so this should NOT
            // throw — remove the expectation.
            assertThat(columnResultSet.getByte("ORDINAL_POSITION")).isEqualTo(ordinalValue.byteValue());

            // Date/Time getters on an integer column are not supported by the Arrow int accessor.
            assertThrows(SQLException.class, () -> columnResultSet.getDate("ORDINAL_POSITION"));
            assertThrows(SQLException.class, () -> columnResultSet.getTimestamp("ORDINAL_POSITION"));
            assertThrows(SQLException.class, () -> columnResultSet.getTime("ORDINAL_POSITION"));
            assertThrows(SQLException.class, () -> columnResultSet.getDate("ORDINAL_POSITION", null));
            assertThrows(SQLException.class, () -> columnResultSet.getTimestamp("ORDINAL_POSITION"));
            assertThrows(SQLException.class, () -> columnResultSet.getTime("ORDINAL_POSITION", null));

            assertThrows(SQLFeatureNotSupportedException.class, () -> columnResultSet.getBlob("ORDINAL_POSITION"));
            assertThrows(SQLFeatureNotSupportedException.class, () -> columnResultSet.getClob("ORDINAL_POSITION"));
            assertThrows(SQLFeatureNotSupportedException.class, () -> columnResultSet.getNClob("ORDINAL_POSITION"));
            assertThrows(SQLFeatureNotSupportedException.class, () -> columnResultSet.getRef("ORDINAL_POSITION"));
            assertThrows(SQLFeatureNotSupportedException.class, () -> columnResultSet.getURL("ORDINAL_POSITION"));
            assertThrows(SQLFeatureNotSupportedException.class, () -> columnResultSet.getRowId("ORDINAL_POSITION"));
            assertThrows(SQLFeatureNotSupportedException.class, () -> columnResultSet.getSQLXML("ORDINAL_POSITION"));
            assertThrows(SQLFeatureNotSupportedException.class, () -> columnResultSet.getNString("ORDINAL_POSITION"));
            assertThrows(
                    SQLFeatureNotSupportedException.class,
                    () -> columnResultSet.getNCharacterStream("ORDINAL_POSITION"));
            assertThrows(
                    SQLFeatureNotSupportedException.class, () -> columnResultSet.getAsciiStream("ORDINAL_POSITION"));
            assertThrows(
                    SQLFeatureNotSupportedException.class, () -> columnResultSet.getUnicodeStream("ORDINAL_POSITION"));
            assertThrows(
                    SQLFeatureNotSupportedException.class, () -> columnResultSet.getBinaryStream("ORDINAL_POSITION"));
            assertThrows(
                    SQLFeatureNotSupportedException.class,
                    () -> columnResultSet.getCharacterStream("ORDINAL_POSITION"));
        }
    }

    @Test
    public void testGetColumnPrivileges() throws SQLException {
        assertExpectedEmptyResultSet(dataCloudDatabaseMetadata.getColumnPrivileges(
                StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY));
    }

    @Test
    @SneakyThrows
    public void testGetTablePrivileges() {
        assertExpectedEmptyResultSet(
                dataCloudDatabaseMetadata.getTablePrivileges(StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY));
    }

    @Test
    @SneakyThrows
    public void testGetBestRowIdentifier() {
        assertExpectedEmptyResultSet(dataCloudDatabaseMetadata.getBestRowIdentifier(
                StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY, 1, true));
    }

    @Test
    @SneakyThrows
    public void testGetVersionColumns() {
        assertExpectedEmptyResultSet(
                dataCloudDatabaseMetadata.getVersionColumns(StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY));
    }

    @Test
    @SneakyThrows
    public void testGetPrimaryKeys() {
        assertExpectedEmptyResultSet(
                dataCloudDatabaseMetadata.getPrimaryKeys(StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY));
    }

    @Test
    @SneakyThrows
    public void testGetImportedKeys() {
        assertExpectedEmptyResultSet(
                dataCloudDatabaseMetadata.getImportedKeys(StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY));
    }

    @Test
    @SneakyThrows
    public void testGetExportedKeys() {
        assertExpectedEmptyResultSet(
                dataCloudDatabaseMetadata.getExportedKeys(StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY));
    }

    @Test
    @SneakyThrows
    public void testGetCrossReference() {
        assertExpectedEmptyResultSet(dataCloudDatabaseMetadata.getCrossReference(
                StringUtils.EMPTY,
                StringUtils.EMPTY,
                StringUtils.EMPTY,
                StringUtils.EMPTY,
                StringUtils.EMPTY,
                StringUtils.EMPTY));
    }

    @Test
    @SneakyThrows
    public void testGetTypeInfo() throws SQLException {
        ResultSet resultSet = dataCloudDatabaseMetadata.getTypeInfo();
        assertThat(resultSet.getMetaData().getColumnCount()).isEqualTo(18);
        assertThat(resultSet.getMetaData().getColumnName(1)).isEqualTo("TYPE_NAME");
        assertThat(resultSet.getMetaData().getColumnName(2)).isEqualTo("DATA_TYPE");
        assertThat(resultSet.getMetaData().getColumnName(3)).isEqualTo("PRECISION");

        int rowCount = 0;
        while (resultSet.next()) {
            rowCount++;
            String typeName = resultSet.getString("TYPE_NAME");
            assertThat(typeName).isNotEmpty();
            int dataType = resultSet.getInt("DATA_TYPE");
            assertThat(dataType).isNotEqualTo(0);
            assertThat(resultSet.getShort("NULLABLE")).isEqualTo((short) java.sql.DatabaseMetaData.typeNullable);
            // The four boolean columns are now declared as BIT/BOOLEAN per JDBC spec, so
            // getBoolean returns the actual flag instead of throwing on the old VARCHAR path.
            resultSet.getBoolean("CASE_SENSITIVE");
            resultSet.getBoolean("UNSIGNED_ATTRIBUTE");
            resultSet.getBoolean("FIXED_PREC_SCALE");
            resultSet.getBoolean("AUTO_INCREMENT");
        }
        assertThat(rowCount)
                .as("getTypeInfo should return one row per HyperTypeKind")
                .isGreaterThan(10);
    }

    @Test
    @SneakyThrows
    public void testGetIndexInfo() {
        assertExpectedEmptyResultSet(dataCloudDatabaseMetadata.getIndexInfo(
                StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY, true, true));
    }

    @Test
    public void testSupportsResultSetType() {
        assertThat(dataCloudDatabaseMetadata.supportsResultSetType(1)).isFalse();
    }

    @Test
    public void testSupportsResultSetConcurrency() {
        assertThat(dataCloudDatabaseMetadata.supportsResultSetConcurrency(1, 1)).isFalse();
    }

    @Test
    public void testOwnUpdatesAreVisible() {
        assertThat(dataCloudDatabaseMetadata.ownUpdatesAreVisible(1)).isFalse();
    }

    @Test
    public void testOwnDeletesAreVisible() {
        assertThat(dataCloudDatabaseMetadata.ownDeletesAreVisible(1)).isFalse();
    }

    @Test
    public void testOwnInsertsAreVisible() {
        assertThat(dataCloudDatabaseMetadata.ownInsertsAreVisible(1)).isFalse();
    }

    @Test
    public void testOthersUpdatesAreVisible() {
        assertThat(dataCloudDatabaseMetadata.othersUpdatesAreVisible(1)).isFalse();
    }

    @Test
    public void testOthersDeletesAreVisible() {
        assertThat(dataCloudDatabaseMetadata.othersDeletesAreVisible(1)).isFalse();
    }

    @Test
    public void testOthersInsertsAreVisible() {
        assertThat(dataCloudDatabaseMetadata.othersInsertsAreVisible(1)).isFalse();
    }

    @Test
    public void testUpdatesAreDetected() {
        assertThat(dataCloudDatabaseMetadata.updatesAreDetected(1)).isFalse();
    }

    @Test
    public void testDeletesAreDetected() {
        assertThat(dataCloudDatabaseMetadata.deletesAreDetected(1)).isFalse();
    }

    @Test
    public void testInsertsAreDetected() {
        assertThat(dataCloudDatabaseMetadata.insertsAreDetected(1)).isFalse();
    }

    @Test
    public void testSupportsBatchUpdates() {
        assertThat(dataCloudDatabaseMetadata.supportsBatchUpdates()).isFalse();
    }

    @Test
    public void testGetUDTs() {
        assertThatThrownBy(() -> dataCloudDatabaseMetadata.getUDTs(
                        StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY, new int[] {}))
                .isInstanceOf(SQLFeatureNotSupportedException.class);
    }

    @Test
    public void testGetConnection() {
        assertThat(dataCloudDatabaseMetadata.getConnection()).isSameAs(connection);
    }

    @Test
    public void testSupportsSavepoints() {
        assertThat(dataCloudDatabaseMetadata.supportsSavepoints()).isFalse();
    }

    @Test
    public void testSupportsNamedParameters() {
        assertThat(dataCloudDatabaseMetadata.supportsNamedParameters()).isFalse();
    }

    @Test
    public void testSupportsMultipleOpenResults() {
        assertThat(dataCloudDatabaseMetadata.supportsMultipleOpenResults()).isFalse();
    }

    @Test
    public void testSupportsGetGeneratedKeys() {
        assertThat(dataCloudDatabaseMetadata.supportsGetGeneratedKeys()).isFalse();
    }

    @Test
    public void testGetSuperTypes() {
        assertThatThrownBy(() -> dataCloudDatabaseMetadata.getSuperTypes(
                        StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY))
                .isInstanceOf(SQLFeatureNotSupportedException.class);
    }

    @Test
    public void testGetSuperTables() {
        assertThatThrownBy(() -> dataCloudDatabaseMetadata.getSuperTables(
                        StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY))
                .isInstanceOf(SQLFeatureNotSupportedException.class);
    }

    @Test
    public void testGetAttributes() {
        assertThatThrownBy(() -> dataCloudDatabaseMetadata.getAttributes(
                        StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY))
                .isInstanceOf(SQLFeatureNotSupportedException.class);
    }

    @Test
    public void testSupportsResultSetHoldability() {
        assertThat(dataCloudDatabaseMetadata.supportsResultSetHoldability(1)).isFalse();
    }

    @Test
    public void testGetResultSetHoldability() {
        assertThat(dataCloudDatabaseMetadata.getResultSetHoldability())
                .isEqualTo(java.sql.ResultSet.HOLD_CURSORS_OVER_COMMIT);
    }

    @Test
    public void testGetDatabaseMajorVersion() {
        assertThat(dataCloudDatabaseMetadata.getDatabaseMajorVersion()).isEqualTo(1);
    }

    @Test
    public void testGetDatabaseMinorVersion() {
        assertThat(dataCloudDatabaseMetadata.getDatabaseMinorVersion()).isEqualTo(0);
    }

    @Test
    public void testGetJDBCMajorVersion() {
        assertThat(dataCloudDatabaseMetadata.getJDBCMajorVersion()).isEqualTo(4);
    }

    @Test
    public void testGetJDBCMinorVersion() {
        assertThat(dataCloudDatabaseMetadata.getJDBCMinorVersion()).isEqualTo(0);
    }

    @Test
    public void testGetSQLStateType() {
        assertThat(dataCloudDatabaseMetadata.getSQLStateType()).isEqualTo(java.sql.DatabaseMetaData.sqlStateSQL);
    }

    @Test
    public void testLocatorsUpdateCopy() {
        assertThat(dataCloudDatabaseMetadata.locatorsUpdateCopy()).isFalse();
    }

    @Test
    public void testSupportsStatementPooling() {
        assertThat(dataCloudDatabaseMetadata.supportsStatementPooling()).isFalse();
    }

    @Test
    public void testGetRowIdLifetime() {
        assertThat(dataCloudDatabaseMetadata.getRowIdLifetime()).isNull();
    }

    @Test
    @SneakyThrows
    public void testGetSchemas() {
        Mockito.when(resultSetMock.next()).thenReturn(true).thenReturn(true).thenReturn(false);
        Mockito.when(statement.executeQuery(anyString())).thenReturn(resultSetMock);
        Mockito.when(connection.createStatement()).thenReturn(statement);
        Mockito.when(resultSetMock.getString("TABLE_SCHEM")).thenReturn(null);
        Mockito.when(resultSetMock.getString("TABLE_CATALOG")).thenReturn(null);

        ResultSet resultSet = dataCloudDatabaseMetadata.getSchemas();
        assertThat(resultSet.getMetaData().getColumnCount()).isEqualTo(NUM_SCHEMA_METADATA_COLUMNS);

        assertThat(resultSet.getMetaData().getColumnName(1)).isEqualTo("TABLE_SCHEM");
        assertThat(resultSet.getMetaData().getColumnName(2)).isEqualTo("TABLE_CATALOG");
        while (resultSet.next()) {
            assertThat(resultSet.getString("TABLE_SCHEM")).isEqualTo(null);
            assertThat(resultSet.getString("TABLE_CATALOG")).isEqualTo(null);
        }

        assertThat(resultSet.getMetaData().getColumnTypeName(1)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(2)).isEqualTo("VARCHAR");
    }

    @Test
    @SneakyThrows
    public void testGetSchemasCatalogAndSchemaPattern() {
        String schemaPattern = "public";
        String tableCatalog = "catalog";
        Mockito.when(resultSetMock.next()).thenReturn(true).thenReturn(true).thenReturn(false);
        Mockito.when(statement.executeQuery(anyString())).thenReturn(resultSetMock);
        Mockito.when(connection.createStatement()).thenReturn(statement);
        Mockito.when(resultSetMock.getString("TABLE_SCHEM")).thenReturn(schemaPattern);
        Mockito.when(resultSetMock.getString("TABLE_CATALOG")).thenReturn(tableCatalog);

        ResultSet resultSet = dataCloudDatabaseMetadata.getSchemas(null, "schemaName");
        assertThat(resultSet.getMetaData().getColumnCount()).isEqualTo(NUM_SCHEMA_METADATA_COLUMNS);
        assertThat(resultSet.getMetaData().getColumnName(1)).isEqualTo("TABLE_SCHEM");
        assertThat(resultSet.getMetaData().getColumnName(2)).isEqualTo("TABLE_CATALOG");
        while (resultSet.next()) {
            assertThat(resultSet.getString("TABLE_SCHEM")).isEqualTo(schemaPattern);
            assertThat(resultSet.getString("TABLE_CATALOG")).isEqualTo(tableCatalog);
        }

        assertThat(resultSet.getMetaData().getColumnTypeName(1)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(2)).isEqualTo("VARCHAR");
    }

    @Test
    @SneakyThrows
    public void testGetSchemasCatalogAndSchemaPatternNullValues() {
        Mockito.when(resultSetMock.next()).thenReturn(true).thenReturn(true).thenReturn(false);
        Mockito.when(statement.executeQuery(anyString())).thenReturn(resultSetMock);
        Mockito.when(connection.createStatement()).thenReturn(statement);
        Mockito.when(resultSetMock.getString("TABLE_SCHEM")).thenReturn(null);
        Mockito.when(resultSetMock.getString("TABLE_CATALOG")).thenReturn(null);

        ResultSet resultSet = dataCloudDatabaseMetadata.getSchemas(null, null);
        assertThat(resultSet.getMetaData().getColumnCount()).isEqualTo(NUM_SCHEMA_METADATA_COLUMNS);

        assertThat(resultSet.getMetaData().getColumnName(1)).isEqualTo("TABLE_SCHEM");
        assertThat(resultSet.getMetaData().getColumnName(2)).isEqualTo("TABLE_CATALOG");
        while (resultSet.next()) {
            assertThat(resultSet.getString("TABLE_SCHEM")).isEqualTo(null);
            assertThat(resultSet.getString("TABLE_CATALOG")).isEqualTo(null);
        }

        assertThat(resultSet.getMetaData().getColumnTypeName(1)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(2)).isEqualTo("VARCHAR");
    }

    @Test
    @SneakyThrows
    public void testGetSchemasEmptyValues() {
        Mockito.when(statement.executeQuery(anyString())).thenReturn(resultSetMock);
        Mockito.when(connection.createStatement()).thenReturn(statement);
        Mockito.when(resultSetMock.next()).thenReturn(true).thenReturn(true).thenReturn(false);
        Mockito.when(resultSetMock.getString("TABLE_SCHEM")).thenReturn(null);
        Mockito.when(resultSetMock.getString("TABLE_CATALOG")).thenReturn(null);

        ResultSet resultSet = dataCloudDatabaseMetadata.getSchemas(StringUtils.EMPTY, StringUtils.EMPTY);
        assertThat(resultSet.getMetaData().getColumnCount()).isEqualTo(NUM_SCHEMA_METADATA_COLUMNS);
        assertThat(resultSet.getMetaData().getColumnName(1)).isEqualTo("TABLE_SCHEM");
        assertThat(resultSet.getMetaData().getColumnName(2)).isEqualTo("TABLE_CATALOG");
        while (resultSet.next()) {
            assertThat(resultSet.getString("TABLE_SCHEM")).isEqualTo(null);
            assertThat(resultSet.getString("TABLE_CATALOG")).isEqualTo(null);
        }

        assertThat(resultSet.getMetaData().getColumnTypeName(1)).isEqualTo("VARCHAR");
        assertThat(resultSet.getMetaData().getColumnTypeName(2)).isEqualTo("VARCHAR");
    }

    @Test
    public void testSupportsStoredFunctionsUsingCallSyntax() {
        assertThat(dataCloudDatabaseMetadata.supportsStoredFunctionsUsingCallSyntax())
                .isFalse();
    }

    @Test
    public void testAutoCommitFailureClosesAllResultSets() {
        assertThat(dataCloudDatabaseMetadata.autoCommitFailureClosesAllResultSets())
                .isFalse();
    }

    @Test
    public void testGetClientInfoProperties() {
        assertThatThrownBy(() -> dataCloudDatabaseMetadata.getClientInfoProperties())
                .isInstanceOf(SQLFeatureNotSupportedException.class);
    }

    @Test
    public void testGetFunctions() {
        assertThatThrownBy(() ->
                        dataCloudDatabaseMetadata.getFunctions(StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY))
                .isInstanceOf(SQLFeatureNotSupportedException.class);
    }

    @Test
    public void testGetFunctionColumns() {
        assertThatThrownBy(() -> dataCloudDatabaseMetadata.getFunctionColumns(
                        StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY))
                .isInstanceOf(SQLFeatureNotSupportedException.class);
    }

    @Test
    public void testGetPseudoColumns() {
        assertThatThrownBy(() -> dataCloudDatabaseMetadata.getPseudoColumns(
                        StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY))
                .isInstanceOf(SQLFeatureNotSupportedException.class);
    }

    @Test
    public void testGeneratedKeyAlwaysReturned() {
        assertThat(dataCloudDatabaseMetadata.generatedKeyAlwaysReturned()).isFalse();
    }

    @Test
    public void testUnwrap() {
        try {
            assertThat(dataCloudDatabaseMetadata.unwrap(DataCloudDatabaseMetadata.class))
                    .isInstanceOf(DataCloudDatabaseMetadata.class);
        } catch (Exception e) {
            fail("Uncaught Exception", e);
        }
        val ex = assertThrows(SQLException.class, () -> dataCloudDatabaseMetadata.unwrap(String.class));
    }

    @Test
    public void testIsWrapperFor() {
        try {
            assertThat(dataCloudDatabaseMetadata.isWrapperFor(DataCloudDatabaseMetadata.class))
                    .isTrue();
        } catch (Exception e) {
            fail("Uncaught Exception", e);
        }
    }

    @Test
    public void testQuoteStringLiteral() {
        String unescapedString = "unescaped";
        String actual = QueryMetadataUtil.quoteStringLiteral(unescapedString);
        assertThat(actual).isEqualTo("'unescaped'");
    }

    @Test
    public void testQuoteStringLiteralSingleQuote() {
        char singleQuote = '\'';
        assertThat(QueryMetadataUtil.quoteStringLiteral(String.valueOf(singleQuote)))
                .isEqualTo("''''");
    }

    @Test
    public void testQuoteStringLiteralBackslash() {
        char backslash = '\\';
        assertThat(QueryMetadataUtil.quoteStringLiteral(String.valueOf(backslash)))
                .isEqualTo("E'\\\\'");
    }

    @Test
    public void testQuoteStringLiteralNewline() {
        char newLine = '\n';
        assertThat(QueryMetadataUtil.quoteStringLiteral(String.valueOf(newLine)))
                .isEqualTo("E'\\n'");
    }

    @Test
    public void testQuoteStringLiteralCarriageReturn() {
        char carriageReturn = '\r';
        assertThat(QueryMetadataUtil.quoteStringLiteral(String.valueOf(carriageReturn)))
                .isEqualTo("E'\\r'");
    }

    @Test
    public void testQuoteStringLiteralTab() {
        char tab = '\t';
        assertThat(QueryMetadataUtil.quoteStringLiteral(String.valueOf(tab))).isEqualTo("E'\\t'");
    }

    @Test
    public void testQuoteStringLiteralBackspace() {
        char backspace = '\b';
        assertThat(QueryMetadataUtil.quoteStringLiteral(String.valueOf(backspace)))
                .isEqualTo("E'\\b'");
    }

    @Test
    public void testQuoteStringLiteralFormFeed() {
        char formFeed = '\f';
        assertThat(QueryMetadataUtil.quoteStringLiteral(String.valueOf(formFeed)))
                .isEqualTo("E'\\f'");
    }

    @SneakyThrows
    private void assertExpectedEmptyResultSet(ResultSet resultSet) {
        assertThat(resultSet).isNotNull();
        assertFalse(resultSet.next());
    }
}
