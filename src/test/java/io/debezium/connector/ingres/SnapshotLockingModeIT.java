/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.ingres;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;
import java.util.List;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.config.Field;
import io.debezium.connector.ingres.IngresConnectorConfig.SnapshotIsolationMode;
import io.debezium.connector.ingres.IngresConnectorConfig.SnapshotLockingMode;
import io.debezium.connector.ingres.util.TestHelper;
import io.debezium.embedded.async.AbstractAsyncEngineConnectorTest;

/**
 * Data-correctness tests for {@code snapshot.locking.mode} x {@code snapshot.isolation.mode} combinations
 */
public class SnapshotLockingModeIT extends AbstractAsyncEngineConnectorTest {

    private static final String TABLE_A = "lockmode_a";
    private static final String TABLE_B = "lockmode_b";

    private IngresConnection connection;

    @BeforeEach
    public void before() throws SQLException {
        connection = TestHelper.testConnection();
        TestHelper.dropTables(connection, TABLE_A, TABLE_B);
        connection.execute(
                "create table " + TABLE_A + "(id int not null, aa varchar(50), primary key(id))",
                "create table " + TABLE_B + "(id int not null, aa varchar(50), primary key(id))",
                "insert into " + TABLE_A + " values(1, 'a1')",
                "insert into " + TABLE_A + " values(2, 'a2')",
                "insert into " + TABLE_B + " values(1, 'b1')",
                "insert into " + TABLE_B + " values(2, 'b2')");
        initializeConnectorTestFramework();
        Files.delete(TestHelper.SCHEMA_HISTORY_PATH);
    }

    @AfterEach
    public void after() throws SQLException {
        /*
         * Since all DDL operations are forbidden during Ingres CDC,
         * we have to ensure the connector is properly shut down before dropping tables.
         */
        stopConnector();
        waitForConnectorShutdown(TestHelper.TEST_CONNECTOR, TestHelper.TEST_DATABASE);
        assertConnectorNotRunning();
        if (connection != null) {
            connection.rollback();
            TestHelper.dropTables(connection, TABLE_A, TABLE_B);
            connection.close();
        }
    }

    @Test
    public void sharedLockingWithRepeatableReadIsolationSnapshotsBothTables() throws Exception {
        assertBothTablesSnapshotCorrectly(
                TestHelper.defaultConfig()
                        .with(IngresConnectorConfig.SNAPSHOT_LOCKING_MODE, SnapshotLockingMode.SHARED)
                        .with(IngresConnectorConfig.SNAPSHOT_ISOLATION_MODE, SnapshotIsolationMode.REPEATABLE_READ)
                        .with(IngresConnectorConfig.TABLE_INCLUDE_LIST,
                                TestHelper.includePrefix(TABLE_A) + "," + TestHelper.includePrefix(TABLE_B))
                        .build());
    }

    @Test
    public void sharedLockingWithReadCommittedIsolationSnapshotsBothTables() throws Exception {
        assertBothTablesSnapshotCorrectly(
                TestHelper.defaultConfig()
                        .with(IngresConnectorConfig.SNAPSHOT_LOCKING_MODE, SnapshotLockingMode.SHARED)
                        .with(IngresConnectorConfig.SNAPSHOT_ISOLATION_MODE, SnapshotIsolationMode.READ_COMMITTED)
                        .with(IngresConnectorConfig.TABLE_INCLUDE_LIST,
                                TestHelper.includePrefix(TABLE_A) + "," + TestHelper.includePrefix(TABLE_B))
                        .build());
    }

    @Test
    public void sharedLockingWithReadUncommittedIsolationSnapshotsBothTables() throws Exception {
        assertBothTablesSnapshotCorrectly(
                TestHelper.defaultConfig()
                        .with(IngresConnectorConfig.SNAPSHOT_LOCKING_MODE, SnapshotLockingMode.SHARED)
                        .with(IngresConnectorConfig.SNAPSHOT_ISOLATION_MODE, SnapshotIsolationMode.READ_UNCOMMITTED)
                        .with(IngresConnectorConfig.TABLE_INCLUDE_LIST,
                                TestHelper.includePrefix(TABLE_A) + "," + TestHelper.includePrefix(TABLE_B))
                        .build());
    }

    @Test
    public void noneLockingWithRepeatableReadIsolationSnapshotsBothTables() throws Exception {
        assertBothTablesSnapshotCorrectly(
                TestHelper.defaultConfig()
                        .with(IngresConnectorConfig.SNAPSHOT_LOCKING_MODE, SnapshotLockingMode.NONE)
                        .with(IngresConnectorConfig.SNAPSHOT_ISOLATION_MODE, SnapshotIsolationMode.REPEATABLE_READ)
                        .with(IngresConnectorConfig.TABLE_INCLUDE_LIST,
                                TestHelper.includePrefix(TABLE_A) + "," + TestHelper.includePrefix(TABLE_B))
                        .build());
    }

    @Test
    public void noneLockingWithReadCommittedIsolationSnapshotsBothTables() throws Exception {
        assertBothTablesSnapshotCorrectly(
                TestHelper.defaultConfig()
                        .with(IngresConnectorConfig.SNAPSHOT_LOCKING_MODE, SnapshotLockingMode.NONE)
                        .with(IngresConnectorConfig.SNAPSHOT_ISOLATION_MODE, SnapshotIsolationMode.READ_COMMITTED)
                        .with(IngresConnectorConfig.TABLE_INCLUDE_LIST,
                                TestHelper.includePrefix(TABLE_A) + "," + TestHelper.includePrefix(TABLE_B))
                        .build());
    }

    @Test
    public void noneLockingWithReadUncommittedIsolationSnapshotsBothTables() throws Exception {
        assertBothTablesSnapshotCorrectly(
                TestHelper.defaultConfig()
                        .with(IngresConnectorConfig.SNAPSHOT_LOCKING_MODE, SnapshotLockingMode.NONE)
                        .with(IngresConnectorConfig.SNAPSHOT_ISOLATION_MODE, SnapshotIsolationMode.READ_UNCOMMITTED)
                        .with(IngresConnectorConfig.TABLE_INCLUDE_LIST,
                                TestHelper.includePrefix(TABLE_A) + "," + TestHelper.includePrefix(TABLE_B))
                        .build());
    }

    @Test
    public void defaultConfigurationSnapshotsBothTables() throws Exception {
        assertBothTablesSnapshotCorrectly(
                TestHelper.defaultConfig()
                        .with(IngresConnectorConfig.TABLE_INCLUDE_LIST,
                                TestHelper.includePrefix(TABLE_A) + "," + TestHelper.includePrefix(TABLE_B))
                        .build());
    }

    @Test
    public void exclusiveLockingIsRejectedByConfigValidation() {
        assertRejected(IngresConnectorConfig.SNAPSHOT_LOCKING_MODE, "exclusive");
    }

    @Test
    public void exclusiveIsolationIsRejectedByConfigValidation() {
        assertRejected(IngresConnectorConfig.SNAPSHOT_ISOLATION_MODE, "exclusive");
    }

    private void assertRejected(Field field, String value) {
        Configuration config = TestHelper.defaultConfig()
                .with(field.name(), value)
                .build();

        List<String> errors = new IngresConnector().validate(config.asMap()).configValues().stream()
                .filter(configValue -> configValue.name().equals(field.name()))
                .flatMap(configValue -> configValue.errorMessages().stream())
                .toList();

        assertThat(errors).isNotEmpty();
    }

    private void assertBothTablesSnapshotCorrectly(Configuration config) throws Exception {
        start(IngresConnector.class, config);
        assertConnectorIsRunning();
        waitForSnapshotToBeCompleted(TestHelper.TEST_CONNECTOR, TestHelper.TEST_DATABASE);

        SourceRecords records = consumeRecordsByTopic(4);

        List<SourceRecord> tableARecords = records.recordsForTopic(TestHelper.topicName(TABLE_A));
        List<SourceRecord> tableBRecords = records.recordsForTopic(TestHelper.topicName(TABLE_B));
        assertThat(tableARecords).hasSize(2);
        assertThat(tableBRecords).hasSize(2);

        assertRecordValue(tableARecords.get(0), 1, "a1");
        assertRecordValue(tableARecords.get(1), 2, "a2");
        assertRecordValue(tableBRecords.get(0), 1, "b1");
        assertRecordValue(tableBRecords.get(1), 2, "b2");
    }

    private void assertRecordValue(SourceRecord record, int expectedId, String expectedAa) {
        Struct after = ((Struct) record.value()).getStruct("after");
        assertThat(after.get("id")).isEqualTo(expectedId);
        assertThat(after.get("aa")).isEqualTo(expectedAa);
    }
}
