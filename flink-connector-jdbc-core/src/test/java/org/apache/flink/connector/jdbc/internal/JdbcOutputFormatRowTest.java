/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.connector.jdbc.internal;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcDataTestBase;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcStatementBuilder;
import org.apache.flink.connector.jdbc.datasource.connections.JdbcConnectionProvider;
import org.apache.flink.connector.jdbc.datasource.connections.SimpleJdbcConnectionProvider;
import org.apache.flink.connector.jdbc.internal.executor.JdbcBatchStatementExecutor;
import org.apache.flink.connector.jdbc.utils.JdbcUtils;
import org.apache.flink.types.Row;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Duration;

import static org.apache.flink.connector.jdbc.JdbcTestFixture.INSERT_TEMPLATE;
import static org.apache.flink.connector.jdbc.JdbcTestFixture.OUTPUT_TABLE;
import static org.apache.flink.connector.jdbc.JdbcTestFixture.TEST_DATA;
import static org.apache.flink.connector.jdbc.utils.JdbcUtils.setRecordToStatement;
import static org.apache.flink.core.testutils.CommonTestUtils.waitUtil;
import static org.apache.flink.util.ExceptionUtils.findThrowable;
import static org.apache.flink.util.ExceptionUtils.findThrowableWithMessage;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests {@link JdbcOutputFormat} writing {@link Row} records through {@link JdbcUtils}. */
class JdbcOutputFormatRowTest extends JdbcDataTestBase {

    @Test
    void testEnrichedClassCastException() throws Exception {
        String expectedMsg = "field index: 3, field value: 11.11.";
        JdbcOutputFormat<Row, Row, ?> jdbcOutputFormat =
                new JdbcOutputFormat<>(
                        new SimpleJdbcConnectionProvider(
                                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                                        .withUrl(getMetadata().getJdbcUrl())
                                        .withDriverName(getMetadata().getDriverClass())
                                        .build()),
                        JdbcExecutionOptions.defaults(),
                        () ->
                                createSimpleRowExecutor(
                                        String.format(INSERT_TEMPLATE, OUTPUT_TABLE),
                                        new int[] {
                                            Types.INTEGER,
                                            Types.VARCHAR,
                                            Types.VARCHAR,
                                            Types.DOUBLE,
                                            Types.INTEGER
                                        }));
        jdbcOutputFormat.open(
                JdbcOutputSerializer.of(getSerializer(TypeInformation.of(Row.class), true)));
        // "11.11" is a String where the statement expects a DOUBLE; flush() writes the buffered
        // batch
        jdbcOutputFormat.writeRecord(
                Row.of(1001, "Java public for dummies", "Tan Ah Teck", "11.11", 11));

        assertThatThrownBy(jdbcOutputFormat::flush)
                .satisfies(
                        e -> {
                            assertThat(findThrowable(e, ClassCastException.class)).isPresent();
                            assertThat(findThrowableWithMessage(e, expectedMsg)).isPresent();
                        });
        jdbcOutputFormat.close();
    }

    @Test
    void testFlushRetriesARefusedReconnect() throws Exception {
        RefusingConnectionProvider connectionProvider = new RefusingConnectionProvider();
        JdbcOutputFormat<Row, Row, ?> jdbcOutputFormat =
                openOutputFormat(connectionProvider, batchOf(0, 3));
        jdbcOutputFormat.writeRecord(toRow(TEST_DATA[0]));

        jdbcOutputFormat.getConnection().close();
        connectionProvider.refuseNextReconnects(2);
        jdbcOutputFormat.flush();
        jdbcOutputFormat.close();

        assertThat(connectionProvider.reconnectAttempts).isEqualTo(3);
        assertThat(countOutputRows()).isEqualTo(1);
    }

    @Test
    void testCloseAfterRefusedReconnectsDoesNotThrow() throws Exception {
        RefusingConnectionProvider connectionProvider = new RefusingConnectionProvider();
        JdbcOutputFormat<Row, Row, ?> jdbcOutputFormat =
                openOutputFormat(connectionProvider, batchOf(0, 1));
        jdbcOutputFormat.writeRecord(toRow(TEST_DATA[0]));

        jdbcOutputFormat.getConnection().close();
        connectionProvider.refuseNextReconnects(Integer.MAX_VALUE);

        assertThatThrownBy(jdbcOutputFormat::flush)
                .isInstanceOf(IOException.class)
                .hasRootCauseMessage(RefusingConnectionProvider.REFUSED);
        assertThatCode(jdbcOutputFormat::close).doesNotThrowAnyException();
        assertThat(countOutputRows()).isZero();
    }

    @Test
    void testCloseAfterFailedBackgroundFlushDoesNotThrow() throws Exception {
        JdbcOutputFormat<Row, Row, ?> jdbcOutputFormat =
                openOutputFormat(new RefusingConnectionProvider(), batchOf(10, 0));
        Row row = toRow(TEST_DATA[0]);
        jdbcOutputFormat.writeRecord(row);
        jdbcOutputFormat.writeRecord(row);

        waitForBackgroundFlushToFail(jdbcOutputFormat);

        assertThatCode(jdbcOutputFormat::close).doesNotThrowAnyException();
    }

    @Test
    void testCloseDoesNotThrowWhenClosingTheConnectionThrows() throws Exception {
        JdbcOutputFormat<Row, Row, ?> jdbcOutputFormat =
                openOutputFormat(
                        new SimpleJdbcConnectionProvider(
                                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                                        .withUrl(getMetadata().getJdbcUrl())
                                        .withDriverName(getMetadata().getDriverClass())
                                        .build()) {
                            @Override
                            public void closeConnection() {
                                super.closeConnection();
                                throw new IllegalStateException("connection already closed");
                            }
                        },
                        batchOf(0, 0));

        assertThatCode(jdbcOutputFormat::close).doesNotThrowAnyException();
    }

    @Test
    void testCloseDoesNotWaitForTheBackgroundFlushBackoff() throws Exception {
        RefusingConnectionProvider connectionProvider = new RefusingConnectionProvider();
        JdbcOutputFormat<Row, Row, ?> jdbcOutputFormat =
                openOutputFormat(connectionProvider, batchOf(10, 8));
        jdbcOutputFormat.getConnection().close();
        connectionProvider.refuseNextReconnects(Integer.MAX_VALUE);
        jdbcOutputFormat.writeRecord(toRow(TEST_DATA[0]));

        // after the second refused reconnect the background flush backs off for two seconds
        waitUtil(
                () -> connectionProvider.reconnectAttempts >= 2,
                Duration.ofSeconds(30),
                "the background flush did not retry the reconnect");

        int reconnectAttemptsBeforeClose = connectionProvider.reconnectAttempts;
        long closeStartNanos = System.nanoTime();
        jdbcOutputFormat.close();
        assertThat(Duration.ofNanos(System.nanoTime() - closeStartNanos))
                .isLessThan(Duration.ofSeconds(1));

        waitForBackgroundFlushToFail(jdbcOutputFormat);
        assertThat(connectionProvider.reconnectAttempts).isEqualTo(reconnectAttemptsBeforeClose);
    }

    private static void waitForBackgroundFlushToFail(JdbcOutputFormat<?, ?, ?> jdbcOutputFormat)
            throws Exception {
        waitUtil(
                () -> backgroundFlushFailed(jdbcOutputFormat),
                Duration.ofSeconds(30),
                "the background flush did not fail");
    }

    private static boolean backgroundFlushFailed(JdbcOutputFormat<?, ?, ?> jdbcOutputFormat) {
        try {
            jdbcOutputFormat.checkFlushException();
            return false;
        } catch (RuntimeException e) {
            return true;
        }
    }

    private static JdbcOutputFormat<Row, Row, ?> openOutputFormat(
            JdbcConnectionProvider connectionProvider, JdbcExecutionOptions executionOptions)
            throws IOException {
        int[] fieldTypes =
                new int[] {
                    Types.INTEGER, Types.VARCHAR, Types.VARCHAR, Types.DOUBLE, Types.INTEGER
                };
        JdbcOutputFormat<Row, Row, ?> jdbcOutputFormat =
                new JdbcOutputFormat<>(
                        connectionProvider,
                        executionOptions,
                        () ->
                                createSimpleRowExecutor(
                                        String.format(INSERT_TEMPLATE, OUTPUT_TABLE), fieldTypes));
        jdbcOutputFormat.open(
                JdbcOutputSerializer.of(getSerializer(TypeInformation.of(Row.class), true)));
        return jdbcOutputFormat;
    }

    private static JdbcExecutionOptions batchOf(long batchIntervalMs, int maxRetries) {
        return JdbcExecutionOptions.builder()
                .withBatchSize(100)
                .withBatchIntervalMs(batchIntervalMs)
                .withMaxRetries(maxRetries)
                .build();
    }

    private int countOutputRows() throws SQLException {
        try (Connection connection = getMetadata().getConnection();
                Statement statement = connection.createStatement();
                ResultSet resultSet =
                        statement.executeQuery("SELECT COUNT(*) FROM " + OUTPUT_TABLE)) {
            resultSet.next();
            return resultSet.getInt(1);
        }
    }

    @AfterEach
    void clearOutputTable() throws SQLException {
        try (Connection connection = getMetadata().getConnection();
                Statement statement = connection.createStatement()) {
            statement.executeUpdate("DELETE FROM " + OUTPUT_TABLE);
        }
    }

    /** Refuses a given number of reconnects, as a database that is restarting does. */
    private class RefusingConnectionProvider implements JdbcConnectionProvider {

        private static final String REFUSED = "Connection refused";

        private final SimpleJdbcConnectionProvider delegate =
                new SimpleJdbcConnectionProvider(
                        new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                                .withUrl(getMetadata().getJdbcUrl())
                                .withDriverName(getMetadata().getDriverClass())
                                .build());
        private volatile int remainingRefusals;
        private volatile int reconnectAttempts;

        void refuseNextReconnects(int count) {
            remainingRefusals = count;
        }

        @Override
        public Connection getConnection() {
            return delegate.getConnection();
        }

        @Override
        public boolean isConnectionValid() throws SQLException {
            return delegate.isConnectionValid();
        }

        @Override
        public Connection getOrEstablishConnection() throws SQLException, ClassNotFoundException {
            return delegate.getOrEstablishConnection();
        }

        @Override
        public void closeConnection() {
            delegate.closeConnection();
        }

        @Override
        public Connection reestablishConnection() throws SQLException, ClassNotFoundException {
            reconnectAttempts++;
            if (remainingRefusals > 0) {
                remainingRefusals--;
                delegate.closeConnection();
                throw new SQLException(REFUSED, "08001");
            }
            return delegate.reestablishConnection();
        }
    }

    private static JdbcBatchStatementExecutor<Row> createSimpleRowExecutor(
            String sql, int[] fieldTypes) {
        JdbcStatementBuilder<Row> builder =
                (st, record) -> setRecordToStatement(st, fieldTypes, record);
        return JdbcBatchStatementExecutor.simple(sql, builder);
    }
}
