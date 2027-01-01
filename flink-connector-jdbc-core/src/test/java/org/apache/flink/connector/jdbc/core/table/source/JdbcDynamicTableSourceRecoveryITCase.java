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

package org.apache.flink.connector.jdbc.core.table.source;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.connector.jdbc.core.datastream.source.JdbcSourceOptions;
import org.apache.flink.connector.jdbc.derby.DerbyTestBase;
import org.apache.flink.connector.jdbc.testutils.JdbcITCaseBase;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.CollectionUtil;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;

/** ITCase for the recovery of a {@link JdbcDynamicTableSource} scan from a checkpoint. */
public class JdbcDynamicTableSourceRecoveryITCase implements DerbyTestBase, JdbcITCaseBase {

    /** The reader hands over the first half of a split before it reads the last row. */
    private static final int ROWS_PER_SPLIT =
            2 * JdbcSourceOptions.READER_FETCH_BATCH_SIZE.defaultValue();

    private static CountDownLatch partOfSplitCheckpointed;
    private static AtomicBoolean failed;

    @BeforeEach
    void createView() throws SQLException {
        partOfSplitCheckpointed = new CountDownLatch(1);
        failed = new AtomicBoolean();
        execute(
                "CREATE TABLE scanned (id BIGINT NOT NULL)",
                "CREATE FUNCTION hold_back(id BIGINT) RETURNS BIGINT PARAMETER STYLE JAVA NO SQL"
                        + " LANGUAGE JAVA EXTERNAL NAME '"
                        + JdbcDynamicTableSourceRecoveryITCase.class.getName()
                        + ".holdBack'",
                "CREATE VIEW scanned_view AS SELECT id FROM scanned WHERE hold_back(id) = id");
    }

    @AfterEach
    void dropView() throws SQLException {
        execute("DROP VIEW scanned_view", "DROP FUNCTION hold_back", "DROP TABLE scanned");
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 3})
    void testTaskFailureInPartlyReadSplit(int splits) throws Exception {
        List<Long> ids =
                LongStream.rangeClosed(1, (long) splits * ROWS_PER_SPLIT)
                        .boxed()
                        .collect(Collectors.toList());
        insert(ids);

        Configuration configuration = new Configuration();
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 1);
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ZERO);
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(configuration);
        env.setParallelism(1);
        env.enableCheckpointing(10);
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
        tEnv.executeSql(createTableStatement(splits));

        List<Long> scanned;
        try (CloseableIterator<Long> rows =
                tEnv.toDataStream(tEnv.sqlQuery("SELECT id FROM scan"))
                        .map(new FailAfterPartOfSplitCheckpointed())
                        .executeAndCollect()) {
            scanned = CollectionUtil.iteratorToList(rows);
        }

        assertThat(failed).as("The task failed after the checkpoint").isTrue();
        assertThat(scanned).containsAll(ids);
        assertThat(scanned)
                .as("The part that was already emitted is emitted again")
                .hasSizeGreaterThan(ids.size());
    }

    /** Holds back the last row of the first split. Derby calls this for every row of the view. */
    public static long holdBack(long id) throws InterruptedException {
        if (id == ROWS_PER_SPLIT) {
            partOfSplitCheckpointed.await();
        }
        return id;
    }

    private String createTableStatement(int splits) {
        String partitioning =
                splits == 1
                        ? ""
                        : ", 'scan.partition.column'='id'"
                                + String.format(", 'scan.partition.num'='%d'", splits)
                                + ", 'scan.partition.lower-bound'='1'"
                                + String.format(
                                        ", 'scan.partition.upper-bound'='%d'",
                                        splits * ROWS_PER_SPLIT);
        return String.format(
                "CREATE TABLE scan (id BIGINT NOT NULL) WITH ("
                        + "'connector'='jdbc', 'url'='%s', 'table-name'='scanned_view'%s)",
                getMetadata().getJdbcUrl(), partitioning);
    }

    private void insert(List<Long> ids) throws SQLException {
        try (Connection connection = getMetadata().getConnection();
                PreparedStatement statement =
                        connection.prepareStatement("INSERT INTO scanned VALUES (?)")) {
            for (Long id : ids) {
                statement.setLong(1, id);
                statement.addBatch();
            }
            statement.executeBatch();
        }
    }

    private void execute(String... statements) throws SQLException {
        try (Connection connection = getMetadata().getConnection();
                Statement statement = connection.createStatement()) {
            for (String sql : statements) {
                statement.execute(sql);
            }
        }
    }

    /** Fails once, after a completed checkpoint that contains part of the first split. */
    private static class FailAfterPartOfSplitCheckpointed
            implements MapFunction<Row, Long>, CheckpointedFunction, CheckpointListener {

        private static final long NO_CHECKPOINT = -1;

        private int rowsOfFirstSplit;
        private long checkpointWithPartOfSplit = NO_CHECKPOINT;

        @Override
        public Long map(Row row) {
            if (partOfSplitCheckpointed.getCount() == 0 && failed.compareAndSet(false, true)) {
                throw new RuntimeException("Expected failure");
            }
            Long id = row.getFieldAs(0);
            if (id <= ROWS_PER_SPLIT) {
                rowsOfFirstSplit++;
            }
            return id;
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) {
            if (checkpointWithPartOfSplit == NO_CHECKPOINT
                    && rowsOfFirstSplit > 0
                    && rowsOfFirstSplit < ROWS_PER_SPLIT) {
                checkpointWithPartOfSplit = context.getCheckpointId();
            }
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            if (checkpointWithPartOfSplit != NO_CHECKPOINT
                    && checkpointId >= checkpointWithPartOfSplit) {
                partOfSplitCheckpointed.countDown();
            }
        }

        @Override
        public void initializeState(FunctionInitializationContext context) {}
    }
}
