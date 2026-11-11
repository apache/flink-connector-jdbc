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

package org.apache.flink.connector.jdbc.core.table.sink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.time.Deadline;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.jdbc.core.table.sink.Jdbc4xTableSinkFactory.Jdbc4xSinkFunction;
import org.apache.flink.connector.jdbc.derby.DerbyTestBase;
import org.apache.flink.connector.jdbc.testutils.JdbcITCaseBase;
import org.apache.flink.connector.jdbc.testutils.TableManaged;
import org.apache.flink.connector.jdbc.testutils.tables.TableField;
import org.apache.flink.connector.jdbc.testutils.tables.TableRow;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.PlanReference;
import org.apache.flink.table.api.StatementSet;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.api.config.ExecutionConfigOptions.RowtimeInserter;
import org.apache.flink.table.connector.sink.SinkV2Provider;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.connector.sink.SinkRuntimeProviderContext;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.Row;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import javax.annotation.Nullable;

import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static org.apache.flink.connector.jdbc.testutils.tables.TableBuilder.field;
import static org.apache.flink.connector.jdbc.testutils.tables.TableBuilder.pkField;
import static org.apache.flink.connector.jdbc.testutils.tables.TableBuilder.tableRow;
import static org.apache.flink.table.factories.utils.FactoryMocks.createTableSink;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Moves a savepoint between the 4.x Table sink, a {@code SinkFunction}, and the Sink V2 one, in
 * both directions. That works when the operators keep their ids: with uids or with a compiled plan.
 *
 * <p>Without either, the timestamp inserter that the planner puts in front of a Sink V2 sink with a
 * rowtime column shifts the generated ids of the operators hashed after it. Disabling {@code
 * table.exec.sink.rowtime-inserter} avoids that, unless another Sink V2 sink in the job receives a
 * rowtime column. {@link Jdbc4xTableSinkFactory} stands in for the 4.x jar.
 */
class JdbcTableSinkMigrationITCase implements DerbyTestBase, JdbcITCaseBase {

    private static final String SOURCE_UID = "source";
    private static final String SINK_UID = "sink";

    /**
     * Branch b aggregates twice, so its second aggregation is hashed after the timestamp inserter
     * of branch a: without uids and with the inserter, neither direction restores.
     */
    private static final String[] STATEMENT_SET = {
        "INSERT INTO a SELECT id, ts FROM src",
        "INSERT INTO b SELECT cnt, COUNT(*) FROM"
                + " (SELECT k, COUNT(*) AS cnt FROM (SELECT id % 7 AS k FROM src) GROUP BY k)"
                + " GROUP BY cnt"
    };

    private final TableRow outputTable =
            tableRow("migrationTable", field("id", DataTypes.BIGINT().notNull()));

    private final TableRow rowtimeTable =
            tableRow(
                    "migrationRowtime",
                    field("id", DataTypes.BIGINT().notNull()),
                    field("ts", new TableField.DbType("TIMESTAMP"), DataTypes.TIMESTAMP(3)));

    private final TableRow countTable =
            tableRow(
                    "migrationCount",
                    pkField("cnt", DataTypes.BIGINT().notNull()),
                    field("n", DataTypes.BIGINT().notNull()));

    @Override
    public List<TableManaged> getManagedTables() {
        return Arrays.asList(outputTable, rowtimeTable, countTable);
    }

    @Test
    void testRestoreFromTheSinkFunctionSavepoint(@TempDir Path savepointDir) throws Exception {
        JdbcDynamicTableSink tableSink = tableSink();

        StreamExecutionEnvironment legacy = environment(null);
        ids(legacy)
                .addSink(new Jdbc4xSinkFunction(tableSink.outputFormatBuilder().build()))
                .uid(SINK_UID);
        JobClient legacyJob = legacy.executeAsync("legacy sink");
        waitForRows(legacyJob, outputTable, 1);
        String savepoint = stopWithSavepoint(legacyJob, savepointDir);
        int rowsAtSavepoint = countRows(outputTable);

        StreamExecutionEnvironment restored = environment(savepoint);
        ids(restored).sinkTo(sinkV2(tableSink)).uid(SINK_UID);
        JobClient restoredJob = restored.executeAsync("sink v2");
        waitForRows(restoredJob, outputTable, rowsAtSavepoint + 1);
        restoredJob.cancel().get();

        assertContiguousIds(rowsAtSavepoint);
    }

    @Test
    void testRestoreTheSinkV2SavepointOnTheSinkFunction(@TempDir Path savepointDir)
            throws Exception {
        JdbcDynamicTableSink tableSink = tableSink();

        StreamExecutionEnvironment sinkV2 = environment(null);
        ids(sinkV2).sinkTo(sinkV2(tableSink)).uid(SINK_UID);
        JobClient sinkV2Job = sinkV2.executeAsync("sink v2");
        waitForRows(sinkV2Job, outputTable, 1);
        String savepoint = stopWithSavepoint(sinkV2Job, savepointDir);
        int rowsAtSavepoint = countRows(outputTable);

        StreamExecutionEnvironment restored = environment(savepoint);
        ids(restored)
                .addSink(new Jdbc4xSinkFunction(tableSink.outputFormatBuilder().build()))
                .uid(SINK_UID);
        JobClient restoredJob = restored.executeAsync("legacy sink");
        waitForRows(restoredJob, outputTable, rowsAtSavepoint + 1);
        restoredJob.cancel().get();

        assertContiguousIds(rowsAtSavepoint);
    }

    /** Which jar takes the savepoint and which one restores it. */
    enum Direction {
        UPGRADE(Jdbc4xTableSinkFactory.IDENTIFIER, "jdbc"),
        ROLLBACK("jdbc", Jdbc4xTableSinkFactory.IDENTIFIER);

        private final String from;
        private final String to;

        Direction(String from, String to) {
            this.from = from;
            this.to = to;
        }
    }

    @ParameterizedTest
    @EnumSource(Direction.class)
    void testRestoreStatementSetWithCompiledPlan(Direction direction, @TempDir Path savepointDir)
            throws Exception {
        // the plan file of the jar that takes the savepoint, for both sinks
        String plan =
                statementSet(tableEnvironment(null, direction.from, false))
                        .compilePlan()
                        .asJsonString();
        assertThat(plan.split(connectorOption(direction.from), -1)).hasSize(3);

        assertStatementSetRestores(direction, savepointDir, plan, false);
    }

    @ParameterizedTest
    @EnumSource(Direction.class)
    void testRestoreStatementSetWithoutRowtimeInserter(
            Direction direction, @TempDir Path savepointDir) throws Exception {
        assertStatementSetRestores(direction, savepointDir, null, true);
    }

    /**
     * Runs {@link #STATEMENT_SET} on {@code direction.from} until it stops with a savepoint, then
     * restores it on {@code direction.to} without allowing non-restored state and checks that both
     * aggregations kept their state.
     */
    private void assertStatementSetRestores(
            Direction direction,
            Path savepointDir,
            @Nullable String plan,
            boolean disableRowtimeInserterOnSinkV2)
            throws Exception {
        JobClient first =
                executeStatementSet(direction.from, null, plan, disableRowtimeInserterOnSinkV2);
        waitForRows(first, rowtimeTable, 1);
        String savepoint = stopWithSavepoint(first, savepointDir);
        int rowsAtSavepoint = countRows(rowtimeTable);

        String restorePlan =
                plan == null
                        ? null
                        : plan.replace(
                                connectorOption(direction.from), connectorOption(direction.to));
        JobClient restored =
                executeStatementSet(
                        direction.to, savepoint, restorePlan, disableRowtimeInserterOnSinkV2);
        waitForRows(restored, rowtimeTable, rowsAtSavepoint + 1);
        stopWithSavepoint(restored, savepointDir);

        Map<Long, Long> countPerKey = new HashMap<>();
        for (Row row : rowtimeTable.selectAllTable(getMetadata())) {
            countPerKey.merge((Long) row.getField(0) % 7, 1L, Long::sum);
        }
        Map<Long, Long> expected =
                countPerKey.values().stream()
                        .collect(Collectors.groupingBy(cnt -> cnt, Collectors.counting()));
        Map<Long, Long> actual =
                countTable.selectAllTable(getMetadata()).stream()
                        .collect(
                                Collectors.toMap(
                                        row -> (Long) row.getField(0),
                                        row -> (Long) row.getField(1)));
        assertThat(actual).isEqualTo(expected);
    }

    private JobClient executeStatementSet(
            String connector,
            @Nullable String savepoint,
            @Nullable String plan,
            boolean disableRowtimeInserterOnSinkV2)
            throws Exception {
        StreamTableEnvironment tEnv =
                tableEnvironment(
                        savepoint,
                        connector,
                        disableRowtimeInserterOnSinkV2 && "jdbc".equals(connector));
        TableResult result;
        if (plan == null) {
            result = statementSet(tEnv).execute();
        } else {
            result = tEnv.loadPlan(PlanReference.fromJsonString(plan)).execute();
        }
        return result.getJobClient().get();
    }

    private static String connectorOption(String connector) {
        return "\"connector\" : \"" + connector + "\"";
    }

    private StatementSet statementSet(StreamTableEnvironment tEnv) {
        StatementSet statementSet = tEnv.createStatementSet();
        Arrays.stream(STATEMENT_SET).forEach(statementSet::addInsertSql);
        return statementSet;
    }

    private StreamTableEnvironment tableEnvironment(
            @Nullable String savepoint, String connector, boolean disableRowtimeInserter) {
        StreamTableEnvironment tEnv =
                StreamTableEnvironment.create(
                        environment(savepoint), EnvironmentSettings.inStreamingMode());
        if (disableRowtimeInserter) {
            tEnv.getConfig()
                    .set(
                            ExecutionConfigOptions.TABLE_EXEC_SINK_ROWTIME_INSERTER,
                            RowtimeInserter.DISABLED);
        }
        tEnv.executeSql(
                "CREATE TABLE src (id BIGINT,"
                        + " ts AS CAST(TO_TIMESTAMP_LTZ(id * 1000, 3) AS TIMESTAMP(3)),"
                        + " WATERMARK FOR ts AS ts) WITH ('connector' = 'datagen',"
                        + " 'fields.id.kind' = 'sequence', 'fields.id.start' = '0',"
                        + " 'fields.id.end' = '100000', 'rows-per-second' = '100')");
        tEnv.executeSql(
                String.format(
                        "CREATE TABLE a (id BIGINT NOT NULL, ts TIMESTAMP(3)) WITH (%s)",
                        sqlOptions(connector, rowtimeTable)));
        tEnv.executeSql(
                String.format(
                        "CREATE TABLE b (cnt BIGINT NOT NULL, n BIGINT NOT NULL,"
                                + " PRIMARY KEY (cnt) NOT ENFORCED) WITH (%s)",
                        sqlOptions(connector, countTable)));
        return tEnv;
    }

    private String sqlOptions(String connector, TableRow table) {
        return String.format(
                "'connector' = '%s', 'url' = '%s', 'table-name' = '%s',"
                        + " 'sink.buffer-flush.max-rows' = '1', 'sink.buffer-flush.interval' = '0'",
                connector, getMetadata().getJdbcUrl(), table.getTableName());
    }

    private JdbcDynamicTableSink tableSink() {
        Map<String, String> options = new HashMap<>();
        options.put("connector", "jdbc");
        options.put("url", getMetadata().getJdbcUrl());
        options.put("username", getMetadata().getUsername());
        options.put("password", getMetadata().getPassword());
        options.put("table-name", outputTable.getTableName());
        options.put("sink.buffer-flush.interval", "0");
        return (JdbcDynamicTableSink)
                createTableSink(outputTable.getTableResolvedSchema(), options);
    }

    private static Sink<RowData> sinkV2(JdbcDynamicTableSink tableSink) {
        return ((SinkV2Provider)
                        tableSink.getSinkRuntimeProvider(new SinkRuntimeProviderContext(false)))
                .createSink();
    }

    private static StreamExecutionEnvironment environment(@Nullable String savepoint) {
        Configuration config = new Configuration();
        if (savepoint != null) {
            // no allowNonRestoredState: a state the new graph cannot place fails the restore
            config.set(StateRecoveryOptions.SAVEPOINT_PATH, savepoint);
        }
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(config);
        env.setParallelism(1);
        env.enableCheckpointing(200L);
        return env;
    }

    private DataStream<RowData> ids(StreamExecutionEnvironment env) {
        RowType rowType =
                (RowType)
                        outputTable
                                .getTableResolvedSchema()
                                .toPhysicalRowDataType()
                                .getLogicalType();
        DataGeneratorSource<RowData> source =
                new DataGeneratorSource<>(
                        id -> GenericRowData.of(id),
                        Long.MAX_VALUE,
                        RateLimiterStrategy.perCheckpoint(10),
                        InternalTypeInfo.of(rowType));
        return env.fromSource(source, WatermarkStrategy.noWatermarks(), "ids").uid(SOURCE_UID);
    }

    private void assertContiguousIds(int rowsAtSavepoint) throws SQLException {
        List<Long> ids =
                outputTable.selectAllTable(getMetadata()).stream()
                        .map(row -> (Long) row.getField(0))
                        .sorted()
                        .collect(Collectors.toList());
        assertThat(ids)
                .hasSizeGreaterThan(rowsAtSavepoint)
                .containsExactlyElementsOf(
                        LongStream.range(0, ids.size()).boxed().collect(Collectors.toList()));
    }

    private static String stopWithSavepoint(JobClient job, Path savepointDir) throws Exception {
        return job.stopWithSavepoint(false, savepointDir.toString(), SavepointFormatType.CANONICAL)
                .get();
    }

    private int countRows(TableRow table) throws SQLException {
        return table.selectAllTable(getMetadata()).size();
    }

    private void waitForRows(JobClient job, TableRow table, int atLeast) throws Exception {
        Deadline deadline = Deadline.fromNow(Duration.ofMinutes(1));
        while (countRows(table) < atLeast) {
            if (job.getJobStatus().get().isGloballyTerminalState()) {
                // rethrows the failure, a failed restore among them
                job.getJobExecutionResult().get();
            }
            assertThat(deadline.hasTimeLeft())
                    .as("%s rows in %s", atLeast, table.getTableName())
                    .isTrue();
            Thread.sleep(100);
        }
    }
}
