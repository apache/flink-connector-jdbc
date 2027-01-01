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

package org.apache.flink.connector.jdbc.core.datastream.source;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.lib.NumberSequenceSource;
import org.apache.flink.api.connector.source.lib.util.IteratorSourceEnumerator;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.jdbc.JdbcDataTestBase;
import org.apache.flink.connector.jdbc.core.datastream.source.enumerator.splitter.PreparedSplitterEnumerator;
import org.apache.flink.connector.jdbc.core.datastream.source.reader.extractor.ResultExtractor;
import org.apache.flink.connector.jdbc.split.JdbcGenericParameterValuesProvider;
import org.apache.flink.connector.jdbc.testutils.JdbcITCaseBase;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.streaming.util.RestartStrategyUtils;
import org.apache.flink.util.FlinkRuntimeException;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.Serializable;
import java.nio.file.Path;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.stream.Collectors;

import static org.apache.flink.connector.jdbc.JdbcTestFixture.INPUT_TABLE;
import static org.apache.flink.connector.jdbc.JdbcTestFixture.TEST_DATA;
import static org.assertj.core.api.Assertions.assertThat;

/** Reads a {@link JdbcSource} across the failovers that create a new enumerator. */
class JdbcSourceFailoverITCase extends JdbcDataTestBase implements JdbcITCaseBase {

    private static final String SQL =
            "select id from " + INPUT_TABLE + " where id between ? and ? order by id";
    private static final Serializable[][] SPLITS = {{1001, 1005}, {1006, 1010}};
    private static final int BLOCKED_ID = 1003;

    /** The ids that each attempt of each job has read. */
    private static final Map<String, List<Integer>> READ = new ConcurrentHashMap<>();

    private static CountDownLatch blockedIdReached;
    private static CountDownLatch blockedIdReleased;

    @BeforeEach
    void init() {
        READ.clear();
        blockedIdReached = new CountDownLatch(1);
        blockedIdReleased = new CountDownLatch(1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testGlobalFailoverWithoutCheckpoint(boolean withSplitter) throws Exception {
        final StreamExecutionEnvironment env = getEnv(new Configuration());
        RestartStrategyUtils.configureFixedDelayRestartStrategy(env, 1, 0L);

        read(env, withSplitter, "job");
        env.fromSource(
                        new GlobalFailoverSource(),
                        WatermarkStrategy.noWatermarks(),
                        "global failover")
                .sinkTo(new DiscardingSink<>());
        env.execute();

        assertThat(READ.get("job, attempt 1")).containsExactlyInAnyOrderElementsOf(expectedIds());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testRestoreFromSavepoint(boolean withSplitter, @TempDir Path savepoints) throws Exception {
        final StreamExecutionEnvironment env = getEnv(new Configuration());
        read(env, withSplitter, "job");
        final JobClient client = env.executeAsync();
        // Only the fetcher thread is blocked, so the savepoint is taken in the middle of a split.
        blockedIdReached.await();
        final String savepoint =
                client.triggerSavepoint(
                                savepoints.toUri().toString(), SavepointFormatType.CANONICAL)
                        .get();
        final List<Integer> ids = new ArrayList<>(READ.get("job, attempt 0"));
        client.cancel().get();
        blockedIdReleased.countDown();
        assertThat(ids).isNotEmpty().doesNotContain(BLOCKED_ID);

        final Configuration restore = new Configuration();
        restore.set(StateRecoveryOptions.SAVEPOINT_PATH, savepoint);
        final StreamExecutionEnvironment restoredEnv = getEnv(restore);
        read(restoredEnv, withSplitter, "restored job");
        restoredEnv.execute();

        ids.addAll(READ.get("restored job, attempt 0"));
        assertThat(ids).containsExactlyInAnyOrderElementsOf(expectedIds());
    }

    private static StreamExecutionEnvironment getEnv(Configuration configuration) {
        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(configuration);
        env.setParallelism(1);
        RestartStrategyUtils.configureNoRestartStrategy(env);
        return env;
    }

    private void read(StreamExecutionEnvironment env, boolean withSplitter, String job) {
        final JdbcSourceBuilder<Integer> builder =
                JdbcSource.<Integer>builder()
                        .setTypeInformation(TypeInformation.of(Integer.class))
                        .setDBUrl(getMetadata().getJdbcUrl())
                        .setDriverName(getMetadata().getDriverClass())
                        .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                        .setResultSetType(ResultSet.TYPE_SCROLL_INSENSITIVE)
                        .setSplitReaderFetchBatchSize(1)
                        .setResultExtractor(new BlockingExtractor());
        if (withSplitter) {
            builder.setSplitter(PreparedSplitterEnumerator.of(SQL, SPLITS));
        } else {
            builder.setSql(SQL)
                    .setJdbcParameterValuesProvider(new JdbcGenericParameterValuesProvider(SPLITS));
        }
        final DataStream<Integer> ids =
                env.fromSource(builder.build(), WatermarkStrategy.noWatermarks(), "jdbc")
                        .uid("jdbc")
                        .map(new RecordIds(job))
                        .returns(Types.INT)
                        .uid("record");
        ids.sinkTo(new DiscardingSink<>()).uid("sink");
    }

    private static List<Integer> expectedIds() {
        return Arrays.stream(TEST_DATA).map(entry -> entry.id).collect(Collectors.toList());
    }

    /** Holds the split reader back at one row until the test has seen the rows before it. */
    private static class BlockingExtractor implements ResultExtractor<Integer> {
        @Override
        public Integer extract(ResultSet resultSet) throws SQLException {
            final int id = resultSet.getInt(1);
            if (id == BLOCKED_ID) {
                try {
                    blockedIdReleased.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return id;
        }
    }

    private static class RecordIds extends RichMapFunction<Integer, Integer> {

        private final String job;

        private RecordIds(String job) {
            this.job = job;
        }

        @Override
        public Integer map(Integer id) {
            final int attempt = getRuntimeContext().getTaskInfo().getAttemptNumber();
            READ.computeIfAbsent(
                            job + ", attempt " + attempt, ignored -> new CopyOnWriteArrayList<>())
                    .add(id);
            if (id == BLOCKED_ID - 1) {
                blockedIdReached.countDown();
            }
            return id;
        }
    }

    /**
     * Its enumerator fails once, after the JDBC source has read rows. A failure in a coordinator
     * restarts the whole job, while one in a task leaves the coordinators as they are.
     */
    private static class GlobalFailoverSource extends NumberSequenceSource {

        private GlobalFailoverSource() {
            super(1, 1);
        }

        @Override
        public SplitEnumerator<NumberSequenceSplit, Collection<NumberSequenceSplit>>
                createEnumerator(SplitEnumeratorContext<NumberSequenceSplit> context) {
            return new IteratorSourceEnumerator<>(context, splitNumberRange(1, 1, 1)) {
                @Override
                public void start() {
                    if (blockedIdReleased.getCount() > 0) {
                        context.callAsync(
                                () -> {
                                    blockedIdReached.await();
                                    return null;
                                },
                                (ignored, error) -> {
                                    blockedIdReleased.countDown();
                                    throw new FlinkRuntimeException("global failover");
                                });
                    }
                }
            };
        }
    }
}
