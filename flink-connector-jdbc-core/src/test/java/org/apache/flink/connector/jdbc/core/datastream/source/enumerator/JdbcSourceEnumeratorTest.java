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

package org.apache.flink.connector.jdbc.core.datastream.source.enumerator;

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.connector.jdbc.core.datastream.source.enumerator.splitter.AbstractDynamicSplitterEnumerator;
import org.apache.flink.connector.jdbc.core.datastream.source.enumerator.splitter.PreparedSplitterEnumerator;
import org.apache.flink.connector.jdbc.core.datastream.source.enumerator.splitter.SplitterEnumerator;
import org.apache.flink.connector.jdbc.core.datastream.source.split.CheckpointedOffset;
import org.apache.flink.connector.jdbc.core.datastream.source.split.JdbcSourceSplit;
import org.apache.flink.connector.jdbc.datasource.connections.JdbcConnectionProvider;
import org.apache.flink.connector.testutils.source.reader.TestingSplitEnumeratorContext;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Callable;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Test for {@link
 * org.apache.flink.connector.jdbc.core.datastream.source.enumerator.JdbcSourceEnumerator}.
 */
class JdbcSourceEnumeratorTest {

    private static long splitId = 1L;

    private TestingSplitEnumeratorContext<JdbcSourceSplit> context;
    private JdbcSourceSplit split;
    private JdbcSourceEnumerator enumerator;

    @BeforeEach
    void setup() {
        this.context = new TestingSplitEnumeratorContext<>(4);
        this.split = createRandomSplit();
        this.enumerator = createEnumerator(context, split);
    }

    @Test
    void testCheckpointNoSplitRequested() throws Exception {
        JdbcSourceEnumeratorState state = enumerator.snapshotState(1L);
        assertThat(state.getPendingSplits()).isEmpty();
        assertThat(state.getRemainingSplits()).contains(split);
    }

    @Test
    void testSplitRequestForRegisteredReader() throws Exception {
        context.registerReader(3, "somehost");
        enumerator.addReader(3);
        enumerator.handleSplitRequest(3, "somehost");
        assertThat(enumerator.snapshotState(1L).getRemainingSplits()).isEmpty();
        assertThat(context.getSplitAssignments().get(3).getAssignedSplits()).contains(split);
    }

    @Test
    void testSplitRequestForNonRegisteredReader() throws Exception {
        enumerator.handleSplitRequest(3, "somehost");
        assertThat(context.getSplitAssignments()).doesNotContainKey(3);
        assertThat(enumerator.snapshotState(1L).getRemainingSplits()).contains(split);
    }

    @Test
    void testNoMoreSplits() {
        // first split assignment
        context.registerReader(1, "somehost");
        enumerator.addReader(1);
        enumerator.handleSplitRequest(1, "somehost");

        // second request has no more split
        enumerator.handleSplitRequest(1, "somehost");

        assertThat(context.getSplitAssignments().get(1).getAssignedSplits()).contains(split);
        assertThat(context.getSplitAssignments().get(1).hasReceivedNoMoreSplitsSignal()).isTrue();
    }

    @Test
    void testCheckpointBetweenDiscoveryAndCallback() throws Exception {
        ControlledContext controlledContext = new ControlledContext(2);
        DynamicTestSplitter splitter = new DynamicTestSplitter(Collections.singletonList(split));
        JdbcSourceEnumerator source =
                dynamicSource(controlledContext, splitter, Collections.emptyList());
        source.start();
        assertThat(controlledContext.calls).hasSize(1);
        source.addSplitsBack(Collections.emptyList(), 99);
        assertThat(controlledContext.calls).hasSize(1);

        // The worker has finished discovery but the coordinator has not yet handled its result.
        controlledContext.runWorker(0);
        assertThat(splitter.isAllSplitsFinished()).isFalse();
        JdbcSourceEnumeratorState beforeIntegration = source.snapshotState(1L);
        assertThat(beforeIntegration.getOptionalUserDefinedSplitEnumeratorState())
                .isEqualTo(Boolean.FALSE);
        assertThat(beforeIntegration.getRemainingSplits()).isEmpty();

        // A checkpoint from this interval must rediscover the batch on recovery.
        ControlledContext retryContext = new ControlledContext(2);
        DynamicTestSplitter retrySplitter =
                new DynamicTestSplitter(Collections.singletonList(split));
        retrySplitter.restoreState(beforeIntegration.getOptionalUserDefinedSplitEnumeratorState());
        JdbcSourceEnumerator recoveredBeforeIntegration =
                dynamicSource(retryContext, retrySplitter, beforeIntegration.getRemainingSplits());
        recoveredBeforeIntegration.start();
        retryContext.runWorker(0);
        retryContext.runCallback(0);
        JdbcSourceEnumeratorState recoveredState = recoveredBeforeIntegration.snapshotState(3L);
        assertThat(recoveredState.getRemainingSplits()).containsExactly(split);
        assertThat(recoveredState.getOptionalUserDefinedSplitEnumeratorState())
                .isEqualTo(Boolean.TRUE);
        assertThat(retrySplitter.discoveryCount).isEqualTo(1);

        controlledContext.runCallback(0);
        assertThat(splitter.isAllSplitsFinished()).isTrue();
        JdbcSourceEnumeratorState afterIntegration = source.snapshotState(4L);
        assertThat(afterIntegration.getRemainingSplits()).containsExactly(split);
        assertThat(afterIntegration.getOptionalUserDefinedSplitEnumeratorState())
                .isEqualTo(Boolean.TRUE);

        // Restoring a completed batch retains its buffered splits without running discovery again.
        ControlledContext completedContext = new ControlledContext(2);
        DynamicTestSplitter completedSplitter =
                new DynamicTestSplitter(Collections.singletonList(split));
        completedSplitter.restoreState(
                afterIntegration.getOptionalUserDefinedSplitEnumeratorState());
        JdbcSourceEnumerator recoveredAfterIntegration =
                dynamicSource(
                        completedContext, completedSplitter, afterIntegration.getRemainingSplits());
        recoveredAfterIntegration.start();
        assertThat(completedContext.calls).isEmpty();
        assertThat(completedSplitter.discoveryCount).isZero();
        completedContext.registerReader(0, "host");
        recoveredAfterIntegration.handleSplitRequest(0, "host");
        assertThat(completedContext.getSplitAssignments().get(0).getAssignedSplits())
                .containsExactly(split);
        assertThat(recoveredAfterIntegration.snapshotState(5L).getRemainingSplits()).isEmpty();
    }

    @Test
    void testEmptyDiscoveryCompletesAfterCallback() throws Exception {
        ControlledContext controlledContext = new ControlledContext(2);
        DynamicTestSplitter splitter = new DynamicTestSplitter(Collections.emptyList());
        JdbcSourceEnumerator source =
                dynamicSource(controlledContext, splitter, Collections.emptyList());
        controlledContext.registerReader(0, "host");
        source.start();
        source.handleSplitRequest(0, "host");

        controlledContext.runWorker(0);
        assertThat(splitter.isAllSplitsFinished()).isFalse();
        assertThat(source.snapshotState(1L).getOptionalUserDefinedSplitEnumeratorState())
                .isEqualTo(Boolean.FALSE);

        controlledContext.runCallback(0);
        assertThat(splitter.isAllSplitsFinished()).isTrue();
        assertThat(source.snapshotState(2L).getOptionalUserDefinedSplitEnumeratorState())
                .isEqualTo(Boolean.TRUE);
        assertThat(splitter.discoveryCount).isEqualTo(1);

        assertThat(controlledContext.getSplitAssignments().get(0).hasReceivedNoMoreSplitsSignal())
                .isTrue();
    }

    @Test
    void testWaitingReaderReceivesSplitBeforeDiscoveryIsCheckpointedAsFinished() throws Exception {
        ControlledContext controlledContext = new ControlledContext(2);
        DynamicTestSplitter splitter = new DynamicTestSplitter(Collections.singletonList(split));
        JdbcSourceEnumerator source =
                dynamicSource(controlledContext, splitter, Collections.emptyList());
        controlledContext.registerReader(0, "host");
        source.start();
        source.handleSplitRequest(0, "host");

        controlledContext.runWorker(0);
        assertThat(splitter.isAllSplitsFinished()).isFalse();
        assertThat(source.snapshotState(1L).getOptionalUserDefinedSplitEnumeratorState())
                .isEqualTo(Boolean.FALSE);

        controlledContext.runCallback(0);
        assertThat(controlledContext.getSplitAssignments().get(0).getAssignedSplits())
                .containsExactly(split);
        JdbcSourceEnumeratorState checkpoint = source.snapshotState(2L);
        assertThat(checkpoint.getRemainingSplits()).isEmpty();
        assertThat(checkpoint.getOptionalUserDefinedSplitEnumeratorState()).isEqualTo(Boolean.TRUE);
        assertThat(splitter.discoveryCount).isEqualTo(1);

        source.handleSplitRequest(0, "host");
        assertThat(controlledContext.getSplitAssignments().get(0).hasReceivedNoMoreSplitsSignal())
                .isTrue();
        assertThat(controlledContext.calls).hasSize(1);
    }

    @Test
    void testRecoveryReusesSplitterInstance() throws Exception {
        DynamicTestSplitter splitter = new DynamicTestSplitter(Collections.singletonList(split));
        ControlledContext firstContext = new ControlledContext(2);
        JdbcSourceEnumerator firstSource =
                dynamicSource(firstContext, splitter, Collections.emptyList());
        firstSource.start();
        firstContext.runWorker(0);
        JdbcSourceEnumeratorState unfinished = firstSource.snapshotState(1L);
        firstSource.close();

        splitter.restoreState(unfinished.getOptionalUserDefinedSplitEnumeratorState());
        ControlledContext retryContext = new ControlledContext(2);
        JdbcSourceEnumerator retrySource =
                dynamicSource(retryContext, splitter, unfinished.getRemainingSplits());
        retrySource.start();
        retryContext.runWorker(0);
        retryContext.runCallback(0);
        JdbcSourceEnumeratorState finished = retrySource.snapshotState(2L);
        assertThat(finished.getRemainingSplits()).containsExactly(split);
        assertThat(finished.getOptionalUserDefinedSplitEnumeratorState()).isEqualTo(Boolean.TRUE);
        assertThat(splitter.discoveryCount).isEqualTo(2);
        retrySource.close();

        splitter.restoreState(finished.getOptionalUserDefinedSplitEnumeratorState());
        ControlledContext completedContext = new ControlledContext(2);
        JdbcSourceEnumerator completedSource =
                dynamicSource(completedContext, splitter, finished.getRemainingSplits());
        completedSource.start();
        assertThat(completedContext.calls).isEmpty();
        assertThat(completedSource.snapshotState(3L).getRemainingSplits()).containsExactly(split);
        assertThat(splitter.discoveryCount).isEqualTo(2);
        completedSource.close();

        ControlledContext freshContext = new ControlledContext(2);
        JdbcSourceEnumerator freshSource =
                dynamicSource(freshContext, splitter, Collections.emptyList());
        freshSource.start();
        freshContext.runWorker(0);
        freshContext.runCallback(0);
        assertThat(freshSource.snapshotState(4L).getRemainingSplits()).containsExactly(split);
        assertThat(splitter.discoveryCount).isEqualTo(3);
    }

    @Test
    void testExistingSplitterCanIntegrateSplits() throws Exception {
        ControlledContext controlledContext = new ControlledContext(2);
        PreparedSplitterEnumerator splitter =
                PreparedSplitterEnumerator.of("SELECT ?", new Serializable[][] {{1}});
        JdbcSourceEnumerator source =
                new JdbcSourceEnumerator(controlledContext, splitter, null, new ArrayList<>());
        source.start();
        controlledContext.runWorker(0);
        controlledContext.runCallback(0);

        assertThat(source.snapshotState(1L).getRemainingSplits()).hasSize(1);
        assertThat(splitter.isAllSplitsFinished()).isTrue();
    }

    @Test
    void testExistingSplitterKeepsWorkerCapturedState() throws Exception {
        ControlledContext controlledContext = new ControlledContext(2);
        StatefulTestSplitter splitter = new StatefulTestSplitter(split);
        JdbcSourceEnumerator source =
                new JdbcSourceEnumerator(controlledContext, splitter, null, new ArrayList<>());
        source.start();
        controlledContext.runWorker(0);
        assertThat(source.snapshotState(1L).getOptionalUserDefinedSplitEnumeratorState())
                .isEqualTo(0);

        // The coordinator must retain the state captured with the batch, not a later live value.
        splitter.state = 9;
        controlledContext.runCallback(0);
        JdbcSourceEnumeratorState checkpoint = source.snapshotState(2L);
        assertThat(checkpoint.getRemainingSplits()).containsExactly(split);
        assertThat(checkpoint.getOptionalUserDefinedSplitEnumeratorState()).isEqualTo(1);
    }

    @Test
    void testExistingSplitterRetriesTransientDiscoveryFailure() throws Exception {
        ControlledContext controlledContext = new ControlledContext(2);
        FlakyPreparedSplitter splitter = new FlakyPreparedSplitter();
        JdbcSourceEnumerator source =
                new JdbcSourceEnumerator(controlledContext, splitter, null, new ArrayList<>());
        source.start();

        controlledContext.runWorker(0);
        controlledContext.runCallback(0);
        assertThat(controlledContext.calls).hasSize(2);
        assertThat(source.snapshotState(1L).getRemainingSplits()).isEmpty();

        controlledContext.runWorker(1);
        controlledContext.runCallback(1);
        assertThat(source.snapshotState(2L).getRemainingSplits()).hasSize(1);
        assertThat(splitter.attempts).isEqualTo(2);
    }

    @Test
    void testDiscoveryFailureFailsTheCoordinatorCallback() throws Exception {
        ControlledContext controlledContext = new ControlledContext(2);
        DynamicTestSplitter splitter =
                new DynamicTestSplitter(Collections.emptyList()) {
                    @Override
                    protected List<JdbcSourceSplit> discoverSplits(Connection connection) {
                        throw new IllegalStateException("invalid boundary query");
                    }
                };
        JdbcSourceEnumerator source =
                dynamicSource(controlledContext, splitter, Collections.emptyList());
        source.start();
        controlledContext.runWorker(0);

        assertThatThrownBy(() -> controlledContext.runCallback(0))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Failed to discover splits")
                .hasRootCauseMessage("invalid boundary query");
        assertThat(controlledContext.calls).hasSize(1);
        assertThat(source.snapshotState(1L).getOptionalUserDefinedSplitEnumeratorState())
                .isEqualTo(Boolean.FALSE);
    }

    private static JdbcSourceEnumerator dynamicSource(
            ControlledContext context,
            DynamicTestSplitter splitter,
            List<JdbcSourceSplit> remaining) {
        return new JdbcSourceEnumerator(
                context, splitter, new TestConnectionProvider(), new ArrayList<>(remaining));
    }

    private static class DynamicTestSplitter extends AbstractDynamicSplitterEnumerator {
        private final List<JdbcSourceSplit> splits;
        private int discoveryCount;

        private DynamicTestSplitter(List<JdbcSourceSplit> splits) {
            this.splits = splits;
        }

        @Override
        protected List<JdbcSourceSplit> discoverSplits(Connection connection) {
            discoveryCount++;
            return splits;
        }

        @Override
        protected String describeSource() {
            return "test source";
        }
    }

    private static class FlakyPreparedSplitter extends PreparedSplitterEnumerator {
        private int attempts;

        private FlakyPreparedSplitter() {
            super("SELECT ?", new Serializable[][] {{1}});
        }

        @Override
        public synchronized List<JdbcSourceSplit> enumerateSplits() {
            if (attempts++ == 0) {
                throw new IllegalStateException("transient failure");
            }
            return super.enumerateSplits();
        }
    }

    private static class StatefulTestSplitter implements SplitterEnumerator {
        private final JdbcSourceSplit split;
        private int state;
        private boolean finished;

        private StatefulTestSplitter(JdbcSourceSplit split) {
            this.split = split;
        }

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.BOUNDED;
        }

        @Override
        public void start(JdbcConnectionProvider connectionProvider) {}

        @Override
        public void close() {}

        @Override
        public boolean isAllSplitsFinished() {
            return finished;
        }

        @Override
        public List<JdbcSourceSplit> enumerateSplits() {
            state = 1;
            finished = true;
            return Collections.singletonList(split);
        }

        @Override
        public List<String> lineageQueries() {
            return Collections.emptyList();
        }

        @Override
        public Serializable serializableState() {
            return state;
        }

        @Override
        public SplitterEnumerator restoreState(Serializable restoredState) {
            state = (Integer) restoredState;
            return this;
        }
    }

    private static class TestConnectionProvider implements JdbcConnectionProvider {
        @Override
        public Connection getConnection() {
            return null;
        }

        @Override
        public Properties getProperties() {
            return new Properties();
        }

        @Override
        public boolean isConnectionValid() {
            return true;
        }

        @Override
        public Connection getOrEstablishConnection() {
            return null;
        }

        @Override
        public void closeConnection() {}

        @Override
        public Connection reestablishConnection() {
            return null;
        }
    }

    /** Separates worker execution from coordinator callbacks to test checkpoint interleavings. */
    private static class ControlledContext extends TestingSplitEnumeratorContext<JdbcSourceSplit> {
        private final List<ControlledCall<?>> calls = new ArrayList<>();

        private ControlledContext(int parallelism) {
            super(parallelism);
        }

        @Override
        public <T> void callAsync(Callable<T> callable, BiConsumer<T, Throwable> handler) {
            calls.add(new ControlledCall<>(callable, handler));
        }

        private void runWorker(int index) {
            calls.get(index).runWorker();
        }

        private void runCallback(int index) {
            calls.get(index).runCallback();
        }
    }

    private static class ControlledCall<T> {
        private final Callable<T> callable;
        private final BiConsumer<T, Throwable> handler;
        private T result;
        private Throwable error;

        private ControlledCall(Callable<T> callable, BiConsumer<T, Throwable> handler) {
            this.callable = callable;
            this.handler = handler;
        }

        private void runWorker() {
            try {
                result = callable.call();
            } catch (Throwable t) {
                error = t;
            }
        }

        private void runCallback() {
            handler.accept(result, error);
        }
    }

    private static JdbcSourceSplit createRandomSplit() {
        return new JdbcSourceSplit(
                String.valueOf(splitId++),
                "select 1",
                new Serializable[] {0},
                new CheckpointedOffset(0, 0));
    }

    private static JdbcSourceEnumerator createEnumerator(
            final SplitEnumeratorContext<JdbcSourceSplit> context,
            final JdbcSourceSplit... splits) {

        return new JdbcSourceEnumerator(
                context,
                new SplitterEnumerator() {
                    @Override
                    public Boundedness getBoundedness() {
                        return Boundedness.BOUNDED;
                    }

                    @Override
                    public void start(JdbcConnectionProvider connectionProvider) {}

                    @Override
                    public void close() {}

                    @Override
                    public boolean isAllSplitsFinished() {
                        return true;
                    }

                    @Override
                    public List<JdbcSourceSplit> enumerateSplits() {
                        return Collections.emptyList();
                    }

                    @Override
                    public List<String> lineageQueries() {
                        return Collections.emptyList();
                    }

                    @Override
                    public Serializable serializableState() {
                        return null;
                    }

                    @Override
                    public SplitterEnumerator restoreState(Serializable state) {
                        return null;
                    }
                },
                null,
                Arrays.stream(splits).collect(Collectors.toList()));
    }
}
