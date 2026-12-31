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
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.core.datastream.source.enumerator.splitter.PreparedSplitterEnumerator;
import org.apache.flink.connector.jdbc.core.datastream.source.enumerator.splitter.SplitterEnumerator;
import org.apache.flink.connector.jdbc.core.datastream.source.split.CheckpointedOffset;
import org.apache.flink.connector.jdbc.core.datastream.source.split.JdbcSourceSplit;
import org.apache.flink.connector.jdbc.datasource.connections.JdbcConnectionProvider;
import org.apache.flink.connector.jdbc.datasource.connections.SimpleJdbcConnectionProvider;
import org.apache.flink.connector.testutils.source.reader.TestingSplitEnumeratorContext;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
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
    void testRestartedReaderOnlyGetsSplitsItRequests() throws Exception {
        final SplitterEnumerator splitter =
                PreparedSplitterEnumerator.of("select 1", new Serializable[][] {{0}});
        final JdbcSourceEnumerator enumerator =
                new JdbcSourceEnumerator(context, splitter, null, new ArrayList<>());
        enumerator.start();
        context.registerReader(1, "somehost");
        enumerator.addReader(1);
        enumerator.handleSplitRequest(1, "somehost");

        // The reader fails while it waits, and restarts with a split from its state.
        enumerator.addSplitsBack(Collections.emptyList(), 1);
        enumerator.addReader(1);
        context.triggerAllActions();
        assertThat(context.getSplitAssignments()).doesNotContainKey(1);
        assertThat(enumerator.snapshotState(1L).getRemainingSplits()).hasSize(1);

        enumerator.handleSplitRequest(1, "somehost");
        assertThat(context.getSplitAssignments().get(1).getAssignedSplits()).hasSize(1);
    }

    @Test
    void testNoMoreSplitsWhileAReaderIsDown() throws Exception {
        final JdbcSourceEnumerator enumerator =
                new JdbcSourceEnumerator(
                        context,
                        PreparedSplitterEnumerator.of("select 1"),
                        null,
                        new ArrayList<>());
        enumerator.start();
        for (int reader : new int[] {1, 0}) {
            context.registerReader(reader, "somehost");
            enumerator.addReader(reader);
            enumerator.handleSplitRequest(reader, "somehost");
        }

        // Reader 1 gets the only split. Flink fails the job if reader 0 is signalled now.
        context.registeredReaders().remove(0);
        context.triggerAllActions();
        assertThat(context.getSplitAssignments()).containsOnlyKeys(1);
    }

    @Test
    void testCloseConnectionProvider() throws Exception {
        final AtomicBoolean closed = new AtomicBoolean();
        final JdbcConnectionProvider connectionProvider =
                new SimpleJdbcConnectionProvider(
                        new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                                .withUrl("jdbc:none")
                                .build()) {
                    @Override
                    public void closeConnection() {
                        closed.set(true);
                        throw new IllegalStateException("No connection");
                    }
                };
        final JdbcSourceEnumerator enumerator =
                new JdbcSourceEnumerator(
                        context, new FailingSplitter(), connectionProvider, new ArrayList<>());

        // The failure of the splitter is thrown, that of the provider only logged.
        assertThatThrownBy(enumerator::close).hasMessage("Splitter failed");
        assertThat(closed).isTrue();
    }

    @Test
    void testFailedEnumerationIsNotCheckpointedAsFinished() throws Exception {
        final SplitterEnumerator splitter = new FailingSplitter();
        final JdbcSourceEnumerator enumerator =
                new JdbcSourceEnumerator(context, splitter, null, new ArrayList<>());
        enumerator.start();
        context.triggerAllActions();

        assertThat(splitter.isAllSplitsFinished()).isTrue();
        assertThat(enumerator.snapshotState(1L).isAllSplitsEnumerated()).isFalse();
    }

    /** A splitter that says it is finished, although its first enumeration failed. */
    private static final class FailingSplitter extends PreparedSplitterEnumerator {

        private FailingSplitter() {
            super("select 1", new Serializable[][] {{0}});
        }

        @Override
        public synchronized List<JdbcSourceSplit> enumerateSplits() {
            if (isAllSplitsFinished()) {
                return super.enumerateSplits();
            }
            super.enumerateSplits();
            throw new IllegalStateException("Splitter failed");
        }

        @Override
        public void close() {
            throw new IllegalStateException("Splitter failed");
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
