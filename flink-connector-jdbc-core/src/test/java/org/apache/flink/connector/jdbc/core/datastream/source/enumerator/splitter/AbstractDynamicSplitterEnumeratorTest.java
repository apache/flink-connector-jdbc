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

package org.apache.flink.connector.jdbc.core.datastream.source.enumerator.splitter;

import org.apache.flink.connector.jdbc.core.datastream.source.split.CheckpointedOffset;
import org.apache.flink.connector.jdbc.core.datastream.source.split.JdbcSourceSplit;
import org.apache.flink.connector.jdbc.datasource.connections.JdbcConnectionProvider;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

class AbstractDynamicSplitterEnumeratorTest {

    private CountingConnectionProvider connectionProvider;

    @BeforeEach
    void setUp() {
        connectionProvider = new CountingConnectionProvider();
    }

    @Test
    void testStartDoesNotOpenConnection() {
        TestEnumerator enumerator = new TestEnumerator(singletonSplitList());

        enumerator.start(connectionProvider);

        assertThat(connectionProvider.getOrEstablishConnectionCallCount).isZero();
        assertThat(connectionProvider.closeConnectionCallCount).isZero();
    }

    @Test
    void testFirstEnumerateSplitsDiscoversOnce() throws Exception {
        List<JdbcSourceSplit> expected = singletonSplitList();
        TestEnumerator enumerator = new TestEnumerator(expected);
        enumerator.start(connectionProvider);

        List<JdbcSourceSplit> result = enumerator.enumerateSplits();

        assertThat(result).isEqualTo(expected);
        assertThat(enumerator.isAllSplitsFinished()).isFalse();
        assertThat(enumerator.discoverCallCount).isEqualTo(1);
        assertThat(connectionProvider.getOrEstablishConnectionCallCount).isEqualTo(1);
    }

    @Test
    void testRepeatedEnumerateSplitsOnlyDiscoversOnce() throws Exception {
        TestEnumerator enumerator = new TestEnumerator(singletonSplitList());
        enumerator.start(connectionProvider);

        enumerator.enumerateSplits();
        List<JdbcSourceSplit> second = enumerator.enumerateSplits();

        assertThat(second).isEmpty();
        assertThat(enumerator.isAllSplitsFinished()).isFalse();
        assertThat(enumerator.discoverCallCount).isEqualTo(1);
        assertThat(connectionProvider.getOrEstablishConnectionCallCount).isEqualTo(1);
        assertThat(enumerator.onSplitsIntegrated(Boolean.FALSE)).isEqualTo(Boolean.TRUE);
        assertThat(enumerator.isAllSplitsFinished()).isTrue();
        assertThat(enumerator.enumerateSplits()).isEmpty();
    }

    @Test
    void testIsAllSplitsFinishedTracksState() throws Exception {
        TestEnumerator enumerator = new TestEnumerator(singletonSplitList());
        enumerator.start(connectionProvider);

        assertThat(enumerator.isAllSplitsFinished()).isFalse();

        enumerator.enumerateSplits();
        assertThat(enumerator.isAllSplitsFinished()).isFalse();

        assertThat(enumerator.onSplitsIntegrated(Boolean.FALSE)).isEqualTo(Boolean.TRUE);
        assertThat(enumerator.isAllSplitsFinished()).isTrue();
    }

    @Test
    void testRestoreStateSkipsRediscovery() throws Exception {
        TestEnumerator enumerator = new TestEnumerator(singletonSplitList());

        enumerator.restoreState(true);
        enumerator.start(connectionProvider);
        List<JdbcSourceSplit> result = enumerator.enumerateSplits();

        assertThat(result).isEmpty();
        assertThat(enumerator.discoverCallCount).isZero();
        assertThat(connectionProvider.getOrEstablishConnectionCallCount).isZero();
    }

    @Test
    void testCloseDelegatesToConnectionProvider() {
        TestEnumerator enumerator = new TestEnumerator(singletonSplitList());
        enumerator.start(connectionProvider);

        enumerator.close();

        assertThat(connectionProvider.closeConnectionCallCount).isEqualTo(1);
    }

    @Test
    void testCloseWithoutStartIsNoOp() {
        TestEnumerator enumerator = new TestEnumerator(singletonSplitList());

        enumerator.close();

        assertThat(connectionProvider.closeConnectionCallCount).isZero();
    }

    @Test
    void testSerializableStateReflectsFinishedFlag() throws Exception {
        TestEnumerator enumerator = new TestEnumerator(singletonSplitList());
        enumerator.start(connectionProvider);

        assertThat(enumerator.serializableState()).isEqualTo(Boolean.FALSE);

        enumerator.enumerateSplits();
        assertThat(enumerator.serializableState()).isEqualTo(Boolean.FALSE);

        enumerator.onSplitsIntegrated(Boolean.FALSE);
        assertThat(enumerator.serializableState()).isEqualTo(Boolean.TRUE);
    }

    @Test
    void testEmptyDiscoveryFinishesWithoutRepeatedQuery() throws Exception {
        TestEnumerator enumerator = new TestEnumerator(Collections.emptyList());
        enumerator.start(connectionProvider);

        List<JdbcSourceSplit> discovered = enumerator.enumerateSplits();
        List<JdbcSourceSplit> repeated = enumerator.enumerateSplits();
        assertThat(discovered).isEmpty();
        assertThat(repeated).isEmpty();
        assertThat(enumerator.serializableState()).isEqualTo(Boolean.FALSE);
        assertThat(enumerator.onSplitsIntegrated(Boolean.FALSE)).isEqualTo(Boolean.TRUE);
        assertThat(enumerator.serializableState()).isEqualTo(Boolean.TRUE);
        assertThat(enumerator.discoverCallCount).isEqualTo(1);
    }

    @Test
    void testSameInstanceCanRestoreAndRestart() throws Exception {
        TestEnumerator enumerator = new TestEnumerator(singletonSplitList());
        enumerator.start(connectionProvider);
        Serializable unfinishedCheckpoint = enumerator.serializableState();
        List<JdbcSourceSplit> first = enumerator.enumerateSplits();
        enumerator.close();

        enumerator.restoreState(unfinishedCheckpoint);
        enumerator.start(connectionProvider);
        List<JdbcSourceSplit> rediscovered = enumerator.enumerateSplits();
        assertThat(rediscovered).containsExactlyElementsOf(first);
        assertThat(enumerator.discoverCallCount).isEqualTo(2);
        enumerator.onSplitsIntegrated(Boolean.FALSE);
        Serializable finishedCheckpoint = enumerator.serializableState();
        enumerator.close();

        enumerator.restoreState(finishedCheckpoint);
        enumerator.start(connectionProvider);
        assertThat(enumerator.enumerateSplits()).isEmpty();
        assertThat(enumerator.discoverCallCount).isEqualTo(2);
        enumerator.close();

        // With no checkpoint, the same source instance starts a fresh discovery.
        enumerator.start(connectionProvider);
        assertThat(enumerator.enumerateSplits()).containsExactlyElementsOf(first);
        assertThat(enumerator.discoverCallCount).isEqualTo(3);
    }

    @Test
    void testEnumeratorSurvivesJavaSerialization() {
        // JdbcSource, which holds a SplitterEnumerator instance as a field, is itself Java
        // Serializable so Flink can ship it as part of the job graph. Object (used for the
        // discovery lock) isn't Serializable, so that field must stay transient and be
        // reconstructed on the other side - otherwise every job using a splitter built on this
        // base class would fail at submission time with a NotSerializableException.
        TestEnumerator enumerator = new TestEnumerator(singletonSplitList());

        assertThatCode(
                        () -> {
                            ByteArrayOutputStream baos = new ByteArrayOutputStream();
                            try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
                                oos.writeObject(enumerator);
                            }
                            try (ObjectInputStream ois =
                                    new ObjectInputStream(
                                            new ByteArrayInputStream(baos.toByteArray()))) {
                                ois.readObject();
                            }
                        })
                .doesNotThrowAnyException();
    }

    private static List<JdbcSourceSplit> singletonSplitList() {
        return Collections.singletonList(
                new JdbcSourceSplit("0", "SELECT 1", null, new CheckpointedOffset()));
    }

    /** Minimal concrete subclass exercising the abstract discovery hooks. */
    private static class TestEnumerator extends AbstractDynamicSplitterEnumerator {
        private final List<JdbcSourceSplit> splitsToReturn;
        private int discoverCallCount = 0;

        TestEnumerator(List<JdbcSourceSplit> splitsToReturn) {
            this.splitsToReturn = splitsToReturn;
        }

        @Override
        protected List<JdbcSourceSplit> discoverSplits(Connection connection) {
            discoverCallCount++;
            return splitsToReturn;
        }

        @Override
        protected String describeSource() {
            return "test-source";
        }
    }

    /** Tracks call counts instead of returning a real connection - no test here needs one. */
    private static class CountingConnectionProvider implements JdbcConnectionProvider {
        private int getOrEstablishConnectionCallCount = 0;
        private int closeConnectionCallCount = 0;

        @Override
        public Connection getConnection() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Properties getProperties() {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isConnectionValid() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Connection getOrEstablishConnection() throws SQLException {
            getOrEstablishConnectionCallCount++;
            return null;
        }

        @Override
        public void closeConnection() {
            closeConnectionCallCount++;
        }

        @Override
        public Connection reestablishConnection() {
            throw new UnsupportedOperationException();
        }
    }
}
