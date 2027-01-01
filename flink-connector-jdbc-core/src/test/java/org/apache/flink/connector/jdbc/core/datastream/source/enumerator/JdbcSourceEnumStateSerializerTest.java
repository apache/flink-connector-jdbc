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

import org.apache.flink.connector.jdbc.core.datastream.source.split.CheckpointedOffset;
import org.apache.flink.connector.jdbc.core.datastream.source.split.JdbcSourceSplit;
import org.apache.flink.connector.jdbc.core.datastream.source.split.JdbcSourceSplitSerializer;
import org.apache.flink.util.StringUtils;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.Serializable;
import java.util.Arrays;
import java.util.Collections;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Test for {@link
 * org.apache.flink.connector.jdbc.core.datastream.source.enumerator.JdbcSourceEnumStateSerializer}.
 */
class JdbcSourceEnumStateSerializerTest {

    private final JdbcSourceEnumeratorState state =
            new JdbcSourceEnumeratorState(
                    Arrays.asList(new JdbcSourceSplit("1", "select 1", null, null)),
                    Arrays.asList(
                            new JdbcSourceSplit(
                                    "1",
                                    "select 1",
                                    new Serializable[] {new Integer(0)},
                                    new CheckpointedOffset(0, 10))),
                    Arrays.asList(new JdbcSourceSplit("1", "select 1", null, null)),
                    null);
    private final JdbcSourceEnumeratorState mockedState = new MockedJdbcSourceEnumState(state);
    private final JdbcSourceEnumStateSerializer serializer =
            new JdbcSourceEnumStateSerializer(new JdbcSourceSplitSerializer());
    private final JdbcSourceEnumStateSerializer mockedSerializer =
            new JdbcSourceEnumStateSerializer(new JdbcSourceSplitSerializer()) {
                @Override
                public int getVersion() {
                    return new Random().nextInt(10) + 2;
                }
            };

    @Test
    void testSerialize() throws IOException {
        // Test for un-matched instance of splits.
        assertThatThrownBy(() -> serializer.serialize(mockedState))
                .isInstanceOf(IllegalArgumentException.class);

        // Test for matched version.
        assertThat(serializer.deserialize(serializer.getVersion(), serializer.serialize(state)))
                .isEqualTo(state);
    }

    @Test
    void testDeserialize() throws IOException {
        // Test for un-matched version.
        assertThatThrownBy(
                        () ->
                                mockedSerializer.deserialize(
                                        mockedSerializer.getVersion(), serializer.serialize(state)))
                .isInstanceOf(IOException.class);

        // Test for matched version.
        assertThat(serializer.deserialize(serializer.getVersion(), serializer.serialize(state)))
                .isEqualTo(state);
    }

    @Test
    void testAllSplitsEnumerated() throws IOException {
        final JdbcSourceEnumeratorState allEnumerated =
                new JdbcSourceEnumeratorState(
                        state.getCompletedSplits(),
                        state.getPendingSplits(),
                        state.getRemainingSplits(),
                        null,
                        true);

        assertThat(
                        serializer.deserialize(
                                serializer.getVersion(), serializer.serialize(allEnumerated)))
                .isEqualTo(allEnumerated)
                .isNotEqualTo(state);
    }

    /**
     * The enumerator state in a savepoint of connector 4.1.0. It had these bytes before the splits
     * were enumerated as well as after all of them were assigned.
     */
    @Test
    void testDeserializeVersion0() throws IOException {
        final byte[] savepoint =
                StringUtils.hexStringToByte("00000000000000000000000000000005aced000570");

        assertThat(serializer.deserialize(0, savepoint))
                .isEqualTo(
                        new JdbcSourceEnumeratorState(
                                Collections.emptyList(),
                                Collections.emptyList(),
                                Collections.emptyList(),
                                null,
                                false));
    }

    /** After a restore, connector 4.1.0 could give a new split the id of an earlier one. */
    @Test
    void testRemainingSplitsOfVersion0GetNewIds() throws IOException {
        final JdbcSourceSplit split = new JdbcSourceSplit("1", "select 1", null, null);
        final byte[] version1 =
                serializer.serialize(
                        new JdbcSourceEnumeratorState(
                                Collections.emptyList(),
                                Collections.emptyList(),
                                Arrays.asList(split, split),
                                null));
        // Version 1 only added a boolean at the end.
        final byte[] version0 = Arrays.copyOf(version1, version1.length - 1);

        assertThat(serializer.deserialize(0, version0).getRemainingSplits())
                .extracting(JdbcSourceSplit::splitId)
                .hasSize(2)
                .doesNotContain("1")
                .doesNotHaveDuplicates();
    }

    static class MockedJdbcSourceEnumState extends JdbcSourceEnumeratorState {

        public MockedJdbcSourceEnumState(JdbcSourceEnumeratorState state) {
            super(
                    state.getCompletedSplits(),
                    state.getPendingSplits(),
                    state.getRemainingSplits(),
                    state.getOptionalUserDefinedSplitEnumeratorState());
        }
    }
}
