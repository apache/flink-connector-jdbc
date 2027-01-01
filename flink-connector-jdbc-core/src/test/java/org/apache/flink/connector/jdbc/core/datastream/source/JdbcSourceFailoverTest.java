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

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderInfo;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.connector.jdbc.core.datastream.source.config.ContinuousUnBoundingSettings;
import org.apache.flink.connector.jdbc.core.datastream.source.enumerator.JdbcSourceEnumeratorState;
import org.apache.flink.connector.jdbc.core.datastream.source.enumerator.splitter.PreparedSplitterEnumerator;
import org.apache.flink.connector.jdbc.core.datastream.source.enumerator.splitter.SlideTimingSplitterEnumerator;
import org.apache.flink.connector.jdbc.core.datastream.source.enumerator.splitter.SplitterEnumerator;
import org.apache.flink.connector.jdbc.core.datastream.source.split.CheckpointedOffset;
import org.apache.flink.connector.jdbc.core.datastream.source.split.JdbcSourceSplit;
import org.apache.flink.connector.jdbc.datasource.connections.JdbcConnectionProvider;
import org.apache.flink.connector.jdbc.split.JdbcGenericParameterValuesProvider;
import org.apache.flink.connector.jdbc.split.JdbcSlideTimingParameterProvider;
import org.apache.flink.connector.testutils.source.reader.TestingSplitEnumeratorContext;
import org.apache.flink.core.io.SimpleVersionedSerialization;
import org.apache.flink.testutils.ClassLoaderUtils;
import org.apache.flink.util.InstantiationUtil;
import org.apache.flink.util.TemporaryClassLoaderContext;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/**
 * Checks that a job counts every split of a {@link JdbcSource} exactly once, whatever the order in
 * which splits are listed, handled, checkpointed and read around a failover.
 */
class JdbcSourceFailoverTest {

    private static final int READERS = 2;
    private static final int MAX_STEPS = 5;

    /** A second failover shows what the first one left behind in the source. */
    private static final int MAX_FAILOVERS = 2;

    private static final long DAY = Duration.ofDays(1).toMillis();
    private static final String SQL = "select * from t where a >= ? and a < ?";
    private static final Serializable[][] RANGES = {{0L, 1L}, {1L, 2L}, {2L, 3L}};

    /** Everything that can happen next in a job, in any order. */
    private enum Step {
        /** The worker thread lists splits. */
        LIST,
        /** The coordinator thread handles the splits that were listed. */
        HANDLE,
        /** The next reader starts, and requests a split unless it has one from its state. */
        START_READER,
        /** The first busy reader finishes its split and requests another one. */
        READ,
        CHECKPOINT,
        /** The task of reader 0 fails, which leaves the enumerator as it is. */
        FAIL_READER,
        /** The coordinator is recreated in the same JobManager, from the same source instance. */
        GLOBAL_FAILOVER,
        /** The source is deserialized again: savepoint, JobManager failover, adaptive scheduler. */
        RESTORE,
        /** The enumerator from before the failover is still running. */
        STALE_LIST,
        STALE_HANDLE
    }

    static Stream<Arguments> splitters() {
        long start = System.currentTimeMillis() - 3 * DAY - DAY / 2;
        return Stream.of(
                arguments(
                        "PreparedSplitterEnumerator",
                        builder().setSplitter(PreparedSplitterEnumerator.of(SQL, RANGES))),
                arguments(
                        "SlideTimingSplitterEnumerator",
                        builder()
                                .setSplitter(
                                        SlideTimingSplitterEnumerator.builder()
                                                .setSqlTemplate(SQL)
                                                .setStartMillis(start)
                                                .setSlideSpanMillis(DAY)
                                                .setSlideStepMillis(DAY)
                                                .setSplitGenerateDelayMillis(0L)
                                                .build())),
                arguments(
                        "setSql, bounded",
                        builder()
                                .setSql(SQL)
                                .setJdbcParameterValuesProvider(
                                        new JdbcGenericParameterValuesProvider(RANGES))),
                arguments(
                        "setSql, continuous",
                        builder()
                                .setSql(SQL)
                                .setContinuousUnBoundingSettings(
                                        new ContinuousUnBoundingSettings(null, Duration.ZERO))
                                .setJdbcParameterValuesProvider(
                                        new JdbcSlideTimingParameterProvider(start, DAY, DAY, 0L))),
                arguments(
                        "user-written, lists everything at once and has no state",
                        builder().setSplitter(new UserSplitter(RANGES.length, false))),
                arguments(
                        "user-written, lists one split at a time and keeps its position",
                        builder().setSplitter(new UserSplitter(1, true))));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("splitters")
    void testEverySplitIsCountedOnce(String name, JdbcSourceBuilder<Integer> builder)
            throws Exception {
        final byte[] jobGraph = InstantiationUtil.serializeObject(builder.build());
        final List<String> expected = splitsWithoutFailover(jobGraph);

        checkOrders(jobGraph, expected, Collections.emptyList(), MAX_STEPS);
        // A reader is in the middle of a split when the checkpoint is taken.
        checkOrders(
                jobGraph,
                expected,
                Arrays.asList(Step.LIST, Step.HANDLE, Step.START_READER, Step.CHECKPOINT),
                MAX_STEPS - 1);
    }

    private static void checkOrders(
            byte[] jobGraph, List<String> expected, List<Step> start, int maxSteps)
            throws Exception {
        // Breadth first, so that the first order that fails is also the shortest one.
        final ArrayDeque<List<Step>> orders = new ArrayDeque<>();
        orders.add(start);
        while (!orders.isEmpty()) {
            final List<Step> order = orders.poll();

            final Job job = new Job(jobGraph, order);
            if (order.size() < start.size() + maxSteps) {
                for (Step next : job.possibleSteps()) {
                    final List<Step> longer = new ArrayList<>(order);
                    longer.add(next);
                    orders.add(longer);
                }
            }

            job.runToTheEnd();
            assertThat(job.countedByAllReaders())
                    .as("splits counted after %s", order)
                    .containsExactlyInAnyOrderElementsOf(expected);
            assertThat(job.readersWithoutEnd())
                    .as("readers that never end after %s", order)
                    .isEmpty();
        }
    }

    private static List<String> splitsWithoutFailover(byte[] jobGraph) throws Exception {
        final Job job = new Job(jobGraph, Collections.emptyList());
        job.runToTheEnd();
        final List<String> counted = job.countedByAllReaders();
        assertThat(counted).hasSize(RANGES.length).doesNotHaveDuplicates();
        return counted;
    }

    /**
     * A restore from 4.1.0 state lists splits again that were already listed. Here, two restores
     * from the same checkpoint list the same splits.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("splitters")
    void testSplitsListedAgainGetOtherIds(String name, JdbcSourceBuilder<Integer> builder)
            throws Exception {
        final JdbcSource<Integer> source = builder.build();
        final SplitEnumerator<JdbcSourceSplit, JdbcSourceEnumeratorState> enumerator =
                source.createEnumerator(new ControlledContext());
        enumerator.start();
        final byte[] beforeListing =
                SimpleVersionedSerialization.writeVersionAndSerialize(
                        source.getEnumeratorCheckpointSerializer(), enumerator.snapshotState(1L));

        final List<JdbcSourceSplit> splits = listSplits(source, beforeListing);
        final List<JdbcSourceSplit> listedAgain = listSplits(source, beforeListing);

        assertThat(splits).hasSize(RANGES.length);
        assertThat(listedAgain)
                .usingRecursiveFieldByFieldElementComparatorIgnoringFields("id")
                .containsExactlyElementsOf(splits);
        assertThat(Stream.concat(splits.stream(), listedAgain.stream()))
                .extracting(JdbcSourceSplit::splitId)
                .doesNotHaveDuplicates();
    }

    private static List<JdbcSourceSplit> listSplits(JdbcSource<Integer> source, byte[] checkpoint)
            throws Exception {
        final ControlledContext context = new ControlledContext();
        final SplitEnumerator<JdbcSourceSplit, JdbcSourceEnumeratorState> enumerator =
                source.restoreEnumerator(
                        context,
                        SimpleVersionedSerialization.readVersionAndDeSerialize(
                                source.getEnumeratorCheckpointSerializer(), checkpoint));
        enumerator.start();
        for (int i = 0; i < RANGES.length && !context.callables.isEmpty(); i++) {
            context.callables.remove(0).run();
            context.handlers.remove(0).run();
        }
        return enumerator.snapshotState(1L).getRemainingSplits();
    }

    @Test
    void testEnumeratorsDoNotShareAConnectionProvider() throws Exception {
        ProviderSplitter.PROVIDERS.clear();
        final JdbcSource<Integer> source = builder().setSplitter(new ProviderSplitter()).build();
        final JdbcSourceEnumeratorState checkpoint =
                source.createEnumerator(new ControlledContext()).snapshotState(1L);

        source.createEnumerator(new ControlledContext()).start();
        source.createEnumerator(new ControlledContext()).start();
        source.restoreEnumerator(new ControlledContext(), checkpoint).start();
        source.restoreEnumerator(new ControlledContext(), checkpoint).start();

        final Set<JdbcConnectionProvider> distinct =
                Collections.newSetFromMap(new IdentityHashMap<>());
        distinct.addAll(ProviderSplitter.PROVIDERS);
        assertThat(distinct).hasSize(4);
    }

    /** With the connector in Flink's lib folder, its class loader doesn't know user classes. */
    @Test
    void testParametersOfAUserClass() throws Exception {
        final ClassLoaderUtils.ObjectAndClassLoader<Serializable> userObject =
                ClassLoaderUtils.createSerializableObjectFromNewClassLoader();
        final JdbcSource<Integer> source =
                builder()
                        .setSplitter(
                                PreparedSplitterEnumerator.of(
                                        SQL, new Serializable[][] {{userObject.getObject()}}))
                        .build();

        try (TemporaryClassLoaderContext ignored =
                TemporaryClassLoaderContext.of(userObject.getClassLoader())) {
            assertThat(source.createEnumerator(new ControlledContext())).isNotNull();
        }
    }

    private static JdbcSourceBuilder<Integer> builder() {
        return JdbcSource.<Integer>builder()
                .setTypeInformation(Types.INT)
                .setResultExtractor(resultSet -> resultSet.getInt(1))
                .setDBUrl("jdbc:none")
                .setDriverName("none");
    }

    /** A job that reads the source and keeps the splits it has counted in its checkpoints. */
    private static final class Job {

        private final byte[] jobGraph;
        private JdbcSource<Integer> source;
        private ControlledContext context;
        private SplitEnumerator<JdbcSourceSplit, JdbcSourceEnumeratorState> enumerator;
        private ControlledContext staleContext;

        private Map<Integer, List<String>> counted = new TreeMap<>();
        private Map<Integer, JdbcSourceSplit> reading = new TreeMap<>();
        private final Map<Integer, List<JdbcSourceSplit>> assignedSinceCheckpoint = new TreeMap<>();
        private int failovers;
        private int assignmentsSeen;
        private int emptyListings;

        private byte[] checkpointedEnumerator;
        private Map<Integer, List<String>> checkpointedCounted = Collections.emptyMap();
        private Map<Integer, JdbcSourceSplit> checkpointedReading = Collections.emptyMap();

        private Job(byte[] jobGraph, List<Step> order) throws Exception {
            this.jobGraph = jobGraph;
            this.source = deserialize();
            startEnumerator();
            for (Step step : order) {
                run(step);
            }
        }

        private JdbcSource<Integer> deserialize() throws Exception {
            return InstantiationUtil.deserializeObject(jobGraph, getClass().getClassLoader());
        }

        private Set<Step> possibleSteps() {
            final Set<Step> steps = EnumSet.noneOf(Step.class);
            if (!context.callables.isEmpty()) {
                steps.add(Step.LIST);
            }
            if (!context.handlers.isEmpty()) {
                steps.add(Step.HANDLE);
            }
            if (nextReader() < READERS) {
                steps.add(Step.START_READER);
            }
            if (busyReader() < READERS) {
                steps.add(Step.READ);
            }
            if (context.registeredReaders().containsKey(0)) {
                steps.add(Step.FAIL_READER);
            }
            steps.add(Step.CHECKPOINT);
            if (failovers < MAX_FAILOVERS) {
                steps.add(Step.GLOBAL_FAILOVER);
                steps.add(Step.RESTORE);
            }
            if (staleContext != null) {
                if (!staleContext.callables.isEmpty()) {
                    steps.add(Step.STALE_LIST);
                }
                if (!staleContext.handlers.isEmpty()) {
                    steps.add(Step.STALE_HANDLE);
                }
            }
            return steps;
        }

        private void run(Step step) throws Exception {
            switch (step) {
                case LIST:
                    context.callables.remove(0).run();
                    break;
                case HANDLE:
                    final int before = context.assignments.size();
                    context.handlers.remove(0).run();
                    emptyListings = before == context.assignments.size() ? emptyListings + 1 : 0;
                    break;
                case START_READER:
                    final int reader = nextReader();
                    context.registerReader(reader, "host");
                    enumerator.addReader(reader);
                    if (!reading.containsKey(reader)) {
                        enumerator.handleSplitRequest(reader, "host");
                    }
                    break;
                case READ:
                    final int busy = busyReader();
                    counted.computeIfAbsent(busy, ignored -> new ArrayList<>())
                            .add(Arrays.toString(reading.remove(busy).getParameters()));
                    enumerator.handleSplitRequest(busy, "host");
                    break;
                case CHECKPOINT:
                    checkpointedEnumerator =
                            SimpleVersionedSerialization.writeVersionAndSerialize(
                                    source.getEnumeratorCheckpointSerializer(),
                                    enumerator.snapshotState(1L));
                    checkpointedCounted = copy(counted);
                    checkpointedReading = new TreeMap<>(reading);
                    assignedSinceCheckpoint.clear();
                    break;
                case FAIL_READER:
                    context.unregisterReader(0);
                    restore(counted, copy(checkpointedCounted));
                    restore(reading, checkpointedReading);
                    final List<JdbcSourceSplit> splits = assignedSinceCheckpoint.remove(0);
                    enumerator.addSplitsBack(splits == null ? Collections.emptyList() : splits, 0);
                    break;
                case RESTORE:
                    source = deserialize();
                // fall through
                case GLOBAL_FAILOVER:
                    failovers++;
                    enumerator.close();
                    staleContext = context;
                    counted = copy(checkpointedCounted);
                    reading = new TreeMap<>(checkpointedReading);
                    assignedSinceCheckpoint.clear();
                    startEnumerator();
                    break;
                case STALE_LIST:
                    staleContext.callables.remove(0).run();
                    break;
                case STALE_HANDLE:
                    staleContext.handlers.remove(0).run();
                    break;
            }
            for (; assignmentsSeen < context.assignments.size(); assignmentsSeen++) {
                final Map.Entry<Integer, JdbcSourceSplit> assignment =
                        context.assignments.get(assignmentsSeen);
                assertThat(reading.put(assignment.getKey(), assignment.getValue()))
                        .as("split that reader %s still had", assignment.getKey())
                        .isNull();
                assignedSinceCheckpoint
                        .computeIfAbsent(assignment.getKey(), ignored -> new ArrayList<>())
                        .add(assignment.getValue());
            }
            // A restore at a lower parallelism can give any of these splits to the same reader,
            // which tracks its splits by id.
            assertThat(
                            Stream.concat(
                                    reading.values().stream(),
                                    enumerator.snapshotState(1L).getRemainingSplits().stream()))
                    .extracting(JdbcSourceSplit::splitId)
                    .as("ids of the splits that still have to be read")
                    .doesNotHaveDuplicates();
        }

        private int nextReader() {
            int reader = 0;
            while (context.registeredReaders().containsKey(reader)) {
                reader++;
            }
            return reader;
        }

        private int busyReader() {
            int reader = 0;
            while (reader < READERS
                    && !(context.registeredReaders().containsKey(reader)
                            && reading.containsKey(reader))) {
                reader++;
            }
            return reader;
        }

        private List<String> countedByAllReaders() {
            return counted.values().stream().flatMap(List::stream).collect(Collectors.toList());
        }

        private static Map<Integer, List<String>> copy(Map<Integer, List<String>> counted) {
            final Map<Integer, List<String>> copy = new TreeMap<>();
            counted.forEach((reader, splits) -> copy.put(reader, new ArrayList<>(splits)));
            return copy;
        }

        private static <T> void restore(Map<Integer, T> state, Map<Integer, T> checkpoint) {
            state.remove(0);
            if (checkpoint.containsKey(0)) {
                state.put(0, checkpoint.get(0));
            }
        }

        private void startEnumerator() throws Exception {
            context = new ControlledContext();
            assignmentsSeen = 0;
            emptyListings = 0;
            enumerator =
                    checkpointedEnumerator == null
                            ? source.createEnumerator(context)
                            : source.restoreEnumerator(
                                    context,
                                    SimpleVersionedSerialization.readVersionAndDeSerialize(
                                            source.getEnumeratorCheckpointSerializer(),
                                            checkpointedEnumerator));
            enumerator.start();
        }

        private void runToTheEnd() throws Exception {
            while (true) {
                if (!context.handlers.isEmpty()) {
                    run(Step.HANDLE);
                } else if (nextReader() < READERS) {
                    run(Step.START_READER);
                } else if (!context.callables.isEmpty() && emptyListings < RANGES.length + 1) {
                    run(Step.LIST);
                } else if (busyReader() < READERS) {
                    run(Step.READ);
                } else {
                    return;
                }
            }
        }

        private List<Integer> readersWithoutEnd() {
            final List<Integer> readers = new ArrayList<>();
            for (int i = 0; source.getBoundedness() == Boundedness.BOUNDED && i < READERS; i++) {
                if (!context.ended.contains(i)) {
                    readers.add(i);
                }
            }
            return readers;
        }
    }

    /** Keeps the worker thread, the coordinator thread and the readers apart. */
    private static final class ControlledContext
            extends TestingSplitEnumeratorContext<JdbcSourceSplit> {

        private final Map<Integer, ReaderInfo> readers = new HashMap<>();
        private final List<Runnable> callables = new ArrayList<>();
        private final List<Runnable> handlers = new ArrayList<>();
        private final List<Map.Entry<Integer, JdbcSourceSplit>> assignments = new ArrayList<>();
        private final List<Integer> ended = new ArrayList<>();

        private ControlledContext() {
            super(READERS);
        }

        @Override
        public void registerReader(int subtask, String hostname) {
            readers.put(subtask, new ReaderInfo(subtask, hostname));
        }

        private void unregisterReader(int subtask) {
            readers.remove(subtask);
            ended.remove((Integer) subtask);
        }

        @Override
        public Map<Integer, ReaderInfo> registeredReaders() {
            return readers;
        }

        @Override
        public <T> void callAsync(Callable<T> callable, BiConsumer<T, Throwable> handler) {
            callables.add(
                    () -> {
                        try {
                            final T result = callable.call();
                            handlers.add(() -> handler.accept(result, null));
                        } catch (Throwable t) {
                            handlers.add(() -> handler.accept(null, t));
                        }
                    });
        }

        @Override
        public void assignSplit(JdbcSourceSplit split, int subtask) {
            assignments.add(Map.entry(subtask, split));
        }

        @Override
        public void signalNoMoreSplits(int subtask) {
            // Flink fails the job for a reader that isn't registered.
            assertThat(readers).containsKey(subtask);
            ended.add(subtask);
        }
    }

    /** Remembers the connection providers it was started with. */
    private static final class ProviderSplitter extends UserSplitter {

        private static final List<JdbcConnectionProvider> PROVIDERS = new ArrayList<>();

        private ProviderSplitter() {
            super(RANGES.length, false);
        }

        @Override
        public void start(JdbcConnectionProvider connectionProvider) {
            PROVIDERS.add(connectionProvider);
        }
    }

    /** What a user could have written against the 4.1.0 interface. */
    private static class UserSplitter implements SplitterEnumerator {

        private final int splitsPerListing;
        private final boolean keepsPosition;
        private int position;

        private UserSplitter(int splitsPerListing, boolean keepsPosition) {
            this.splitsPerListing = splitsPerListing;
            this.keepsPosition = keepsPosition;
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
            return position == RANGES.length;
        }

        @Override
        public List<JdbcSourceSplit> enumerateSplits() {
            final List<JdbcSourceSplit> splits = new ArrayList<>();
            for (int i = 0; i < splitsPerListing && !isAllSplitsFinished(); i++) {
                // The interface doesn't say that ids have to be unique across listings or restores.
                splits.add(
                        new JdbcSourceSplit(
                                "user-" + i, SQL, RANGES[position++], new CheckpointedOffset()));
            }
            return splits;
        }

        @Override
        public List<String> lineageQueries() {
            return Collections.singletonList(SQL);
        }

        @Override
        public Serializable serializableState() {
            return keepsPosition ? position : null;
        }

        @Override
        public SplitterEnumerator restoreState(Serializable state) {
            if (keepsPosition) {
                position = (Integer) state;
            }
            return this;
        }
    }
}
