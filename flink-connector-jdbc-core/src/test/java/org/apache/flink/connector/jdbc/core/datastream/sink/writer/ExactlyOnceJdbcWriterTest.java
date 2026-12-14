/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.connector.jdbc.core.datastream.sink.writer;

import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.jdbc.JdbcExactlyOnceOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.core.datastream.sink.committer.JdbcCommitable;
import org.apache.flink.connector.jdbc.datasource.connections.JdbcConnectionProvider;
import org.apache.flink.connector.jdbc.datasource.connections.xa.SimpleXaConnectionProvider;
import org.apache.flink.connector.jdbc.testutils.tables.templates.BooksTable;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.flink.core.testutils.CommonTestUtils.waitUtil;
import static org.apache.flink.util.function.FunctionUtils.uncheckedSupplier;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/** Smoke tests for the {@link JdbcWriter} with ExactlyOnce semantics and the underlying classes. */
class ExactlyOnceJdbcWriterTest extends BaseJdbcWriterTest {

    @Override
    protected JdbcExecutionOptions getExecutionOptions() {
        return JdbcExecutionOptions.builder().withMaxRetries(0).build();
    }

    @Override
    protected JdbcExactlyOnceOptions getExactlyOnceOptions() {
        return JdbcExactlyOnceOptions.defaults();
    }

    @Override
    protected DeliveryGuarantee getDeliveryGuarantee() {
        return DeliveryGuarantee.EXACTLY_ONCE;
    }

    @Override
    protected JdbcConnectionProvider getConnectionProvider() {
        return SimpleXaConnectionProvider.from(
                () -> getMetadata().buildXaDataSource(), getExactlyOnceOptions().getTimeoutSec());
    }

    @Test
    void testEmptyCheckpoint() throws Exception {
        checkPreCommitWithSnapshot(1L, false);
    }

    @Test
    void testCheckpoint() throws Exception {
        // add some books
        for (BooksTable.BookEntry book : BOOKS) {
            sinkWriter.write(book, writerContext);
        }

        checkPreCommitWithSnapshot(1L, true);

        assertThat(TEST_TABLE.selectAllTable(getMetadata().getConnection())).isEqualTo(BOOKS);
    }

    @Test
    void testMultipleCheckpoints() throws Exception {
        List<BooksTable.BookEntry> booksHalf1 = BOOKS.subList(0, BOOKS.size() / 2);
        List<BooksTable.BookEntry> booksHalf2 = BOOKS.subList(BOOKS.size() / 2, BOOKS.size());
        // check that all is empty
        checkPreCommitWithSnapshot(1L, false);

        // add some books
        for (BooksTable.BookEntry book : booksHalf1) {
            sinkWriter.write(book, writerContext);
        }
        checkPreCommitWithSnapshot(2L, true);

        assertThat(TEST_TABLE.selectAllTable(getMetadata().getConnection())).isEqualTo(booksHalf1);

        // add more books
        for (BooksTable.BookEntry book : booksHalf2) {
            sinkWriter.write(book, writerContext);
        }
        checkPreCommitWithSnapshot(3L, true);

        // empty transaction
        checkPreCommitWithSnapshot(4L, false);

        assertThat(TEST_TABLE.selectAllTable(getMetadata().getConnection())).isEqualTo(BOOKS);
    }

    /** Checkpoints can still come after the end of input, until the task finishes. */
    @Test
    void testCheckpointsAfterEndOfInput() throws Exception {
        for (BooksTable.BookEntry book : BOOKS) {
            sinkWriter.write(book, writerContext);
        }
        sinkWriter.flush(true);
        assertThat(sinkWriter.prepareCommit()).hasSize(1);

        sinkWriter.snapshotState(1L);
        assertThat(sinkWriter.snapshotState(2L).get(0).getHanging()).isEmpty();
    }

    @Test
    void testCloseAfterFailedTimedFlushClosesTheTransaction() throws Exception {
        SimpleXaConnectionProvider connectionProvider =
                (SimpleXaConnectionProvider) getConnectionProvider();
        sinkWriter.close();
        sinkWriter =
                createWriter(
                        connectionProvider,
                        JdbcExecutionOptions.builder()
                                .withBatchIntervalMs(10)
                                .withMaxRetries(0)
                                .build());
        // a null id fails the timed flush in the statement builder, before the database is reached
        sinkWriter.write(new BooksTable.BookEntry(null, "title", "author", 1D, 1), writerContext);

        waitUtil(
                uncheckedSupplier(this::timedFlushFailed),
                Duration.ofSeconds(30),
                "the timed flush did not fail");

        assertThatCode(sinkWriter::close).doesNotThrowAnyException();
        assertThat(connectionProvider.isOpen()).isFalse();
    }

    @Test
    void testCloseWithBatchIntervalStopsFlushScheduler() throws Exception {
        SimpleXaConnectionProvider connectionProvider =
                (SimpleXaConnectionProvider) getConnectionProvider();
        sinkWriter.close();

        Set<Thread> existingThreads = liveFlushSchedulerThreads();
        sinkWriter =
                createWriter(
                        connectionProvider,
                        JdbcExecutionOptions.builder()
                                .withBatchIntervalMs(10)
                                .withMaxRetries(0)
                                .build());
        sinkWriter.write(BOOKS.get(0), writerContext);

        Set<Thread> createdThreads =
                liveFlushSchedulerThreads().stream()
                        .filter(t -> !existingThreads.contains(t))
                        .collect(Collectors.toSet());
        assertThat(createdThreads).hasSize(1);

        assertThatCode(sinkWriter::close).doesNotThrowAnyException();
        assertThat(connectionProvider.isOpen()).isFalse();
        waitUtil(
                () -> createdThreads.stream().noneMatch(Thread::isAlive),
                Duration.ofSeconds(10),
                "the flush scheduler thread was not stopped");
        assertThat(TEST_TABLE.selectAllTable(getMetadata().getConnection())).isEmpty();
    }

    private static Set<Thread> liveFlushSchedulerThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(t -> t.isAlive() && t.getName().startsWith("jdbc-upsert-output-format"))
                .collect(Collectors.toSet());
    }

    private boolean timedFlushFailed() throws Exception {
        try {
            sinkWriter.flush(false);
            return false;
        } catch (RuntimeException e) {
            return true;
        }
    }

    protected void checkPreCommitWithSnapshot(long checkpointId, boolean hasCommit)
            throws Exception {
        sinkWriter.flush(false);
        Collection<JdbcCommitable> commitables = sinkWriter.prepareCommit();
        if (hasCommit) {
            assertThat(commitables.size()).isEqualTo(1);
            checkCommitable(commitables.iterator().next(), withBranch(checkpointId - 1));
        } else {
            assertThat(commitables.size()).isEqualTo(0);
        }

        List<JdbcWriterState> snapshot = sinkWriter.snapshotState(checkpointId);
        assertThat(snapshot).hasSize(1);
        checkSnapshot(
                snapshot.get(0),
                Collections.emptyList(),
                Collections.singletonList(withBranch(checkpointId)));
    }
}
