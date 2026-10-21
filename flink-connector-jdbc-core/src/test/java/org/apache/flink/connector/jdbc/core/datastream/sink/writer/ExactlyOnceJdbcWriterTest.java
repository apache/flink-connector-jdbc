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

import org.apache.flink.api.common.JobID;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.jdbc.JdbcExactlyOnceOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.core.datastream.sink.committer.JdbcCommitable;
import org.apache.flink.connector.jdbc.core.datastream.sink.committer.JdbcCommitableSerializer;
import org.apache.flink.connector.jdbc.core.datastream.sink.committer.JdbcCommitter;
import org.apache.flink.connector.jdbc.core.datastream.sink.committer.TestingCommitRequest;
import org.apache.flink.connector.jdbc.datasource.connections.JdbcConnectionProvider;
import org.apache.flink.connector.jdbc.datasource.connections.xa.SimpleXaConnectionProvider;
import org.apache.flink.connector.jdbc.datasource.connections.xa.XaConnectionProvider;
import org.apache.flink.connector.jdbc.datasource.transactions.xa.XaTransaction;
import org.apache.flink.connector.jdbc.datasource.transactions.xa.domain.TransactionId;
import org.apache.flink.connector.jdbc.testutils.tables.templates.BooksTable;
import org.apache.flink.testutils.logging.LoggerAuditingExtension;
import org.apache.flink.util.FlinkRuntimeException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.slf4j.event.Level;

import javax.transaction.xa.Xid;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.OptionalLong;

import static org.apache.flink.core.testutils.CommonTestUtils.waitUtil;
import static org.apache.flink.util.function.FunctionUtils.uncheckedSupplier;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Smoke tests for the {@link JdbcWriter} with ExactlyOnce semantics and the underlying classes. */
class ExactlyOnceJdbcWriterTest extends BaseJdbcWriterTest {

    @RegisterExtension
    final LoggerAuditingExtension writerLog =
            new LoggerAuditingExtension(JdbcWriter.class, Level.WARN);

    @RegisterExtension
    final LoggerAuditingExtension transactionLog =
            new LoggerAuditingExtension(XaTransaction.class, Level.WARN);

    private JdbcExactlyOnceOptions exactlyOnceOptions = JdbcExactlyOnceOptions.defaults();

    @Override
    protected JdbcExecutionOptions getExecutionOptions() {
        return JdbcExecutionOptions.builder().withMaxRetries(0).build();
    }

    @Override
    protected JdbcExactlyOnceOptions getExactlyOnceOptions() {
        return exactlyOnceOptions;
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

    /** A failed test can leave a prepared transaction behind, which holds its locks. */
    @AfterEach
    void rollbackPreparedTransactions() throws Exception {
        sinkWriter.close();
        try (SimpleXaConnectionProvider xa = newXaConnectionProvider()) {
            xa.open();
            for (Xid xid : xa.recover()) {
                xa.rollback(xid);
            }
        }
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

        JdbcCommitable committable = checkPreCommitWithSnapshot(1L, true);
        sinkWriter.close();

        // the transaction waits for the committer
        assertThat(recover()).contains(committable.getXid());

        commit(committable);

        assertThat(recover()).isEmpty();
        assertThat(TEST_TABLE.selectAllTable(getMetadata())).isEqualTo(BOOKS);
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
        JdbcCommitable committable2 = checkPreCommitWithSnapshot(2L, true);

        // add more books
        for (BooksTable.BookEntry book : booksHalf2) {
            sinkWriter.write(book, writerContext);
        }
        JdbcCommitable committable3 = checkPreCommitWithSnapshot(3L, true);

        // empty transaction
        checkPreCommitWithSnapshot(4L, false);
        sinkWriter.close();

        // the transactions wait for the committer
        assertThat(recover()).contains(committable2.getXid(), committable3.getXid());

        commit(committable2);
        commit(committable3);

        assertThat(recover()).isEmpty();
        assertThat(TEST_TABLE.selectAllTable(getMetadata())).isEqualTo(BOOKS);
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

    private boolean timedFlushFailed() throws Exception {
        try {
            sinkWriter.flush(false);
            return false;
        } catch (RuntimeException e) {
            return true;
        }
    }

    /** The task never gets a writer that failed to start, so it can't close it. */
    @Test
    void testCloseConnectionWhenStartFails() {
        SimpleXaConnectionProvider delegate = newXaConnectionProvider();
        XaConnectionProvider failingRecover =
                (XaConnectionProvider)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {XaConnectionProvider.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("recover")) {
                                        throw new FlinkRuntimeException("XA_RECOVER_ADMIN missing");
                                    }
                                    try {
                                        return method.invoke(delegate, args);
                                    } catch (InvocationTargetException e) {
                                        throw e.getCause();
                                    }
                                });

        assertThatThrownBy(() -> createWriter(failingRecover, getExecutionOptions()))
                .hasStackTraceContaining("XA_RECOVER_ADMIN missing");
        assertThat(delegate.isOpen()).isFalse();
    }

    @Test
    void testCloseConnectionWhenStatementDoesNotPrepare() throws Exception {
        // the writer of init() has the same xid active
        sinkWriter.close();
        SimpleXaConnectionProvider connectionProvider = newXaConnectionProvider();

        assertThatThrownBy(
                        () ->
                                createWriter(
                                        connectionProvider,
                                        getExecutionOptions(),
                                        "INSERT INTO NO_SUCH_TABLE (id) VALUES (?)"))
                .isInstanceOf(IOException.class)
                .hasMessage("unable to open JDBC writer");
        assertThat(connectionProvider.isOpen()).isFalse();
    }

    /**
     * After a downscale a writer restores the states of several writers. The transactions they
     * prepared before the restored checkpoint belong to the committer.
     */
    @Test
    void testRestoreFromSeveralStates() throws Exception {
        sinkWriter.close();
        JobID jobId = new JobID();
        List<JdbcCommitable> committables = new ArrayList<>();
        List<JdbcWriterState> states = new ArrayList<>();
        for (int subtask = 0; subtask < 2; subtask++) {
            JdbcWriter<BooksTable.BookEntry> writer =
                    createWriter(jobId, subtask, 2, OptionalLong.empty(), Collections.emptyList());
            writer.write(BOOKS.get(subtask), writerContext);
            writer.flush(false);
            committables.addAll(writer.prepareCommit());
            states.addAll(writer.snapshotState(1L));
            writer.close();
        }

        sinkWriter = createWriter(jobId, 0, 1, OptionalLong.of(1L), states);
        sinkWriter.close();

        assertThat(recover())
                .containsExactlyInAnyOrder(
                        committables.get(0).getXid(), committables.get(1).getXid());
        commit(committables.get(0));
        commit(committables.get(1));
        assertThat(TEST_TABLE.selectAllTable(getMetadata())).isEqualTo(BOOKS.subList(0, 2));
    }

    /**
     * The restored checkpoint id reaches the transaction and the writer: the transaction that was
     * open is rolled back and its xid used again, and the next checkpoint must be a later one.
     */
    @Test
    void testRestoreContinuesFromTheRestoredCheckpoint() throws Exception {
        JobID jobId = initContext.getJobInfo().getJobId();
        assertThat(sinkWriter.prepareCommit()).isEmpty();
        List<JdbcWriterState> state = sinkWriter.snapshotState(1L);
        sinkWriter.write(BOOKS.get(0), writerContext);
        sinkWriter.flush(true);
        sinkWriter.close();

        sinkWriter = createWriter(jobId, 1, 4, OptionalLong.of(1L), state);
        assertThatThrownBy(() -> sinkWriter.snapshotState(1L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Expected 1 > 1");
        sinkWriter.write(BOOKS.get(1), writerContext);
        JdbcCommitable committable = checkPreCommitWithSnapshot(2L, true);
        sinkWriter.close();

        commit(committable);
        assertThat(TEST_TABLE.selectAllTable(getMetadata())).isEqualTo(BOOKS.subList(1, 2));
    }

    /** Before FLINK-41060 the writer kept its prepared transactions in its state. */
    @Test
    void testRestoreFromSeveralStatesWithPreparedTransactions() throws Exception {
        sinkWriter.close();
        JobID jobId = new JobID();
        List<JdbcWriterState> states = new ArrayList<>();
        for (int subtask = 0; subtask < 2; subtask++) {
            JdbcWriter<BooksTable.BookEntry> writer =
                    createWriter(jobId, subtask, 2, OptionalLong.empty(), Collections.emptyList());
            writer.write(BOOKS.get(subtask), writerContext);
            writer.flush(false);
            Xid xid = writer.prepareCommit().iterator().next().getXid();
            writer.close();
            states.add(
                    JdbcWriterState.of(
                            Collections.singletonList(
                                    TransactionId.restoreFromXid(
                                            xid.getFormatId(),
                                            xid.getGlobalTransactionId(),
                                            xid.getBranchQualifier())),
                            Collections.emptyList()));
        }

        sinkWriter = createWriter(jobId, 0, 1, OptionalLong.of(1L), states);
        sinkWriter.close();

        assertThat(recover()).isEmpty();
        assertThat(TEST_TABLE.selectAllTable(getMetadata())).isEqualTo(BOOKS.subList(0, 2));
    }

    /** A writer that finds nothing left behind has nothing to warn about. */
    @Test
    void testNoWarningWithoutLeftovers() throws Exception {
        sinkWriter.close();

        sinkWriter = createWriter(new JobID(), 0, 1, OptionalLong.empty(), Collections.emptyList());

        assertThat(writerLog.getMessages()).isEmpty();
        assertThat(transactionLog.getMessages()).isEmpty();
    }

    /**
     * A job without a prefix fails between checkpoint 1 and the commit of its transaction. A job
     * that starts without state under the same job id rolls it back, also with a new prefix. The
     * committer of the restored first job can't tell that from a transaction it committed before
     * the failure, so the record is lost.
     */
    @Test
    void testStartWithNewPrefixRollsBackTransactionOfSameJobId() throws Exception {
        sinkWriter.close();
        JobID jobId = new JobID();
        sinkWriter = createWriter(jobId, 0, 1, OptionalLong.empty(), Collections.emptyList());
        sinkWriter.write(BOOKS.get(0), writerContext);
        sinkWriter.flush(false);
        JdbcCommitable committable = sinkWriter.prepareCommit().iterator().next();
        List<JdbcWriterState> state = sinkWriter.snapshotState(1L);
        sinkWriter.close();
        assertThat(recover()).contains(committable.getXid());

        exactlyOnceOptions =
                JdbcExactlyOnceOptions.builder().withTransactionIdPrefix("books").build();
        sinkWriter = createWriter(jobId, 0, 1, OptionalLong.empty(), Collections.emptyList());
        sinkWriter.close();
        assertThat(recover()).isEmpty();

        exactlyOnceOptions = JdbcExactlyOnceOptions.defaults();
        sinkWriter = createWriter(jobId, 0, 1, OptionalLong.of(1L), state);
        sinkWriter.close();
        commit(committable, OptionalLong.of(1L));
        assertThat(TEST_TABLE.selectAllTable(getMetadata())).isEmpty();
    }

    private void commit(JdbcCommitable committable) throws Exception {
        commit(committable, OptionalLong.empty());
    }

    /** Commits the committable the way the committer gets it when it is not chained. */
    private void commit(JdbcCommitable committable, OptionalLong restoredCheckpointId)
            throws Exception {
        JdbcCommitableSerializer serializer = new JdbcCommitableSerializer();
        TestingCommitRequest request =
                new TestingCommitRequest(
                        serializer.deserialize(
                                serializer.getVersion(), serializer.serialize(committable)));
        try (JdbcCommitter committer =
                new JdbcCommitter(
                        getDeliveryGuarantee(),
                        newXaConnectionProvider(),
                        getExactlyOnceOptions(),
                        restoredCheckpointId,
                        false)) {
            committer.commit(Collections.singletonList(request));
        }
        assertThat(request.getFailure()).isNull();
    }

    private Collection<Xid> recover() throws Exception {
        try (SimpleXaConnectionProvider xa = newXaConnectionProvider()) {
            xa.open();
            return xa.recover();
        }
    }

    private SimpleXaConnectionProvider newXaConnectionProvider() {
        return SimpleXaConnectionProvider.from(getMetadata().buildXaDataSource());
    }

    protected JdbcCommitable checkPreCommitWithSnapshot(long checkpointId, boolean hasCommit)
            throws Exception {
        sinkWriter.flush(false);
        Collection<JdbcCommitable> commitables = sinkWriter.prepareCommit();
        JdbcCommitable commitable = null;
        if (hasCommit) {
            assertThat(commitables.size()).isEqualTo(1);
            commitable = commitables.iterator().next();
            checkCommitable(commitable, withBranch(checkpointId - 1));
        } else {
            assertThat(commitables.size()).isEqualTo(0);
        }

        List<JdbcWriterState> snapshot = sinkWriter.snapshotState(checkpointId);
        assertThat(snapshot).hasSize(1);
        checkSnapshot(
                snapshot.get(0),
                Collections.emptyList(),
                Collections.singletonList(withBranch(checkpointId)));
        return commitable;
    }
}
