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

package org.apache.flink.connector.jdbc.datasource.transactions.xa;

import org.apache.flink.annotation.Internal;
import org.apache.flink.connector.jdbc.JdbcExactlyOnceOptions;
import org.apache.flink.connector.jdbc.core.datastream.sink.writer.JdbcWriterState;
import org.apache.flink.connector.jdbc.datasource.connections.xa.XaConnectionProvider;
import org.apache.flink.connector.jdbc.datasource.transactions.xa.domain.TransactionId;
import org.apache.flink.connector.jdbc.datasource.transactions.xa.exceptions.EmptyTransactionXaException;
import org.apache.flink.connector.jdbc.datasource.transactions.xa.exceptions.TransientXaException;
import org.apache.flink.connector.jdbc.datasource.transactions.xa.exceptions.XaError;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.transaction.xa.XAException;
import javax.transaction.xa.Xid;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Deque;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Optional;

/** Class that manages all relevant XA operations. */
@Internal
public class XaTransaction implements Serializable, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(XaTransaction.class);

    private final XaConnectionProvider xaConnectionProvider;
    private final JdbcExactlyOnceOptions exactlyOnceOptions;

    // prepared xids from a restored writer state of 4.1, committed on open
    private transient List<TransactionId> preparedXids = new ArrayList<>();
    // hanging XIDs - used for cleanup
    // it's a list to support retries and scaling down
    // possible transaction states: active, idle, prepared
    // last element is the current xid
    private transient Deque<TransactionId> hangingXids = new LinkedList<>();
    // restored hanging xids that another writer with the same prefix owns
    private transient List<TransactionId> hangingXidsOfOtherWriters = new ArrayList<>();
    private transient TransactionId currentTid;

    private final TransactionId baseTransaction;

    public XaTransaction(
            JdbcExactlyOnceOptions exactlyOnceOptions,
            TransactionId transactionId,
            XaConnectionProvider xaFacade) {
        this.xaConnectionProvider = xaFacade;
        this.exactlyOnceOptions = exactlyOnceOptions;
        this.baseTransaction = transactionId;
    }

    public XaConnectionProvider getConnectionProvider() {
        return xaConnectionProvider;
    }

    public JdbcWriterState getState() {
        return JdbcWriterState.of(preparedXids, hangingXids);
    }

    public void open(JdbcWriterState state) throws IOException {
        try {
            xaConnectionProvider.open();
            recoverState(state);
            XaTransactionResult<TransactionId> rolledBack = failOrRollback(hangingXids);
            // at another parallelism nothing else rolls them back, and they keep their locks
            rolledBack.throwIfAnyFailed("roll back");
            if (rolledBack.getTransientFailure().isPresent()) {
                throw new FlinkRuntimeException(
                        String.format(
                                "unable to roll back the transactions of a failed attempt: %s",
                                rolledBack.getForRetry()),
                        rolledBack.getTransientFailure().get());
            }
            hangingXids = new LinkedList<>();
            commitPreparedXids();
        } catch (Exception e) {
            ExceptionUtils.rethrowIOException(e);
        }
    }

    @Override
    public void close() throws Exception {
        if (currentTid != null && xaConnectionProvider.isOpen()) {
            try {
                LOG.debug(
                        "remove current transaction before closing, xid={}",
                        currentTid.getXidValue());
                xaConnectionProvider.failAndRollback(currentTid);
            } catch (Exception e) {
                LOG.warn(
                        "unable to fail/rollback current transaction, xid={}",
                        currentTid.getXidValue(),
                        e);
            }
        }
        xaConnectionProvider.close();
        currentTid = null;
        hangingXids = null;
        hangingXidsOfOtherWriters = null;
        preparedXids = null;
    }

    /**
     * Keeps the hanging transactions that this writer owns, see {@link #owns}, which {@link #open}
     * rolls back without listing the prepared transactions, and those that another writer owns
     * under the same prefix, for {@link #rollbackPreparedTxs}. The others may belong to a job that
     * still runs and is about to commit them, for example the job that took the savepoint this one
     * restores.
     */
    public void recoverState(JdbcWriterState state) {
        hangingXids = new LinkedList<>();
        hangingXidsOfOtherWriters = new ArrayList<>();
        for (TransactionId hanging : state.getHanging()) {
            if (owns(hanging, true)) {
                hangingXids.add(hanging);
            } else if (hasOwnPrefix(hanging)) {
                hangingXidsOfOtherWriters.add(hanging);
            } else {
                LOG.info(
                        "leaving a restored transaction of another job or prefix, xid={}",
                        hanging.getXidValue());
            }
        }
        preparedXids = new ArrayList<>(state.getPrepared());
        LOG.info(
                "initialized state: prepared xids: {}, hanging xids: {}",
                preparedXids.size(),
                hangingXids.size());
    }

    public void checkState() {
        Preconditions.checkState(currentTid != null, "current xid must not be null");
        Preconditions.checkState(
                !hangingXids.isEmpty() && hangingXids.peekLast().equals(currentTid),
                "inconsistent internal state");
    }

    /**
     * Rolls back the prepared transactions left behind from the given checkpoint on. Their records
     * are replayed, and the committer only commits transactions of earlier checkpoints. It fails if
     * it can't list them. A restored transaction of another writer is only rolled back here if it
     * was never prepared, as its owner can't list it then.
     */
    public void rollbackPreparedTxs(long checkpointId) {
        Collection<Xid> recovered;
        try {
            recovered = xaConnectionProvider.recover();
        } catch (Exception e) {
            // a leftover would keep its locks for good, even after a transient failure, as restores
            // from a later checkpoint start past it
            throw new FlinkRuntimeException(
                    String.format(
                            "unable to list the prepared transactions to roll back those left"
                                    + " behind from checkpoint %d on (on MySQL, grant"
                                    + " XA_RECOVER_ADMIN)",
                            checkpointId),
                    e);
        }
        List<TransactionId> leftAlone = new ArrayList<>();
        for (Xid xid : recovered) {
            Optional<TransactionId> transactionId = parse(xid);
            if (!transactionId.isPresent()) {
                continue;
            }
            if (!owns(transactionId.get(), false)) {
                if (isOfOtherJobWithoutPrefix(transactionId.get())
                        && transactionId.get().getCheckpointId() >= checkpointId) {
                    leftAlone.add(transactionId.get());
                }
            } else if (transactionId.get().getCheckpointId() >= checkpointId) {
                LOG.info("rolling back a leftover transaction, xid={}", xid);
                rollback(xid);
            }
        }
        for (TransactionId hanging : hangingXidsOfOtherWriters) {
            if (!contains(recovered, hanging)) {
                xaConnectionProvider.failAndRollback(hanging);
            }
        }
        if (!leftAlone.isEmpty() && baseTransaction.getSubtaskId() == 0) {
            LOG.warn(
                    "left {} prepared transactions alone that have no transaction id prefix and are"
                            + " of another job or parallelism, as their job or sink may still use"
                            + " them. If not, they keep their locks until they are rolled back by"
                            + " hand.{} {}",
                    leftAlone.size(),
                    baseTransaction.getPrefixBytes() == null
                            ? " Set a prefix with"
                                    + " JdbcExactlyOnceOptions.builder().withTransactionIdPrefix(\"my-sink\")"
                                    + " to roll back those of earlier jobs."
                            : "",
                    leftAlone);
        }
    }

    private void rollback(Xid xid) {
        try {
            xaConnectionProvider.rollback(xid);
        } catch (RuntimeException e) {
            if (isHeuristic(e)) {
                // not listed anymore either, but it may have been committed
                throw e;
            }
            boolean prepared;
            try {
                prepared = isPrepared(xid);
            } catch (RuntimeException listingFailure) {
                e.addSuppressed(listingFailure);
                throw e;
            }
            if (prepared) {
                throw e;
            }
            LOG.info("leftover transaction is gone already, xid={}", xid);
        }
    }

    private static boolean isHeuristic(RuntimeException e) {
        return ExceptionUtils.findThrowable(e, XAException.class)
                .filter(xa -> XaError.isHeurErrorCode(xa.errorCode))
                .isPresent();
    }

    private static Optional<TransactionId> parse(Xid xid) {
        try {
            return Optional.of(
                    TransactionId.createFromXid(
                            xid.getFormatId(),
                            xid.getGlobalTransactionId(),
                            xid.getBranchQualifier()));
        } catch (IOException e) {
            // not written by this sink
            return Optional.empty();
        }
    }

    /**
     * Whether this writer rolls back the given transaction that a failed attempt or an earlier job
     * left behind. A transaction id names the job, the subtask and the parallelism, and the prefix
     * if there is one.
     *
     * <p>Transactions under a prefix belong to the writers with that prefix, each to the one whose
     * subtask index is its own modulo the parallelism. So each has a single owner, also those of
     * earlier jobs and of another parallelism, as long as all writers can list them.
     *
     * <p>Transactions without a prefix belong to the writers of their job, with or without a
     * prefix, so a job that adds one still rolls back what its failed attempt left behind. Those of
     * another job may belong to a job that still runs. A restored hanging transaction belongs to
     * the writer that restores it, as each restored state goes to a single writer. A listed one
     * only to the writer of its subtask and parallelism: another exactly-once sink of the job may
     * write at another parallelism, and in BATCH the other writers may have prepared theirs for the
     * committer already.
     */
    private boolean owns(TransactionId transactionId, boolean restoredHanging) {
        if (transactionId.getPrefixBytes() != null) {
            return hasOwnPrefix(transactionId)
                    && transactionId.getSubtaskId() % baseTransaction.getNumberOfSubtasks()
                            == baseTransaction.getSubtaskId();
        }
        return Arrays.equals(transactionId.getJobId(), baseTransaction.getJobId())
                && (restoredHanging
                        || (transactionId.getSubtaskId() == baseTransaction.getSubtaskId()
                                && transactionId.getNumberOfSubtasks()
                                        == baseTransaction.getNumberOfSubtasks()));
    }

    private boolean hasOwnPrefix(TransactionId transactionId) {
        return transactionId.getPrefixBytes() != null
                && Arrays.equals(transactionId.getPrefixBytes(), baseTransaction.getPrefixBytes());
    }

    /** A leftover that nothing rolls back if its job is gone. */
    private boolean isOfOtherJobWithoutPrefix(TransactionId transactionId) {
        return transactionId.getPrefixBytes() == null
                && (!Arrays.equals(transactionId.getJobId(), baseTransaction.getJobId())
                        || transactionId.getNumberOfSubtasks()
                                != baseTransaction.getNumberOfSubtasks());
    }

    private boolean isPrepared(Xid xid) {
        return contains(xaConnectionProvider.recover(), xid);
    }

    private static boolean contains(Collection<Xid> xids, Xid xid) {
        return xids.stream()
                .anyMatch(
                        recovered ->
                                recovered.getFormatId() == xid.getFormatId()
                                        && Arrays.equals(
                                                recovered.getGlobalTransactionId(),
                                                xid.getGlobalTransactionId())
                                        && Arrays.equals(
                                                recovered.getBranchQualifier(),
                                                xid.getBranchQualifier()));
    }

    /**
     * @param checkpointId to associate with the new transaction.
     */
    public void createTx(long checkpointId) throws IOException {
        try {
            Preconditions.checkState(currentTid == null, "currentXid not null");
            currentTid = baseTransaction.withBranch(checkpointId);
            hangingXids.offerLast(currentTid);
            xaConnectionProvider.start(currentTid);
        } catch (Exception e) {
            ExceptionUtils.rethrowIOException(e);
        }
    }

    /**
     * Ends and prepares the current transaction. The caller is responsible for committing it.
     *
     * @return the xid of the prepared transaction, empty if it had nothing to commit
     */
    public Optional<TransactionId> prepareTx() throws IOException {
        checkState();
        hangingXids.pollLast();
        TransactionId prepared = null;
        try {
            xaConnectionProvider.endAndPrepare(currentTid);
            prepared = currentTid;
        } catch (EmptyTransactionXaException e) {
            LOG.info(
                    "empty XA transaction (skip), xid: {}, checkpoint {}",
                    currentTid.getXidValue(),
                    currentTid.getCheckpointId());
        } catch (Exception e) {
            ExceptionUtils.rethrowIOException(e);
        }
        currentTid = null;
        return Optional.ofNullable(prepared);
    }

    /**
     * Commits the prepared transactions of a restored writer state of 4.1, whose writer committed
     * at the barrier. They belong to completed checkpoints. One that fails to commit keeps its
     * locks, and nothing retries it before the next restore, so the writer fails instead.
     */
    private void commitPreparedXids() {
        XaTransactionResult<TransactionId> committed =
                commit(
                        new ArrayList<>(preparedXids),
                        exactlyOnceOptions.isAllowOutOfOrderCommits());
        committed.throwIfAnyFailed("commit");
        if (committed.getTransientFailure().isPresent()) {
            throw new FlinkRuntimeException(
                    String.format(
                            "unable to commit the transactions of the restored state: %s",
                            committed.getForRetry()),
                    committed.getTransientFailure().get());
        }
        preparedXids = new ArrayList<>();
    }

    private XaTransactionResult<TransactionId> commit(
            List<TransactionId> xids, boolean allowOutOfOrderCommits) {
        XaTransactionResult<TransactionId> result = new XaTransactionResult<>();
        LOG.debug("commit {} transactions", xids.size());
        for (Iterator<TransactionId> i = xids.iterator();
                i.hasNext() && (result.hasNoFailures() || allowOutOfOrderCommits); ) {
            TransactionId x = i.next();
            i.remove();
            try {
                xaConnectionProvider.commit(x, x.getRestored());
                result.succeeded(x);
            } catch (TransientXaException e) {
                result.failedTransiently(x, e);
            } catch (Exception e) {
                result.failed(x, e);
            }
        }
        result.getForRetry().addAll(xids);
        return result;
    }

    private XaTransactionResult<TransactionId> failOrRollback(Collection<TransactionId> xids) {
        XaTransactionResult<TransactionId> result = new XaTransactionResult<>();
        if (xids.isEmpty()) {
            return result;
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("rolling back {} transactions: {}", xids.size(), xids);
        }
        for (TransactionId x : xids) {
            try {
                xaConnectionProvider.failAndRollback(x);
                result.succeeded(x);
            } catch (TransientXaException e) {
                LOG.info("unable to fail/rollback transaction, xid={}: {}", x, e.getMessage());
                result.failedTransiently(x, e);
            } catch (Exception e) {
                LOG.warn("unable to fail/rollback transaction, xid={}: {}", x, e.getMessage());
                result.failed(x, e);
            }
        }
        if (!result.getForRetry().isEmpty()) {
            LOG.info("failed to roll back {} transactions", result.getForRetry().size());
        }
        return result;
    }
}
