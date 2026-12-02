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

package org.apache.flink.connector.jdbc;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.connector.jdbc.datasource.transactions.xa.domain.TransactionId;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.StringUtils;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.Optional;

/**
 * JDBC exactly once sink options.
 *
 * <p><b>maxCommitAttempts</b> - maximum number of commit attempts to make per transaction; must be
 * > 0. The committer retries a transient failure right away, and Flink stops after {@code
 * sink.committer.retries} retries, so a transaction gets at most the smaller of maxCommitAttempts
 * and {@code sink.committer.retries} + 1 attempts.
 *
 * <p><b>allowOutOfOrderCommits</b> - deprecated; see {@link
 * JDBCExactlyOnceOptionsBuilder#withAllowOutOfOrderCommits(boolean)}. Default: false.
 *
 * <p><b>recoveredAndRollback</b> - whether to rollback prepared transactions known to XA RM on
 * startup (after committing <b>known</b> transactions, i.e. restored from state). Transactions of
 * checkpoints before the restored one belong to the committer.
 *
 * <p>NOTE that setting this parameter to true may:
 *
 * <ol>
 *   <li>interfere with other subtasks or applications (one subtask rolling back transactions
 *       prepared by the other one (and known to it))
 *   <li>block when using with some non-MVCC databases, if there are ended-not-prepared transactions
 * </ol>
 *
 * <p><b>transactionIdPrefix</b> - the prefix of the XA transaction ids of this sink; see {@link
 * JDBCExactlyOnceOptionsBuilder#withTransactionIdPrefix(String)}. Not set by default.
 */
@PublicEvolving
public class JdbcExactlyOnceOptions implements Serializable {

    private static final boolean DEFAULT_RECOVERED_AND_ROLLBACK = true;
    private static final int DEFAULT_MAX_COMMIT_ATTEMPTS = 3;
    private static final boolean DEFAULT_ALLOW_OUT_OF_ORDER_COMMITS = false;
    public static final boolean DEFAULT_TRANSACTION_PER_CONNECTION = false;

    private final boolean discoverAndRollbackOnRecovery;
    private final int maxCommitAttempts;
    private final boolean allowOutOfOrderCommits;
    private final Integer timeoutSec;
    private final boolean transactionPerConnection;
    @Nullable private final String transactionIdPrefix;

    private JdbcExactlyOnceOptions(
            boolean discoverAndRollbackOnRecovery,
            int maxCommitAttempts,
            boolean allowOutOfOrderCommits,
            Optional<Integer> timeoutSec,
            boolean transactionPerConnection,
            @Nullable String transactionIdPrefix) {
        this.discoverAndRollbackOnRecovery = discoverAndRollbackOnRecovery;
        this.maxCommitAttempts = maxCommitAttempts;
        this.allowOutOfOrderCommits = allowOutOfOrderCommits;
        this.timeoutSec = timeoutSec.orElse(null);
        this.transactionPerConnection = transactionPerConnection;
        this.transactionIdPrefix = transactionIdPrefix;
        Preconditions.checkArgument(this.maxCommitAttempts > 0, "maxCommitAttempts should be > 0");
    }

    public static JdbcExactlyOnceOptions defaults() {
        return builder().build();
    }

    public boolean isDiscoverAndRollbackOnRecovery() {
        return discoverAndRollbackOnRecovery;
    }

    /**
     * @deprecated Only applies to the writer state of an earlier version, see {@link
     *     JDBCExactlyOnceOptionsBuilder#withAllowOutOfOrderCommits}.
     */
    @Deprecated
    public boolean isAllowOutOfOrderCommits() {
        return allowOutOfOrderCommits;
    }

    public int getMaxCommitAttempts() {
        return maxCommitAttempts;
    }

    public Integer getTimeoutSec() {
        return timeoutSec;
    }

    public boolean isTransactionPerConnection() {
        return transactionPerConnection;
    }

    public Optional<String> getTransactionIdPrefix() {
        return Optional.ofNullable(transactionIdPrefix);
    }

    public static JDBCExactlyOnceOptionsBuilder builder() {
        return new JDBCExactlyOnceOptionsBuilder();
    }

    /** JDBCExactlyOnceOptionsBuilder. */
    @PublicEvolving
    public static class JDBCExactlyOnceOptionsBuilder {
        private boolean recoveredAndRollback = DEFAULT_RECOVERED_AND_ROLLBACK;
        private int maxCommitAttempts = DEFAULT_MAX_COMMIT_ATTEMPTS;
        private boolean allowOutOfOrderCommits = DEFAULT_ALLOW_OUT_OF_ORDER_COMMITS;
        private Optional<Integer> timeoutSec = Optional.empty();
        private boolean transactionPerConnection = DEFAULT_TRANSACTION_PER_CONNECTION;
        @Nullable private String transactionIdPrefix;

        /**
         * Toggle discovery and rollback of prepared transactions upon recovery to prevent new
         * transactions from being blocked by the older ones. Each subtask rollbacks its own
         * transaction. This flag must be disabled when rescaling to prevent data loss.
         */
        public JDBCExactlyOnceOptionsBuilder withRecoveredAndRollback(
                boolean recoveredAndRollback) {
            this.recoveredAndRollback = recoveredAndRollback;
            return this;
        }

        /**
         * Set the number of attempt to commit a transaction (takes effect only if transient failure
         * happens).
         */
        public JDBCExactlyOnceOptionsBuilder withMaxCommitAttempts(int maxCommitAttempts) {
            this.maxCommitAttempts = maxCommitAttempts;
            return this;
        }

        /**
         * Set whether transactions may be committed out-of-order in case of retries and this option
         * is enabled.
         *
         * @deprecated The committer commits the transactions of each checkpoint in order, whatever
         *     this is set to. It only applies when a writer restores the state of a version before
         *     5.0 that kept transactions whose commit failed transiently: if true, the writer tries
         *     to commit all of them even after one of them fails again. This may lead to
         *     inconsistency.
         */
        @Deprecated
        public JDBCExactlyOnceOptionsBuilder withAllowOutOfOrderCommits(
                boolean allowOutOfOrderCommits) {
            this.allowOutOfOrderCommits = allowOutOfOrderCommits;
            return this;
        }

        /** Set transaction timeout in seconds (vendor-specific). */
        public JDBCExactlyOnceOptionsBuilder withTimeoutSec(Optional<Integer> timeoutSec) {
            this.timeoutSec = timeoutSec;
            return this;
        }

        /**
         * Set whether each XA transaction is started on a connection from a pool. The connection
         * goes back to the pool once its transaction is prepared, as the committer commits the
         * transaction on a connection of its own. The writer therefore uses one connection at a
         * time either way.
         *
         * <p>Disabled by default.
         */
        public JDBCExactlyOnceOptionsBuilder withTransactionPerConnection(
                boolean transactionPerConnection) {
            this.transactionPerConnection = transactionPerConnection;
            return this;
        }

        /**
         * Set the prefix of the XA transaction ids of this sink, at most 43 bytes in UTF-8. Keep it
         * the same across restarts of the job, and don't give it to another sink or job writing to
         * the same database at the same time.
         *
         * <p>With a prefix, a starting writer also rolls back the prepared transactions that
         * earlier jobs left behind under it, for example after a restore from a savepoint or a
         * retained checkpoint into a new job, or a restart at another parallelism. Without one,
         * those of another job id, and most of those of another parallelism, keep their locks until
         * they are rolled back by hand.
         *
         * <p>A job needs a new prefix if it runs at the same time as the previous job, or if it
         * doesn't restore the latest checkpoint or savepoint of the previous job and you may still
         * do so later. Otherwise it rolls back transactions that the previous job still has to
         * commit, and their records are lost without a failure when that job is restored.
         *
         * <p>If the previous job has no prefix, a new prefix is not enough, and the job needs
         * another job id. A writer also rolls back transactions without a prefix under its own job
         * id, whether or not it has a prefix itself.
         */
        public JDBCExactlyOnceOptionsBuilder withTransactionIdPrefix(String transactionIdPrefix) {
            Preconditions.checkArgument(
                    !StringUtils.isNullOrWhitespaceOnly(transactionIdPrefix),
                    "transactionIdPrefix must not be null or blank");
            Preconditions.checkArgument(
                    transactionIdPrefix.getBytes(StandardCharsets.UTF_8).length
                            <= TransactionId.MAX_PREFIX_BYTES,
                    "transactionIdPrefix must be at most %s bytes in UTF-8",
                    TransactionId.MAX_PREFIX_BYTES);
            this.transactionIdPrefix = transactionIdPrefix;
            return this;
        }

        public JdbcExactlyOnceOptions build() {
            return new JdbcExactlyOnceOptions(
                    recoveredAndRollback,
                    maxCommitAttempts,
                    allowOutOfOrderCommits,
                    timeoutSec,
                    transactionPerConnection,
                    transactionIdPrefix);
        }
    }
}
