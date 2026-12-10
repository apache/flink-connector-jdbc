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

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.connector.jdbc.core.datastream.source.split.JdbcSourceSplit;
import org.apache.flink.connector.jdbc.datasource.connections.JdbcConnectionProvider;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.Serializable;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Base class for {@link SplitterEnumerator} implementations that must open a real database
 * connection at job runtime to discover their splits (e.g. by executing a user-provided query), as
 * opposed to computing splits purely from static configuration.
 *
 * <p>Split discovery is deliberately deferred to the first call of {@link #enumerateSplits()}
 * rather than performed in {@link #start(JdbcConnectionProvider)}: the enclosing {@code
 * JdbcSourceEnumerator} calls {@code start()} synchronously on the JobManager coordinator thread,
 * but invokes {@code enumerateSplits()} through Flink's own {@code
 * SplitEnumeratorContext#callAsync}, which already runs off that thread. Deferring the actual I/O
 * this way avoids blocking job startup and avoids having to manage any dedicated thread of our own.
 *
 * <p>The enclosing {@code JdbcSourceEnumerator} keeps at most one discovery in flight. It marks
 * discovery complete on the coordinator only after integrating the result, so a checkpoint before
 * that callback rediscovers the splits on restore. A lock prevents duplicate discovery calls.
 */
@Internal
public abstract class AbstractDynamicSplitterEnumerator implements SplitterEnumerator {

    private transient JdbcConnectionProvider connectionProvider;

    // Object is not serializable, so the lock is recreated after deserialization.
    private transient Object discoveryLock = new Object();

    private transient volatile boolean discoveryPerformed;

    private volatile boolean finished = false;

    // restoreState() precedes start() when restarting from a checkpoint.
    private transient boolean restoredFromCheckpoint;

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.BOUNDED;
    }

    @Override
    public void start(JdbcConnectionProvider connectionProvider) {
        // Intentionally no I/O here - see class javadoc.
        this.connectionProvider = connectionProvider;
        discoveryPerformed = false;
        if (!restoredFromCheckpoint) {
            finished = false;
        }
        restoredFromCheckpoint = false;
    }

    @Override
    public List<JdbcSourceSplit> enumerateSplits() {
        if (finished) {
            return Collections.emptyList();
        }
        synchronized (discoveryLock) {
            if (finished || discoveryPerformed) {
                return Collections.emptyList();
            }
            try {
                Connection connection = connectionProvider.getOrEstablishConnection();
                List<JdbcSourceSplit> splits = new ArrayList<>(discoverSplits(connection));
                discoveryPerformed = true;
                return splits;
            } catch (Exception e) {
                throw new SplitDiscoveryException(
                        "Failed to discover splits for " + describeSource(), e);
            }
        }
    }

    @Override
    public Serializable onSplitsIntegrated(@Nullable Serializable enumeratedState) {
        finished = true;
        return Boolean.TRUE;
    }

    /**
     * Discover the full set of splits using the given, already-established connection. Called at
     * most once successfully per start.
     */
    protected abstract List<JdbcSourceSplit> discoverSplits(Connection connection) throws Exception;

    /** Short human-readable description of what this enumerator discovers splits for. */
    protected abstract String describeSource();

    @Override
    public boolean isAllSplitsFinished() {
        return finished;
    }

    @Override
    public void close() {
        if (connectionProvider != null) {
            connectionProvider.closeConnection();
        }
    }

    @Override
    public List<String> lineageQueries() {
        return Collections.singletonList(describeSource());
    }

    @Override
    public Serializable serializableState() {
        return finished;
    }

    @Override
    public SplitterEnumerator restoreState(Serializable state) {
        this.finished = Boolean.TRUE.equals(state);
        this.restoredFromCheckpoint = true;
        return this;
    }

    private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
        in.defaultReadObject();
        discoveryLock = new Object();
    }

    /** Signals a failure while discovering splits from a database. */
    public static final class SplitDiscoveryException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public SplitDiscoveryException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
