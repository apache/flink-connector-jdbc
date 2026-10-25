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

package org.apache.flink.connector.jdbc.core.datastream.sink;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.api.connector.sink2.CommitterInitContext;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SupportsCommitter;
import org.apache.flink.api.connector.sink2.SupportsWriterState;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.jdbc.JdbcExactlyOnceOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.core.datastream.sink.committer.JdbcCommitable;
import org.apache.flink.connector.jdbc.core.datastream.sink.committer.JdbcCommitableSerializer;
import org.apache.flink.connector.jdbc.core.datastream.sink.committer.JdbcCommitter;
import org.apache.flink.connector.jdbc.core.datastream.sink.writer.JdbcWriter;
import org.apache.flink.connector.jdbc.core.datastream.sink.writer.JdbcWriterState;
import org.apache.flink.connector.jdbc.core.datastream.sink.writer.JdbcWriterStateSerializer;
import org.apache.flink.connector.jdbc.datasource.connections.JdbcConnectionProvider;
import org.apache.flink.connector.jdbc.datasource.statements.JdbcQueryStatement;
import org.apache.flink.connector.jdbc.internal.JdbcOutputSerializer;
import org.apache.flink.connector.jdbc.lineage.LineageUtils;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.streaming.api.connector.sink2.CommittableMessage;
import org.apache.flink.streaming.api.connector.sink2.SupportsPreCommitTopology;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.lineage.LineageDataset;
import org.apache.flink.streaming.api.lineage.LineageVertex;
import org.apache.flink.streaming.api.lineage.LineageVertexProvider;

import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.Optional;

/**
 * Flink Sink to produce data into a jdbc database.
 *
 * @see JdbcSinkBuilder on how to construct a JdbcSink
 */
@PublicEvolving
public class JdbcSink<IN>
        implements LineageVertexProvider,
                Sink<IN>,
                SupportsWriterState<IN, JdbcWriterState>,
                SupportsCommitter<JdbcCommitable>,
                SupportsPreCommitTopology<JdbcCommitable, JdbcCommitable> {

    private final DeliveryGuarantee deliveryGuarantee;
    private final JdbcConnectionProvider connectionProvider;
    private final JdbcExecutionOptions executionOptions;
    private final JdbcExactlyOnceOptions exactlyOnceOptions;
    private final JdbcQueryStatement<IN> queryStatement;

    /** Set when the job is translated, see {@link #addPreCommitTopology}. */
    private boolean commitsAtEndOfInput;

    public JdbcSink(
            DeliveryGuarantee deliveryGuarantee,
            JdbcConnectionProvider connectionProvider,
            JdbcExecutionOptions executionOptions,
            JdbcExactlyOnceOptions exactlyOnceOptions,
            JdbcQueryStatement<IN> queryStatement) {
        this.deliveryGuarantee = deliveryGuarantee;
        this.connectionProvider = connectionProvider;
        this.executionOptions = executionOptions;
        this.exactlyOnceOptions = exactlyOnceOptions;
        this.queryStatement = queryStatement;
    }

    public static <IN> JdbcSinkBuilder<IN> builder() {
        return new JdbcSinkBuilder<>();
    }

    @Override
    @Internal
    public JdbcWriter<IN> createWriter(WriterInitContext context) throws IOException {
        return restoreWriter(context, Collections.emptyList());
    }

    @Override
    @Internal
    public Committer<JdbcCommitable> createCommitter(CommitterInitContext committerInitContext)
            throws IOException {
        return new JdbcCommitter(
                deliveryGuarantee,
                connectionProvider,
                exactlyOnceOptions,
                committerInitContext.getRestoredCheckpointId(),
                commitsAtEndOfInput && committerInitContext.getTaskInfo().getAttemptNumber() > 0);
    }

    @Override
    @Internal
    public SimpleVersionedSerializer<JdbcCommitable> getCommittableSerializer() {
        return new JdbcCommitableSerializer();
    }

    @Override
    @Internal
    public DataStream<CommittableMessage<JdbcCommitable>> addPreCommitTopology(
            DataStream<CommittableMessage<JdbcCommitable>> committables) {
        if (deliveryGuarantee != DeliveryGuarantee.EXACTLY_ONCE) {
            return committables;
        }
        // In BATCH mode the committer commits at the end of input. Flink resolves AUTOMATIC only
        // later, so a job in AUTOMATIC mode with checkpointing that runs as BATCH isn't detected,
        // and one without checkpointing that runs as STREAMING is treated as BATCH. A restart
        // there re-runs the writers, so only a transaction the database lost gets skipped.
        // getConfiguration() is @Internal, but nothing public has the runtime mode.
        StreamExecutionEnvironment env = committables.getExecutionEnvironment();
        RuntimeExecutionMode mode = env.getConfiguration().get(ExecutionOptions.RUNTIME_MODE);
        commitsAtEndOfInput =
                mode == RuntimeExecutionMode.BATCH
                        || (mode == RuntimeExecutionMode.AUTOMATIC
                                && !env.getCheckpointConfig().isCheckpointingEnabled());
        // A prepared transaction keeps its locks until it is committed, so a writer chained to the
        // committer could block on one and keep the committer from running. The map is chained to
        // the writer, so the writer keeps its generated operator id, the map takes the one the
        // committer had, and savepoints without a uid still restore; without auto-generated uids
        // the map can't get a uid and would fail the job.
        // global() keeps the summary and the committables of each writer on one committer subtask
        // at any parallelism.
        DataStream<CommittableMessage<JdbcCommitable>> forwarded = committables;
        if (committables.getExecutionEnvironment().getConfig().hasAutoGeneratedUIDsEnabled()) {
            forwarded =
                    committables
                            .map(new ForwardCommittable())
                            .returns(committables.getType())
                            .name("Pre-commit");
        }
        return forwarded.global();
    }

    @Override
    @Internal
    public SimpleVersionedSerializer<JdbcCommitable> getWriteResultSerializer() {
        return new JdbcCommitableSerializer();
    }

    @Override
    @Internal
    public JdbcWriter<IN> restoreWriter(
            WriterInitContext context, Collection<JdbcWriterState> recoveredState)
            throws IOException {
        JdbcOutputSerializer<IN> outputSerializer =
                JdbcOutputSerializer.of(
                        context.createInputSerializer(), context.isObjectReuseEnabled());
        return new JdbcWriter<>(
                this.connectionProvider,
                this.executionOptions,
                this.exactlyOnceOptions,
                this.queryStatement,
                outputSerializer,
                deliveryGuarantee,
                recoveredState,
                context);
    }

    @Override
    @Internal
    public SimpleVersionedSerializer<JdbcWriterState> getWriterStateSerializer() {
        return new JdbcWriterStateSerializer();
    }

    @Override
    public LineageVertex getLineageVertex() {
        Optional<String> nameOpt = LineageUtils.tableNameOf(queryStatement.query(), false);
        String namespace = LineageUtils.namespaceOf(connectionProvider);
        LineageDataset dataset =
                LineageUtils.datasetOf(nameOpt.orElse(""), namespace, Collections.emptyList());
        return LineageUtils.lineageVertexOf(Collections.singleton(dataset));
    }

    /** Passes a committable on unchanged. */
    private static final class ForwardCommittable
            implements MapFunction<
                    CommittableMessage<JdbcCommitable>, CommittableMessage<JdbcCommitable>> {

        private static final long serialVersionUID = 1L;

        @Override
        public CommittableMessage<JdbcCommitable> map(CommittableMessage<JdbcCommitable> message) {
            return message;
        }
    }
}
