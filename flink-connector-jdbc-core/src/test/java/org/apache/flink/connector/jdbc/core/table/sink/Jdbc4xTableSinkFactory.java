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

package org.apache.flink.connector.jdbc.core.table.sink;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.InputTypeConfigurable;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.connector.jdbc.core.table.JdbcDynamicTableFactory;
import org.apache.flink.connector.jdbc.internal.JdbcOutputFormat;
import org.apache.flink.connector.jdbc.internal.JdbcOutputSerializer;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.legacy.RichSinkFunction;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.sink.legacy.SinkFunctionProvider;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.FactoryUtil;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Set;

/**
 * The 4.x JDBC Table sink under the identifier {@code jdbc-4x}. It takes the options of {@code
 * jdbc} and returns a {@code SinkFunctionProvider}, so that the planner translates it the way it
 * translated the 4.x connector.
 *
 * <p>It needs Flink's legacy sink package; once that is removed, a committed savepoint has to
 * replace it.
 */
public class Jdbc4xTableSinkFactory implements DynamicTableSinkFactory {

    static final String IDENTIFIER = "jdbc-4x";

    private final JdbcDynamicTableFactory factory = new JdbcDynamicTableFactory();

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        String parallelism =
                context.getCatalogTable().getOptions().get(FactoryUtil.SINK_PARALLELISM.key());
        return new Jdbc4xTableSink(
                (JdbcDynamicTableSink) factory.createDynamicTableSink(context),
                parallelism == null ? null : Integer.valueOf(parallelism));
    }

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return factory.requiredOptions();
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return factory.optionalOptions();
    }

    private static class Jdbc4xTableSink implements DynamicTableSink {

        private final JdbcDynamicTableSink sink;
        @Nullable private final Integer parallelism;

        Jdbc4xTableSink(JdbcDynamicTableSink sink, @Nullable Integer parallelism) {
            this.sink = sink;
            this.parallelism = parallelism;
        }

        @Override
        public ChangelogMode getChangelogMode(ChangelogMode requestedMode) {
            return sink.getChangelogMode(requestedMode);
        }

        @Override
        @SuppressWarnings("deprecation")
        public SinkRuntimeProvider getSinkRuntimeProvider(Context context) {
            return SinkFunctionProvider.of(
                    new Jdbc4xSinkFunction(sink.outputFormatBuilder().build()), parallelism);
        }

        @Override
        public DynamicTableSink copy() {
            return new Jdbc4xTableSink((JdbcDynamicTableSink) sink.copy(), parallelism);
        }

        @Override
        public String asSummaryString() {
            return "JDBC:4.x";
        }
    }

    /** The 4.x {@code GenericJdbcSinkFunction}, without its lineage. */
    @SuppressWarnings("deprecation")
    static class Jdbc4xSinkFunction extends RichSinkFunction<RowData>
            implements CheckpointedFunction, InputTypeConfigurable {

        private final JdbcOutputFormat<RowData, ?, ?> outputFormat;
        private JdbcOutputSerializer<RowData> serializer;

        Jdbc4xSinkFunction(JdbcOutputFormat<RowData, ?, ?> outputFormat) {
            this.outputFormat = outputFormat;
        }

        @Override
        public void open(OpenContext openContext) throws Exception {
            super.open(openContext);
            serializer.withObjectReuseEnabled(getRuntimeContext().isObjectReuseEnabled());
            outputFormat.open(serializer);
        }

        @Override
        public void invoke(RowData value, Context context) throws IOException {
            outputFormat.writeRecord(value);
        }

        @Override
        public void initializeState(FunctionInitializationContext context) {}

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {
            outputFormat.flush();
        }

        /** On 4.x the format flushed when it was closed. */
        @Override
        public void finish() throws IOException {
            outputFormat.flush();
        }

        @Override
        public void close() {
            outputFormat.close();
        }

        @Override
        @SuppressWarnings("unchecked")
        public void setInputType(TypeInformation<?> type, ExecutionConfig executionConfig) {
            this.serializer =
                    JdbcOutputSerializer.of(
                            ((TypeInformation<RowData>) type)
                                    .createSerializer(executionConfig.getSerializerConfig()));
        }
    }
}
