---
title: JDBC
weight: 10
type: docs
aliases:
  - /dev/connectors/jdbc.html
---
<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# JDBC Connector

This connector provides a source that read data from a JDBC database and
provides a sink that writes data to a JDBC database.

Since version 4.0 the connector is no longer published as a single artifact. It is split into
`flink-connector-jdbc-core`, which contains the source and the sink, and one artifact per supported
database, which contains the dialect and the catalog for that database. Add the artifact for the
database you are connecting to (along with your JDBC driver); it pulls in
`flink-connector-jdbc-core` transitively. For example, for PostgreSQL:

{{< connector_artifact flink-connector-jdbc-postgres jdbc >}}

The available database artifacts are `flink-connector-jdbc-mysql`, `flink-connector-jdbc-oracle`,
`flink-connector-jdbc-postgres`, `flink-connector-jdbc-sqlserver`, `flink-connector-jdbc-cratedb`,
`flink-connector-jdbc-db2`, `flink-connector-jdbc-trino`, `flink-connector-jdbc-oceanbase` and
`flink-connector-jdbc-spanner`. The Derby dialect ships in `flink-connector-jdbc-core`.

The `JdbcSource` and `JdbcSink` themselves live in `flink-connector-jdbc-core` and work against any
JDBC driver, so a database artifact is only required for the Table/SQL API, where the dialect is used
to generate statements.

Note that the streaming connectors are currently __NOT__ part of the binary distribution.
See how to link with them for cluster execution [here]({{< ref "docs/dev/configuration/overview" >}}).
A driver dependency is also required to connect to a specified database.
Please consult your database documentation on how to add the corresponding driver.

## JDBC Source

### Usage

```java
JdbcSource<OUT> source = JdbcSource.<OUT>builder()
        // Required
        .setSplitter(...)
        .setResultExtractor(...)
        .setTypeInformation(...)
        .setDBUrl(...)
        .setDriverName(...)
        .setUsername(...)
        .setPassword(...)

        // Optional
        .setDeliveryGuarantee(...)
        .setConnectionCheckTimeoutSeconds(...)

        // The extended JDBC connection property passing
        .setConnectionProperty("key", "value")

        // other attributes
        .setSplitReaderFetchBatchSize(...)
        .setResultSetType(...)
        .setResultSetConcurrency(...)
        .setAutoCommit(...)
        .setResultSetFetchSize(...)
        .setConnectionProvider(...)
        .build();
```

`setSplitter` describes the query and how it is divided into splits, and is the only required way to
define what the source reads. The older `setSql` / `setJdbcParameterValuesProvider` pair is
deprecated in favour of it; see [Deprecated query API](#deprecated-query-api). Setting both a
splitter and a query fails at `build()` time.

### SplitterEnumerator

A `SplitterEnumerator` produces the `JdbcSourceSplit`s that the readers execute, and decides whether
the source is bounded or continuously unbounded.

#### PreparedSplitterEnumerator

`PreparedSplitterEnumerator` builds bounded splits from a query template. With no parameters the
query becomes a single split:

```java
PreparedSplitterEnumerator.of("select * from books");
```

To read in parallel, provide a parameterized query template (i.e. a valid
[JDBC prepared statement](https://docs.oracle.com/en/java/javase/11/docs/api/java.sql/java/sql/PreparedStatement.html))
together with the binding values. One split is generated per row of the parameter array:

```java
String query = "select * from books where author = ?";
Serializable[][] queryParameters = new String[2][1];
queryParameters[0] = new String[]{"Kumar"};
queryParameters[1] = new String[]{"Tan Ah Teck"};

PreparedSplitterEnumerator.of(query, queryParameters);
```

For a numeric range there are convenience overloads that generate the parameter pairs for you. The
template must take a lower and an upper bound, and the range is divided either into splits of a given
size or into a given number of splits:

```java
// splits of at most 1000 values each
PreparedSplitterEnumerator.of("select * from books where id between ? and ?", 1L, 10_000L, 1000L);

// exactly 10 splits
PreparedSplitterEnumerator.of("select * from books where id between ? and ?", 1L, 10_000L, 10);
```

Note that the two overloads differ only in whether the last argument is a `long` (batch size) or an
`int` (number of batches).

#### SlideTimingSplitterEnumerator

`SlideTimingSplitterEnumerator` generates splits continuously from a sliding window over a timestamp
column, which makes the source unbounded. The query template takes the window start and end:

```java
SlideTimingSplitterEnumerator.builder()
        .setSqlTemplate("select * from books where ts >= ? and ts < ?")
        .setStartMillis(startMillis)
        .setSlideSpanMillis(1000L)
        .setSlideStepMillis(1000L)
        .setSplitGenerateDelayMillis(100L)
        .build();
```

`setStartMillis` is the epoch timestamp, in milliseconds, at which the first window starts and must be
greater than 0. `setSplitGenerateDelayMillis` holds a window back for the given duration before it is
emitted as a split, which gives late-arriving rows time to land.

### Delivery guarantee

The JDBC source provides `at-least-once`/`at-most-once(default)`/`exactly-once` guarantee.
The `JdbcSource` supports `Delivery guarantee` semantic based on `Concur` of `ResultSet`.

**NOTE:** Here's a few disadvantage. It only makes sense for corresponding semantic
that the `ResultSet` corresponding to this SQL(`JdbcSourceSplit`)
remains unchanged in the whole lifecycle of `JdbcSourceSplit` processing.
Unfortunately, this condition is not met in most databases and data scenarios.
See [FLIP-239](https://cwiki.apache.org/confluence/pages/viewpage.action?pageId=217386271) for more details.

Using `DeliveryGuarantee.EXACTLY_ONCE` requires `setResultSetType(ResultSet.TYPE_SCROLL_INSENSITIVE)`;
with the default `ResultSet.TYPE_FORWARD_ONLY`, `build()` fails.

### ResultExtractor

An `Extractor` to extract a record from `ResultSet` executed by a sql.

```java
import org.apache.flink.connector.jdbc.core.datastream.source.reader.extractor.ResultExtractor;

import java.sql.ResultSet;
import java.sql.SQLException;

class Book {
    public Book(Long id, String title) {
        this.id = id;
        this.title = title;
    }

    final Long id;
    final String title;
};

ResultExtractor<Book> resultExtractor = new ResultExtractor<Book>() {
    @Override
    public Book extract(ResultSet resultSet) throws SQLException {
        return new Book(resultSet.getLong("id"), resultSet.getString("title"));
    }
};
```

### Full example

```java
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;

public class JdbcSourceExample {

    static class Book {
        public Book(Long id, String title) {
            this.id = id;
            this.title = title;
        }

        final Long id;
        final String title;
    };

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        JdbcSource<Book> jdbcSource =
                JdbcSource.<Book>builder()
                        .setTypeInformation(TypeInformation.of(Book.class))
                        .setSplitter(
                                PreparedSplitterEnumerator.of(
                                        "select * from books where id < ?",
                                        new Serializable[][] {{1001L}}))
                        .setDBUrl(...)
                        .setDriverName(...)
                        .setResultExtractor(resultSet ->
                            new Book(
                                resultSet.getLong("id"),
                                resultSet.getString("title")))
                        .build();
        env.fromSource(jdbcSource, WatermarkStrategy.noWatermarks(), "TestSource")
                .sinkTo(new DiscardingSink<>());
        env.execute();
    }
}
```

### Deprecated query API

Before `SplitterEnumerator` was introduced, the query was defined with `setSql` and the splits with a
`JdbcParameterValuesProvider`. Both methods are deprecated, as are `setContinuousUnBoundingSettings`
and `setOptionalSqlSplitEnumeratorState`, which are only read on this path. A bounded read maps
directly to a `PreparedSplitterEnumerator`:

```java
// deprecated
JdbcSource.<TestEntry>builder()
        .setSql("select * from testing_table where id >= ? and id <= ?")
        .setJdbcParameterValuesProvider(
                new JdbcGenericParameterValuesProvider(
                        new Serializable[][] {{1001, 1005}, {1006, 1010}}))
        ...

// current
JdbcSource.<TestEntry>builder()
        .setSplitter(
                PreparedSplitterEnumerator.of(
                        "select * from testing_table where id >= ? and id <= ?",
                        new Serializable[][] {{1001, 1005}, {1006, 1010}}))
        ...
```

On this deprecated path, continuous unbounded reads are configured with
`setContinuousUnBoundingSettings` and a `JdbcSlideTimingParameterProvider`, which must be set
together:

```java
// deprecated
JdbcSource.<TestEntry>builder()
        .setSql("select * from testing_table where ts >= ? and ts < ?")
        .setContinuousUnBoundingSettings(
                new ContinuousUnBoundingSettings(Duration.ofMillis(10L), Duration.ofSeconds(1L)))
        .setJdbcParameterValuesProvider(
                new JdbcSlideTimingParameterProvider(startMillis, 1000L, 1000L, 100L))
        .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
        .setResultSetType(ResultSet.TYPE_SCROLL_INSENSITIVE);
```

The closest replacement is [`SlideTimingSplitterEnumerator`](#slidetimingsplitterenumerator), but it
is not like-for-like: it has no initial discovery delay and no discovery interval. A window is emitted
as a split as soon as it has closed and `splitGenerateDelayMillis` has passed.
`setContinuousUnBoundingSettings` has no effect when a splitter is set.

## JDBC Sink

The JDBC sink is built with `JdbcSink.builder()`. It provides an at-least-once and an exactly-once
variant, selected by which `build` method you call. Effectively though, exactly-once can also be
achieved on the at-least-once path by crafting upsert SQL statements or idempotent SQL updates.

```java
JdbcSink<IN> sink = JdbcSink.<IN>builder()
        .withQueryStatement(sqlDmlStatement, jdbcStatementBuilder)   // mandatory
        .withExecutionOptions(jdbcExecutionOptions)                  // optional
        .buildAtLeastOnce(jdbcConnectionOptions);                    // mandatory
```

The sink is attached to a stream with `sinkTo`:

```java
stream.sinkTo(sink);
```

### SQL DML statement and JDBC statement builder

The sink builds one [JDBC prepared statement](https://docs.oracle.com/en/java/javase/11/docs/api/java.sql/java/sql/PreparedStatement.html) from a user-provider SQL string, e.g.:

```sql
INSERT INTO some_table field1, field2 values (?, ?)
```

It then repeatedly calls a user-provided function to update that prepared statement with each value of the stream, e.g.:

```
(preparedStatement, someRecord) -> { ... update here the preparedStatement with values from someRecord ... }
```

The two are passed together to `withQueryStatement`. Alternatively, pass a `JdbcQueryStatement`,
which bundles both in one class. Either way the query is fixed: the writer prepares it once, so it
cannot vary per record.

### JDBC execution options

The SQL DML statements are executed in batches, which can optionally be configured with the following instance:

```java
JdbcExecutionOptions.builder()
        .withBatchIntervalMs(200)             // optional: default = 0, meaning no time-based execution is done
        .withBatchSize(1000)                  // optional: default = 5000 values
        .withMaxRetries(5)                    // optional: default = 3
        .build();
```

A JDBC batch is executed as soon as one of the following conditions is true:

* the configured batch interval time is elapsed
* the maximum batch size is reached
* a Flink checkpoint has started
* the input ends

If a task fails or is cancelled, any records still in the buffer are not written. If a job restarts
from its last successful checkpoint, it will process those records again. If a job does not use
checkpointing, or if it is cancelled and does not resume from a checkpoint or savepoint, those records
are lost.

### JDBC connection parameters

The connection to the database is configured with a `JdbcConnectionOptions` instance, which is passed
to `buildAtLeastOnce`. A `JdbcConnectionProvider` can be passed instead to reuse an existing
connection strategy.

### Full example

```java
public class JdbcSinkExample {

    static class Book {
        public Book(Long id, String title, String authors, Integer year) {
            this.id = id;
            this.title = title;
            this.authors = authors;
            this.year = year;
        }
        final Long id;
        final String title;
        final String authors;
        final Integer year;
    }

    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();

        env.fromData(
                new Book(101L, "Stream Processing with Apache Flink", "Fabian Hueske, Vasiliki Kalavri", 2019),
                new Book(102L, "Streaming Systems", "Tyler Akidau, Slava Chernyak, Reuven Lax", 2018),
                new Book(103L, "Designing Data-Intensive Applications", "Martin Kleppmann", 2017),
                new Book(104L, "Kafka: The Definitive Guide", "Gwen Shapira, Neha Narkhede, Todd Palino", 2017)
        ).sinkTo(
                JdbcSink.<Book>builder()
                        .withQueryStatement(
                                "insert into books (id, title, authors, year) values (?, ?, ?, ?)",
                                (statement, book) -> {
                                    statement.setLong(1, book.id);
                                    statement.setString(2, book.title);
                                    statement.setString(3, book.authors);
                                    statement.setInt(4, book.year);
                                })
                        .withExecutionOptions(
                                JdbcExecutionOptions.builder()
                                        .withBatchSize(1000)
                                        .withBatchIntervalMs(200)
                                        .withMaxRetries(5)
                                        .build())
                        .buildAtLeastOnce(
                                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                                        .withUrl("jdbc:postgresql://dbhost:5432/postgresdb")
                                        .withDriverName("org.postgresql.Driver")
                                        .withUsername("someUser")
                                        .withPassword("somePassword")
                                        .build()));

        env.execute();
    }
}
```

### Exactly-once sink

The exactly-once implementation relies on the JDBC driver support of XA
[standard](https://pubs.opengroup.org/onlinepubs/009680699/toc.pdf).
Most drivers support XA if the database also supports XA (so the driver is usually the same).

To use it, call `buildExactlyOnce()` instead of `buildAtLeastOnce()` and provide:
- `JdbcExactlyOnceOptions`
- an [XA DataSource](https://docs.oracle.com/javase/8/docs/api/javax/sql/XADataSource.html) Supplier

For example:

```java
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
env
        .fromData(...)
        .sinkTo(JdbcSink.<Book>builder()
                .withQueryStatement(
                        "insert into books (id, title, author, price, qty) values (?,?,?,?,?)",
                        (ps, t) -> {
                            ps.setInt(1, t.id);
                            ps.setString(2, t.title);
                            ps.setString(3, t.author);
                            ps.setDouble(4, t.price);
                            ps.setInt(5, t.qty);
                        })
                .withExecutionOptions(
                        JdbcExecutionOptions.builder()
                                .withMaxRetries(0)
                                .build())
                .buildExactlyOnce(
                        JdbcExactlyOnceOptions.defaults(),
                        () -> {
                            // create a driver-specific XA DataSource
                            PGXADataSource ds = new PGXADataSource();
                            ds.setUrl("jdbc:postgresql://localhost:5432/postgres");
                            ds.setUser(username);
                            ds.setPassword(password);
                            return ds;
                        }));
env.execute();
```

An `XaConnectionProvider` can be passed instead of the supplier when the connection strategy has to
be controlled directly.

**NOTE:** Some databases only allow a single XA transaction per connection (e.g. PostgreSQL, MySQL).
In such cases, please use the following API to construct `JdbcExactlyOnceOptions`:

```java
JdbcExactlyOnceOptions.builder()
    .withTransactionPerConnection(true)
    .build();
```

This will make Flink start every XA transaction on a connection from a pool, and return the connection once its transaction is prepared, so each sink subtask writes on one connection at a time.

Furthermore, XA needs to be enabled and/or configured in some databases.
For PostgreSQL, you should set `max_prepared_transactions` to at least twice the sink parallelism: every sink subtask keeps its transaction prepared until the checkpoint completes, and can prepare the next one before the previous one is committed. Each failed or concurrent checkpoint in between adds one more per sink subtask.
For MySQL v8+, you should grant `XA_RECOVER_ADMIN` to Flink DB user. On Oracle, grant `SELECT` on `DBA_PENDING_TRANSACTIONS` and `EXECUTE` on `SYS.DBMS_XA`. The sink lists the prepared transactions at every start, and fails if it can't.

The sink commits a prepared XA transaction once the checkpoint completes, on a different connection than the one that prepared it.
For MySQL, this requires `xa_detach_on_prepare` to be `ON`, which is the default since MySQL 8.0.29.

Records become visible once the checkpoint completes. A single committer subtask commits the transactions of all sink subtasks, one after another, which takes about one database round trip per sink subtask.
A prepared transaction keeps its locks until it is committed, so a record that touches a row of the previous checkpoint waits until that commit.
If that checkpoint fails and the job tolerates the failure (`execution.checkpointing.tolerable-failed-checkpoints`), its transaction is only committed after the next checkpoint, which can't complete while the record waits. The wait then lasts until the lock timeout fails the job.
If several sink subtasks write the same rows, use `keyBy` on the row key. Otherwise they can block each other until the database's lock timeout fails the job.
The same happens if a checkpoint takes longer than the lock timeout. PostgreSQL waits forever by default, so set `lock_timeout`.

A restarted job rolls back the transactions that its failed attempt prepared for checkpoints that never completed.
If the database refuses one of these rollbacks, for example because another user prepared the transaction, the restart fails until the transaction is rolled back by hand.
To also roll back the transactions that an earlier job left behind, give the sink a transaction id prefix. That covers a savepoint or a retained checkpoint restored into a new job, and a restart at another parallelism.

```java
JdbcExactlyOnceOptions.builder()
    .withTransactionIdPrefix("books-sink")
    .build();
```

Keep the prefix the same across restarts, and don't use it for another sink that writes to the same database. It is at most 43 bytes in UTF-8.

When a job starts, its sink rolls back prepared transactions that started after the restored checkpoint, or all of them if the job starts without state. The prefix and the job id decide which ones:

| Prepared by a sink | Rolled back by a sink                                                                                                                    |
|:-------------------|:-----------------------------------------------------------------------------------------------------------------------------------------|
| with a prefix      | with the same prefix, whatever the job id and the parallelism                                                                            |
| without a prefix   | with the same job id, also if it has a prefix itself. At another parallelism it only finds the first ones after the restored checkpoint. |

If another job still has to commit them, their records are lost. That job doesn't fail when it restores its checkpoint. It only logs a warning that the transaction is unknown, as it also does for a transaction that was committed just before the failure.
So a new job needs a new prefix if:
- it runs at the same time as the other job, as in a blue/green deployment, or
- it doesn't restore the latest checkpoint or savepoint of the other job, and you may still do so later. If the other job left no prepared transactions behind, for example because it was stopped with a savepoint, the new job can keep the prefix.

If the other job has no prefix, a new prefix is not enough and the new job needs another job id. Jobs have the same job id if it is pinned, or if they run in Application Mode with high availability and the same cluster id.

A single job can lose records the same way. If it fails over after a savepoint and before the next checkpoint completes, it rolls back the transactions of that savepoint. Restoring that savepoint then loses their records, unless the job has written them again. So take a new savepoint after such a failover, or restore the latest checkpoint.

All other prepared transactions keep their locks until a restore of their job completes them or you roll them back by hand. The sink logs a warning about those without a prefix, but not about those under another prefix.
On PostgreSQL, list them with `SELECT gid FROM pg_prepared_xacts` and roll them back with `ROLLBACK PREPARED '<gid>'`. On MySQL, use `XA RECOVER CONVERT XID` and `XA ROLLBACK`.
The global transaction id starts with the job id (16 bytes) and the subtask index (4 bytes). The branch qualifier starts with the sink parallelism (4 bytes) and the id of the last checkpoint before the transaction started (8 bytes). With a prefix, the format id is 203 and the global transaction id starts with the length of the prefix (1 byte) and the prefix, followed by the job id and the subtask index.
PostgreSQL shows the global transaction id and the branch qualifier in base64 in the gid, after the format id and separated by `_`, and MySQL shows them in hex.
Only roll back those with the restored checkpoint id or a higher one: the committer commits the others after the restore, and skips any that are gone. Never roll back those with the job id of a job that runs and the parallelism of one of its exactly-once sinks.

In `BATCH` mode, the committer commits at the end of input. After a restart it gets all transactions again and skips the ones the database doesn't know, as it may have committed them before the failure.
It can't tell those from transactions the database lost, so it skips them too and logs a warning.
A job in `AUTOMATIC` mode without checkpointing is treated the same way, also when an unbounded source makes it run as `STREAMING`. A restart there re-runs the writers, so only a transaction the database lost gets skipped.
The sink can't tell that a job in `AUTOMATIC` mode with checkpointing runs as `BATCH`. A restarted committer then fails on the first transaction it already committed. Commit the remaining prepared transactions by hand, with `COMMIT PREPARED '<gid>'` on PostgreSQL or `XA COMMIT` on MySQL. Set `execution.runtime-mode` to `BATCH` for such a job.
In `BATCH` mode, a writer that runs again after its transaction was committed writes the rows of that transaction a second time, and the sink can't detect it. With the default failover strategy, this happens if a task fails after the first commit, also a task in another branch of the job, and Flink has to run the writer again because results it needs are lost, for example with their TaskManager. With `jobmanager.execution.failover-strategy` set to `full`, any task failure after the first commit causes it.
An upsert statement avoids the duplicates if the rerun produces the same keys. A plain insert into a table with a unique key fails the job instead.

**ATTENTION:** The exactly-once sink requires `JdbcExecutionOptions.maxRetries` to be set to `0`.
The default is `3`, so set it explicitly with `JdbcExecutionOptions.builder().withMaxRetries(0)`;
otherwise the sink fails at startup.

### `XADataSource` examples
PostgreSQL `XADataSource` example:
```java
PGXADataSource xaDataSource = new org.postgresql.xa.PGXADataSource();
xaDataSource.setUrl("jdbc:postgresql://localhost:5432/postgres");
xaDataSource.setUser(username);
xaDataSource.setPassword(password);
```

MySQL `XADataSource` example:
```java
MysqlXADataSource xaDataSource = new com.mysql.cj.jdbc.MysqlXADataSource();
xaDataSource.setUrl("jdbc:mysql://localhost:3306/");
xaDataSource.setUser(username);
xaDataSource.setPassword(password);
```

Oracle `XADataSource` example:
```java
OracleXADataSource xaDataSource = new oracle.jdbc.xa.OracleXADataSource();
xaDataSource.setURL("jdbc:oracle:oci8:@");
xaDataSource.setUser("scott");
xaDataSource.setPassword("tiger");
```

Please also take Oracle connection pooling into account.

## Lineage

`JdbcSource` and `JdbcSink` expose lineage information as described in
[FLIP-314](https://cwiki.apache.org/confluence/display/FLINK/FLIP-314%3A+Support+Customized+Job+Lineage+Listener).
The Table API source and lookup function expose it too. The connector does not need configuration.
The information goes to any `JobStatusChangedListener` registered in the cluster.

By default, the dataset name is derived from the SQL queries the job executes. For a `JdbcSource`
built from a query, call `JdbcSourceBuilder#setLineageTableName` when the parser returns a wrong or
empty name. This happens for a query that joins tables or uses a SQL Server table name quoted with
brackets. The Table API source and lookup function report the configured `table-name`.

The dataset namespace is derived from the JDBC URL when the connector opens connections from that
URL. This applies to a `JdbcSource` configured with `setDBUrl` and a `JdbcSink` built with
`buildAtLeastOnce(JdbcConnectionOptions)`. With `buildExactlyOnce` or a custom
`JdbcConnectionProvider`, the namespace is empty.

{{< top >}}
