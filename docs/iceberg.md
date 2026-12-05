# Debezium Iceberg Consumer
Directly replicate database Change Data Capture (CDC) events to Iceberg tables on cloud storage or HDFS, eliminating the
need for intermediate systems like Spark, Kafka, or streaming platforms.
![debezium-iceberg.png](images/debezium-iceberg.png)

## `iceberg` Consumer
The Iceberg consumer replicates database Change Data Capture (CDC) events to target Iceberg tables. It supports both upsert and append modes for data replication.

When event and key schema information is enabled (`debezium.format.value.schemas.enable=true` and `debezium.format.key.schemas.enable=true`), the destination Iceberg tables are automatically created upon the initial startup.

#### Configuration properties

| Config                                                       | Default                                                       | Description                                                                                                                                                                                                                                                                                                       |
|--------------------------------------------------------------|---------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `debezium.sink.type`                                         | `iceberg`                                                     | Debezium server configuration, must be set to 'iceberg' to activate the Iceberg consumer.                                                                                                                                                                                                                            |
| `debezium.sink.iceberg.warehouse`                            |                                                               | Root path of the Iceberg data warehouse                                                                                                                                                                                                                                                                           |
| `debezium.sink.iceberg.io-impl`                              | `org.apache.iceberg.io.ResolvingFileIO`                       | Iceberg file io implementation. Used to write iceberg data files.                                                                                                                                                                                                                                                 |
| `debezium.sink.iceberg.catalog-name`                         | `default`                                                     | User-specified Iceberg catalog name.                                                                                                                                                                                                                                                                              |
| `debezium.sink.iceberg.table-namespace`                      | `default`                                                     | A namespace in the catalog. ex: `SELECT * FROM prod.db.table --> catalog: prod, namespace: db, table: table`                                                                                                                                                                                                      |
| `debezium.sink.iceberg.table-prefix`                         | ``                                                            | Prefix for Iceberg tables. A prefix added to the names of Iceberg tables.                                                                                                                                                                                                                                         |
| `debezium.sink.iceberg.write.format.default`                 | `parquet`                                                     | Default file format for Iceberg tables: `parquet`, `avro`, or `orc`                                                                                                                                                                                                                                               |
| `debezium.sink.iceberg.allow-field-addition`                 | `true`                                                        | Allow field addition to target tables. Enables automatic schema evolution, expansion.                                                                                                                                                                                                                             |
| `debezium.sink.iceberg.excluded-columns`                     | ``                                                            | Comma-separated list of column names to exclude from replication and target table schema.                                                                                                                                                                                                                        |
| `debezium.sink.iceberg.upsert`                               | `false`                                                       | Upsert mode overwrites updated rows. Any existing rows that are updated will be overwritten with the new values. Explained further below.                                                                                                                                                                         |
| `debezium.sink.iceberg.upsert-keep-deletes`                  | `true`                                                        | When running in upsert mode, deleted rows are marked as deleted but retained in the target table (soft delete)                                                                                                                                                                                                    |
| `debezium.sink.iceberg.deduplicator`                         | `RetainLast`                                                  | Batch deduplication strategy (`RetainLast` or `TimestampAndOp`). Defaults to `RetainLast`, or `TimestampAndOp` if `upsert-dedup-column` is set.                                                                  |
| `debezium.sink.iceberg.upsert-dedup-column`                  | ``                                                            | With upsert mode this field can be used to deduplicate data with `TimestampAndOp` strategy. If it's set the row with the greatest value of the field is retained.                                                  |
| `debezium.sink.iceberg.upsert-op-field`                      | `__op`                                                        | Field name for operation type in upsert mode. _don't change!_                                                                                                                                                                                                                                                      |
| `debezium.sink.iceberg.nested-as-variant`                    | `false`                                                       | When true, all nested data is stored in Iceberg variant fields, allowing schema changes to be absorbed directly within these fields.                                                                                                                                                                              |
| `debezium.sink.iceberg.format-version`                       | `3`                                                           | Iceberg table format version used when creating new tables. `2` uses equality-delete files; `3` enables [Deletion Vectors](https://iceberg.apache.org/docs/latest/deletion-vectors/) for more efficient deletes in upsert mode. Set to `2` to maintain backward compatibility with older Iceberg readers.         |
| `debezium.sink.iceberg.geospatial-types-enabled`             | `false`                                                       | Store geospatial columns as Iceberg v3 `geometry`/`geography` instead of a `{wkb, srid}` struct. See [Geospatial types](#geospatial-types).                                                                                                                                                                                                        |
| `debezium.sink.iceberg.geometry-crs`                         | `OGC:CRS84`                                                   | CRS of the created Iceberg `geometry` columns: `OGC:CRS84`, `EPSG:<N>` or `srid:0` (unknown CRS). Geography columns always use `OGC:CRS84`.                                                                                                                                                                                                        |
| `debezium.sink.iceberg.geospatial-allow-missing-srid`        | `false`                                                       | Write geospatial values without SRID (PostGIS SRID 0, MySQL without SRID) with the column CRS instead of failing. See [Geospatial types](#geospatial-types).                                                                                                                                                                                       |
| `debezium.sink.iceberg.create-identifier-fields`             | `true`                                                        | When set to `false`, the consumer will create tables without identifier fields. This is useful for scenarios where users want to consume nested events in append-only mode.                                                                                                                                       |
| `debezium.sink.iceberg.table-mapper`                         | `default-mapper`                                              | Mapping strategy between source table names and their corresponding Iceberg table names. Currently, only `default-mapper` implementation is provided.                                                                                                                                                             |
| `debezium.sink.iceberg.destination-regexp`                   | ``                                                            | A regular expression used to modify the destination Iceberg table name. This setting allows for combining multiple tables, such as `table_ptt1` and `table_ptt2`, into a single table, `table_combined`.                                                                                                          |
| `debezium.sink.iceberg.destination-regexp-replace`           | ``                                                            | Replace part of the regexp for modifying destination Iceberg table names                                                                                                                                                                                                                                          |
| `debezium.sink.iceberg.destination-uppercase-table-names`    | `false`                                                       | Creates uppercase Iceberg table names                                                                                                                                                                                                                                                                             |
| `debezium.sink.iceberg.destination-lowercase-table-names`    | `false`                                                       | Creates lowercase Iceberg table names                                                                                                                                                                                                                                                                             |
| `debezium.sink.iceberg.preserve-required-property`           | `false`                                                       | When translating schema from source to Iceberg, by default, only primary key columns are defined as required; the rest of the columns become optional. When this is set to `true`, the columns preserve their original required/optional property.                                                                |
| `debezium.sink.iceberg.replace-null-with-default`            | `false`                                                       | Replace source NULL values in with the column's schema defaults when using `connect` format.                                                                                                                                                                                                                      |
| `debezium.sink.iceberg.partition-by`                         | ``                                                            | Comma-separated list of partition fields to use when creating the table.                                                                                                                                                                                                                                          |
| `debezium.sink.batch.batch-size-wait`                        | `NoBatchSizeWait`                                             | Batch size wait strategy: Controls the size of data files and the frequency of uploads. Explained below.                                                                                                                                                                                                          |
| `debezium.sink.batch.concurrent-uploads`                     | `1`                                                           | The number of parallel threads to use for uploading data to Iceberg tables. When set to a value greater than 1, the consumer will write to multiple tables concurrently.                                                                                                                                          |
| `debezium.sink.batch.concurrent-uploads.timeout-minutes`     | `60`                                                          | The maximum time in minutes to wait for all parallel uploads to complete before timing out. This is only effective when `debezium.sink.batch.concurrent-uploads` is greater than 1.                                                                                                                               |
| `debezium.sink.iceberg.openlineage-enabled`                  | `false`                                                       | Enables OpenLineage metadata logging for Iceberg commits.                                                                                                                                                                                                                                                         |
| `debezium.sink.iceberg.multi-table-transaction`              | `false`                                                       | Commits all destination Iceberg tables modified in a batch atomically in a single catalog transaction. Requires an Iceberg REST catalog that supports multi-table transactions. See [Multi-Table Batch Transactions](#multi-table-batch-transactions).                                                            |
| `debezium.sink.iceberg.atomic-offset-commit`                 | `false`                                                       | Commits the Debezium offsets in the same catalog transaction as the data (exactly-once). Implies `multi-table-transaction`. See [Exactly-once](#exactly-once-atomic-offset-commit).                                                                                                                               |
| `debezium.sink.iceberg.{iceberg.prop.name}`                  |                                                               | [Iceberg config](https://iceberg.apache.org/docs/latest/configuration/) These Iceberg settings are passed to Iceberg without the `debezium.sink.iceberg.` prefix.                                                                                                                                                 |
| `debezium.source.offset.storage`                             | `io.debezium.server.iceberg.offset.IcebergOffsetBackingStore` | The name of the Java class that is responsible for persistence of connector offsets. see [debezium doc](https://debezium.io/documentation/reference/stable/development/engine.html#advanced-consuming). Set to `io.debezium.server.iceberg.offset.IcebergOffsetBackingStore` to use Iceberg table                 |
| `debezium.source.offset.storage.iceberg.table-name`          | `_debezium_offset_storage`                                    | Destination Iceberg table name to store connector offset information.                                                                                                                                                                                                                                             |
| `debezium.source.schema.history.internal`                    | `io.debezium.server.iceberg.history.IcebergSchemaHistory`     | The name of the Java class that is responsible for persistence of the database schema history. see [debezium doc](https://debezium.io/documentation/reference/stable/development/engine.html#database-history-properties). Set to `io.debezium.server.iceberg.history.IcebergSchemaHistory` to use Iceberg table. |
| `debezium.source.schema.history.internal.iceberg.table-name` | `_debezium_database_history_storage`                          | Destination Iceberg table name to store database schema history information.                                                                                                                                                                                                                                      |
| `debezium.source.time.precision.mode`                        | `isostring`                                                   | Mode for temporal precision handling in Debezium source.                                                                                                                                                                                                                                                          |
| `debezium.source.decimal.handling.mode`                      | `double`                                                      | Mode for handling decimal values in the relational database connector.                                                                                                                                                                                                                                            |
| `debezium.format.value`                                      | `connect`                                                     | Format of the event value. one of {`json`, `connect`}.                                                                                                                                                                                                                                                            |
| `debezium.format.key`                                        | `connect`                                                     | Format of the event key. one of {`json`, `connect`}.                                                                                                                                                                                                                                                              |
| `debezium.format.value.schemas.enable`                       | `true`                                                        | Enable schema inclusion in the event value format.                                                                                                                                                                                                                                                                |
| `debezium.format.key.schemas.enable`                         | `true`                                                        | Enable schema inclusion in the event key format.                                                                                                                                                                                                                                                                  |
| `debezium.transforms`                                        | `unwrap`                                                      | Enables Debezium transforms for event processing.                                                                                                                                                                                                                                                                 |
| `debezium.transforms.unwrap.type`                            | `io.debezium.transforms.ExtractNewRecordState`                | Type of the Debezium unwrap transform.                                                                                                                                                                                                                                                                            |
| `debezium.transforms.unwrap.replace.null.with.default`       | `false`                                                       | Replace source NULL values with the schema default in the Debezium unwrap transform.                                                                                                                                                                                                                              |
| `debezium.transforms.unwrap.add.fields`                      | `op,table,source.ts_ns,db,ts_ms`                              | List of fields to add in the Debezium unwrap transform.                                                                                                                                                                                                                                                           |
| `debezium.transforms.unwrap.delete.tombstone.handling.mode`  | `rewrite`                                                     | Handling mode for delete events in the Debezium unwrap transform.                                                                                                                                                                                                                                                 |
| `debezium.transforms.unwrap.drop.tombstones`                 | `true`                                                        | Handling mode for tombstone events (delete markers) in the Debezium unwrap transform.                                                                                                                                                                                                                             |
| `quarkus.log.level`                                          | `INFO`                                                        | Global Quarkus logging level                                                                                                                                                                                                                                                                                      |

### Upsert Mode

When enabled, (`debezium.sink.iceberg.upsert=true`) the
consumer utilizes the source table's primary key to perform upsert operations on the target Iceberg table, effectively
deleting existing rows and inserting updated ones. For tables lacking a primary key, the consumer reverts to append-only
mode.

#### Upsert Mode Data Deduplication

Upsert mode enables in-memory data deduplication prior to writing to the destination table. The deduplication strategy can be configured via `debezium.sink.iceberg.deduplicator`:
- `RetainLast` (Default): High-performance deduplication that retains the last event for each primary key (PK) in encounter order. Because Debezium delivers change events in chronological commit order from the source database log, retaining the latest event preserves accurate state without requiring timestamp or operation parsing.
- `TimestampAndOp` (alias `Default`): Compares event timestamps and event operation types (`d` > `u` > `r` > `c`). If no timestamp column is specified, it retains the last event in encounter order.

The `debezium.sink.iceberg.upsert-dedup-column` property can be used to specify a column for deduplication (currently limited to Long type) when using the `TimestampAndOp` strategy. If it's set, the record with the greatest value of the column is retained.

When two records with the same key and value of the specified column are received,
the record with the higher priority operation type is retained and added to the destination table, while the duplicate record is discarded.
Operation type priorities are as follows: `d` (delete) > `u` (update) > `r` (read) > `c` (create).

#### Upsert Mode, Keeping Deleted Records

By default, `debezium.sink.iceberg.upsert-keep-deletes=true` retains deleted records in the Iceberg table. Setting this
property to false will remove deleted records from the destination table.

By keeping deleted records, the consumer can effectively implement soft deletes, marking records as deleted (`__deleted`
set to `true`) while preserving their last known state in the Iceberg table.

### Append Mode

Default mode, when `debezium.sink.iceberg.upsert=false` switches the operation mode to append-only. In append-only mode, data
deduplication is not performed, and all incoming records are appended to the destination table.

It's important to note that even when upsert mode is enabled, tables without a primary key will switch to append-only
behavior.

## Optimizing batch size (or commit frequency)

Debezium's real-time extraction of database events can lead to frequent commits and the creation of numerous small
files, which can negatively impact performance, especially when near-real-time data feeds are sufficient.

To address this, the connector offers various batch size wait strategies to optimize batch size and interval. These
strategies introduce a delay between consumer calls, allowing for the accumulation of more events per call. This
approach can significantly improve performance by reducing the number of commits and file operations.

To fine-tune this behavior, the `debezium.source.max.queue.size` and `debezium.source.max.batch.size` properties should
be configured in conjunction with the batch size wait strategy`. See the examples below.

#### NoBatchSizeWait

This is default configuration by default consumer will not use any wait. All the events are consumed immediately.
`debezium.sink.batch.batch-size-wait=NoBatchSizeWait`

#### MaxBatchSizeWait

The MaxBatchSizeWait strategy leverages Debezium metrics to optimize batch size. It periodically checks the streaming
queue size and waits until it reaches the specified `debezium.source.max.batch.size`, reaches the queue byte capacity threshold
(if `debezium.source.max.queue.size.in.bytes` is configured), or reaches `debezium.sink.batch.batch-size-wait.max-wait-ms`.
The maximum wait time and check interval are controlled by the `debezium.sink.batch.batch-size-wait.max-wait-ms` and
`debezium.sink.batch.batch-size-wait.wait-interval-ms` properties, respectively.

When `debezium.source.max.queue.size.in.bytes` is configured, `MaxBatchSizeWait` avoids stalling when large events fill the queue
in bytes before the event count reaches `debezium.source.max.batch.size`. By default, it stops waiting once the queue reaches
90% of its byte capacity, controlled by `debezium.sink.batch.batch-size-wait.queue-size-in-bytes-ratio` (default `0.9`).

For instance, to process 2048 events per commit with a maximum wait time of 30 seconds and a check interval of 5
seconds:

```properties
debezium.sink.batch.batch-size-wait=MaxBatchSizeWait
debezium.source.connector.class=io.debezium.connector.postgresql.PostgresConnector
debezium.source.max.batch.size=2048
debezium.source.max.queue.size=16000
debezium.source.max.queue.size.in.bytes=536870912
debezium.sink.batch.batch-size-wait.queue-size-in-bytes-ratio=0.9
debezium.sink.batch.batch-size-wait.max-wait-ms=30000
debezium.sink.batch.batch-size-wait.wait-interval-ms=5000
```

### Iceberg Table Naming Rule

Iceberg tables follow a specific naming format: `table-namespace`.`table-prefix``database.server.name`
_`source_database_name`_`source_table_name`

For example:

```properties
debezium.sink.iceberg.table-namespace=default
database.server.name=testc
debezium.sink.iceberg.table-prefix=cdc_
```

With the configuration described above, the database table  `inventory.customers` will be replicated to the Iceberg
table `default.testc_cdc_inventory_customers`.

### Table Partitioning with `partition-by`

The Debezium Iceberg consumer supports flexible table partitioning using the `debezium.sink.iceberg.partition-by` configuration.

When creating a new Iceberg table, the consumer determines the partitioning strategy as follows:

1. <b>Global Partitioning</b>: If the property `debezium.sink.iceberg.partition-by` is set, consumer uses it to partition all the tables.
2. <b>Unpartitioned Tables</b>: If the global `partition-by` property is not set, the table will be created as unpartitioned.

> If an invalid or unsupported transform is provided, table will be created as unpartitioned.

#### Configuration
You can specify partitioning at the global level.
Examples:
```properties
# Partition all tables by a single field
debezium.sink.iceberg.partition-by=country
```

The value is a comma-separated list of field names or transform expressions. Supported transforms include:
* `year(field)`, `month(field)`, `day(field)`, `hour(field)`
* `bucket(field, N)`, `truncate(field, N)`

Examples
```properties
# Identity partitioning (by field)
debezium.sink.iceberg.partition-by=category

# Partition by year and month of a timestamp field
debezium.sink.iceberg.partition-by=year(event_time),month(event_time)

# Bucket partitioning
debezium.sink.iceberg.partition-by=bucket(user_id, 16)
```
See the [Iceberg documentation](#https://iceberg.apache.org/docs/latest/partitioning/) for more details on partition transforms.

### Geospatial types

By default, Debezium geospatial columns are replicated as a struct `{wkb: binary, srid: int}`.
With `debezium.sink.iceberg.geospatial-types-enabled=true` they are stored using the Iceberg v3 geospatial types, following [GeoParquet v2](https://github.com/opengeospatial/geoparquet/releases/tag/v2.0.0-rc.1):

| Debezium logical type                 | Source types                                           | Iceberg type                      |
|---------------------------------------|--------------------------------------------------------|-----------------------------------|
| `io.debezium.data.geometry.Geometry`  | PostGIS `geometry`, MySQL spatial types except `POINT` | `geometry(<geometry-crs>)`        |
| `io.debezium.data.geometry.Geography` | PostGIS `geography`                                    | `geography(OGC:CRS84, spherical)` |

```properties
debezium.sink.iceberg.geospatial-types-enabled=true
# optional, defaults to OGC:CRS84 (longitude/latitude, equivalent to SRID 4326)
debezium.sink.iceberg.geometry-crs=EPSG:3857
```

* Requires `format-version` `3` (the default) and doesn't support the `orc` write format, the consumer fails at startup otherwise.
* `geometry-crs` accepts `OGC:CRS84`, `EPSG:<N>` and `srid:0` (unknown CRS), not other `srid:<N>`: GeoParquet readers are not required to resolve them. A custom CRS as PROJJSON is not supported.
* Choose `geometry-crs` before the first run. Iceberg can't change a column type, so existing tables keep their old CRS (the schema update fails, or with `allow-field-addition=false` values are checked against the old CRS). For the same reason, existing struct columns are not converted, and enabling `geospatial-types-enabled` is one-way: disabling it later makes the schema update of tables with geospatial columns fail (with the default `allow-field-addition=true`).
* A value whose SRID doesn't match the column CRS fails. Values without SRID (PostGIS SRID 0, MySQL without SRID) only match `geometry-crs=srid:0`, unless `geospatial-allow-missing-srid=true`: they are then written with the column CRS, which is only correct if their coordinates are in that CRS.
* Only Point, LineString, Polygon, MultiPoint, MultiLineString, MultiPolygon and GeometryCollection (with Z/M) are supported, as in GeoParquet. Curves, PolyhedralSurface, TIN and Triangle values fail: convert them in the source, e.g. with `ST_CurveToLine`.
* A value that fails stops the consumer before the batch offsets are committed, so after a restart the same events fail again: fix the source rows or the configuration first.
* Only top-level columns are GeoParquet geometry columns. Geospatial values in arrays (e.g. PostGIS `geometry[]`) or nested structs are still stored as `geometry`/`geography`, which Iceberg allows but GeoParquet doesn't describe.
* `io.debezium.data.geometry.Point` stays a struct `{x, y, wkb, srid}`: Debezium uses it for PostgreSQL native `point` (no CRS) and for MySQL `POINT`, which can't be told apart. Use a MySQL `GEOMETRY` column to get an Iceberg `geometry` column.

#### Accepted approximations

Values are written as ISO WKB: PostGIS EWKB is converted by rewriting the geometry headers only, coordinates (including Z/M) are kept exactly. What is not carried over:

* **SRID 4326 is accepted as `OGC:CRS84`.** Same datum, `OGC:CRS84` has longitude first, as PostGIS stores SRID 4326 (x = longitude).
* **The per-value SRID is not stored**, only checked against the column CRS.
* **Type modifiers are dropped:** `geometry(Point,4326)` becomes a `geometry` column, Iceberg has no geometry subtype. The subtype is not enforced on the Iceberg table.
* **Geography uses spherical edges** (great-circle arcs), as PostGIS interprets geography edges. PostGIS computes distances and areas on the spheroid by default, query engines may return slightly different measurements.
* **Polygon winding order is kept as is.** GeoParquet recommends counterclockwise exterior rings for non-planar edges (geography), PostGIS doesn't enforce it.
* **Bounds (Iceberg 1.12)** are used to skip data files, they don't change values:
  * only X/Y bounds are written, Z/M are not.
  * `geography` columns have no bounds.

## Multi-Table Batch Transactions

By default, the consumer commits each destination Iceberg table independently. If a batch updates multiple tables and fails mid-batch, earlier tables are already committed while the Debezium offset is not—leading to partial cross-table state or duplicate rows on replay in append mode.

Enabling `debezium.sink.iceberg.multi-table-transaction=true` commits all destination tables modified in a batch atomically in a single Iceberg REST catalog transaction before Debezium marks the batch offset as processed:

```properties
debezium.sink.iceberg.multi-table-transaction=true
# Recommended: flush Debezium offsets after every batch commit to minimize replay duplicates on restart
debezium.source.offset.commit.policy=io.debezium.engine.spi.OffsetCommitPolicy$AlwaysCommitOffsetPolicy
# Alternatively (with the default PeriodicCommitOffsetPolicy):
# debezium.source.offset.flush.interval.ms=0
```

* **Catalog requirement:** Requires an Iceberg `RESTCatalog` that supports multi-table transactions (the consumer fails fast at startup for non-REST catalogs).
* **Compatibility:** Works with sequential and parallel uploads (`debezium.sink.batch.concurrent-uploads > 1`), append and `upsert=true` modes, and automatic schema evolution (`allow-field-addition=true`).
* **New tables:** Tables discovered for the first time in a batch are created empty first, then populated atomically as part of the batch transaction.
* **Conflict & timeout handling:** Retries `CommitFailedException` conflicts using Iceberg's default commit retry settings (up to 4 retries with exponential backoff and jitter) by rebasing staged schema and data/delete files onto refreshed table metadata (reusing already-written Parquet files and cleaning rejected-attempt manifests on commit). On `CommitStateUnknownException`, reconciles staged snapshot IDs against the catalog before failing.
* **Failure cleanup:** If staging or the catalog commit fails with a cleanable error, uncommitted data and manifest files are cleaned up automatically. If a commit outcome remains unknown after reconciliation, files are preserved untouched so they can be cleaned up later via Iceberg's `remove_orphan_files` procedure.
* **Offset persistence:** Debezium persists source offsets separately after the batch returns (at-least-once delivery across crashes immediately after commit). Enable `debezium.sink.iceberg.upsert=true` if you need idempotent replay on restart, or [atomic offset commit](#exactly-once-atomic-offset-commit) to not replay committed batches.

### Exactly-once (atomic offset commit)

With `debezium.sink.iceberg.atomic-offset-commit=true`, the offsets of a batch are committed in the **same** catalog transaction as its data, in the offset table of `IcebergOffsetBackingStore`. Either both are committed or neither is, so a restart does not write a committed batch again, in append mode too.

```properties
debezium.sink.iceberg.type=rest
debezium.sink.iceberg.uri=http://catalog:8181
debezium.sink.iceberg.atomic-offset-commit=true
debezium.source.offset.storage=io.debezium.server.iceberg.offset.IcebergOffsetBackingStore
```

Requirements:

* A REST catalog whose multi-table transactions are atomic, for example Lakekeeper or Apache Polaris. **Not** the Iceberg REST fixture or the Hive REST catalog: on a concurrent commit they can drop the changes of one table and still commit the others, losing a batch ([apache/iceberg#18758](https://github.com/apache/iceberg/issues/18758)).
* `debezium.source.offset.storage` is `IcebergOffsetBackingStore`, using the same catalog as the sink. Each batch checks the offset table of the sink catalog is the one the offset storage reads (same table uuid).
* A single connector task (`debezium.source.tasks.max=1`, the default), the tasks share the offset table.

Behavior:

* The offsets are serialized the way the Debezium engine does it, so the engine's own flush after the batch finds them already saved. Batches without data (heartbeats) have their offsets saved by the engine as usual.
* When a commit fails, or the server is stopped during it, the offset storage does not save the offsets the engine still holds: they could be older than the ones in the table. The restart resumes from the offset table, an error `Offsets not saved` can be logged while stopping.
* A commit conflict on a data table is retried like any multi-table transaction. The batch fails, and is replayed on restart, when the offset table itself was changed concurrently.
* The guarantee is per batch, not per source transaction: a large source transaction can be split across batches.
* An initial snapshot interrupted before completion is restarted by the connector, its rows already written can be duplicated in append mode.
* Every batch adds a snapshot to the offset table: expire its snapshots like the ones of the data tables.

## Debezium Offset Storage

This implementation persists CDC offset to an Iceberg table. Debezium concurrently tracks source offset to monitor
binlog position.

```
debezium.source.offset.storage=io.debezium.server.iceberg.offset.IcebergOffsetBackingStore
debezium.source.offset.storage.iceberg.table-name=debezium_offset_storage_table
```

## Debezium Database History Storage

Stores database change history in Iceberg table.

```properties
debezium.source.database.history=io.debezium.server.iceberg.history.IcebergSchemaHistory
debezium.source.database.history.iceberg.table-name=debezium_database_history_storage_table
```

## Debezium Event Flattening

For an optimal experience, it is recommended to enable event flattening in the consumer configuration. For detailed
information on message transformations, please refer to
the [Debezium documentation](https://debezium.io/documentation/reference/stable/development/engine.html#engine-message-transformations).

**Example Event Flattening Setting:**
```properties
debezium.transforms=unwrap
debezium.transforms.unwrap.type=io.debezium.transforms.ExtractNewRecordState
debezium.transforms.unwrap.add.fields=op,table,source.ts_ns,db
debezium.transforms.unwrap.add.headers=db
debezium.transforms.unwrap.delete.tombstone.handling.mode=rewrite
```

When event flattening is disabled, the Iceberg consumer can only operate in append-only mode. Upsert mode and the
creation of identifier fields are not supported in this configuration.

**Settings for Running the Consumer Without Event Flattening:**
```
debezium.sink.iceberg.upsert=false
debezium.sink.iceberg.create-identifier-fields=false
```

## Configuring iceberg

All properties prefixed with `debezium.sink.iceberg.__ICEBERG_CONFIG__` are directly passed to Iceberg and hadoopConf.

```properties
debezium.sink.iceberg.{iceberg.prop.name}=xyz-value # passed to iceberg!
```

### Example Configuration

See [application.properties.example](..%2Fdebezium-server-iceberg-dist%2Fsrc%2Fmain%2Fresources%2Fdistro%2Fconfig%2Fapplication.properties.example)

## Automatic Schema Change Handling

Source systems often undergo schema changes, which can involve adding new fields, removing existing ones, or modifying
the structure of existing fields. This document outlines the anticipated schema changes and how the system currently
handles them.

**Important Note:** While full schema evaluation is not currently supported, the system can accommodate schema
expansions, such as adding new fields or expanding existing field data type. To enable this behavior, set the
`debezium.sink.iceberg.allow-field-addition` configuration property to `true`.

#### Adding new column to source table (A column missing in destination iceberg table)

###### When `debezium.sink.iceberg.allow-field-addition` is `false`

New columns added to the source table are not automatically reflected in the destination Iceberg table. Data associated
with these new columns will be ignored until the corresponding columns are manually added to the destination table
schema.

###### When `debezium.sink.iceberg.allow-field-addition` is `true`

New columns are automatically added to the destination Iceberg table and populated with corresponding data. This
behavior is handled automatically by the consumer.

#### Removing a column from the source table (An extra column in iceberg table)

After a column is removed from the source table, the corresponding column in the destination Iceberg table will continue
to exist. However, new records will have null values for that column.

#### Renaming a column in the source table

Renaming a column in the source table is a combination of the two scenarios described above:

1. **Old Column:** The old column will continue to exist in the destination table, but new records will have null values
   for that column.
2. **New Column:** The new column will need to be added to the destination table schema, either automatically by the
   consumer or manually. Once added, it will be populated with the appropriate data from the source.

#### Handling Mismatching Data Types

The system has limited support for schema changes that involve mismatching data types. While safe data type expansions,
such as converting
int to long, are supported, conversions that could lead to data loss, such as converting decimal to int, are not.

###### When `debezium.sink.iceberg.allow-field-addition` is `true`:

In this scenario, consumer attempts to automatically adjust the data types of destination fields to accommodate changes
in the source schema. However, incompatible conversions, such as converting a float to an integer, are not supported,
Consumer will throw exception. Safe conversions, such as converting an int to a double, are allowed.

###### When `debezium.sink.iceberg.allow-field-addition` is `false`:

_In this scenario, the consumer attempts to convert source field values to the target data type using Jackson. If
Jackson cannot successfully perform the conversion, a default value is returned by jackson._

Jackson conversion rule for Long type:
```
Method that will try to convert value of this node to a Java long. Numbers are coerced using default Java rules; booleans convert to 0 (false) and 1 (true), and Strings are parsed using default Java language integer parsing rules.
If representation cannot be converted to a long (including structured types like Objects and Arrays), default value of 0 will be returned; no exceptions are thrown.
```

Jackson conversion rule for boolean type:

```
Method that will try to convert value of this node to a Java boolean. JSON booleans map naturally; integer numbers other than 0 map to true, and 0 maps to false and Strings 'true' and 'false' map to corresponding values.
If representation can not be converted to a boolean value (including structured types like Objects and Arrays), specified defaultValue will be returned; no exceptions are thrown.
```
