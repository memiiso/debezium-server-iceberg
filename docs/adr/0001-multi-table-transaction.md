# ADR-0001: Multi-Table Batch Transaction & Synchronous Offset Commit

* **Status**: Proposed / Draft
* **Date**: 2026-10-27
* **Issues**: [#773](https://github.com/memiiso/debezium-server-iceberg/issues/773), [#761](https://github.com/memiiso/debezium-server-iceberg/issues/761)

---

## Context

In `IcebergChangeConsumer`, a single Debezium CDC batch often spans multiple source tables. Previously each destination table was committed to the Iceberg catalog independently, while relational CDC tracks a single global stream offset (LSN / binlog / SCN). A mid-batch failure left earlier tables committed while the batch offset remained uncommitted, causing cross-table inconsistency or duplicate rows in append mode on replay.

---

## Decision

1. **Opt-In Multi-Table Transaction (`debezium.sink.iceberg.multi-table-transaction`) & `BatchTransaction`**:
   - `IcebergChangeConsumer.handle()` runs a single uniform batch flow using `BatchTransaction` (`openTransaction()` → `processTablesSequentially` / `processTablesInParallel` → `tx.commit()`):
     - When `false` (default), `openTransaction()` returns the stateless singleton `SingleTableTransaction.INSTANCE` (`enlist` returns `icebergTable` directly, `isStaged() == false`), keeping zero catalog-RPC overhead and unchanged per-table commit behavior.
     - When `true`, `IcebergChangeConsumer` verifies once at `@PostConstruct` that the catalog is a `RESTCatalog` (failing fast otherwise), and `openTransaction()` creates a `MultiTableTransaction` (`isStaged() == true`).

2. **Unified Iceberg `Table` Pipeline (`BaseTransaction.TransactionTable`)**:
   Following standard Apache Iceberg multi-table commit usage (`table.newTransaction()` → `TableCommit.create(id, startMetadata, currentMetadata)` → `RESTCatalog.commitTransaction(List<TableCommit>)`):
   - `MultiTableTransaction.enlist(tableId, icebergTable)` creates an isolated per-table `org.apache.iceberg.Transaction` (`table.newTransaction()`) and returns its `Table` view (`transaction.table()`).
   - `IcebergChangeConsumer` enlists each loaded table via `tx.enlist(tableId, icebergTable)` and delegates to `IcebergTableOperator.addToTable(Table, List<EventConverter>, BatchTransaction)`. Schema checks preview through a standalone `BaseTable` view (in-memory, zero RPCs) so no-op checks never leave an uncommitted `UpdateSchema` on a `BaseTransaction`; writer aborts are always safe when `batchTransaction.isStaged()`; and post-commit logging/OpenLineage runs via `batchTransaction.onCommit(...)` immediately in single-table mode or after atomic `commit()` in multi-table mode.

---

## Debezium Offset Commit Synchronization

By default Debezium uses `PeriodicCommitOffsetPolicy` (`60000 ms`). To flush offsets synchronously after every batch commit:
```properties
debezium.source.offset.commit.policy=io.debezium.engine.spi.OffsetCommitPolicy$AlwaysCommitOffsetPolicy
# or (with the default PeriodicCommitOffsetPolicy)
debezium.source.offset.flush.interval.ms=0
```

---

## Component Design (`BatchTransaction`, `SingleTableTransaction`, `MultiTableTransaction`)

- **`BatchTransaction`**: Batch-scoped `AutoCloseable` interface (`Table enlist(tableId, table)`, `isStaged()`, `onCommit(Runnable)`, `commit()`, `close()`).
- **`SingleTableTransaction`**: Stateless singleton (`INSTANCE`) returning `icebergTable` directly (`isStaged() == false`) and executing `onCommit` immediately—keeping default single-table mode allocation-free.
- **`MultiTableTransaction`**:
  - **`enlist(TableIdentifier, Table)`**: Creates/returns an isolated per-table `Transaction.table()` backed by a `ConcurrentHashMap` (`isStaged() == true`), safe for parallel uploads (`concurrent-uploads > 1`).
  - **`onCommit(Runnable)`**: Queues post-commit callbacks (logging, OpenLineage) executed only after atomic commit succeeds, with failures caught and logged.
  - **`commit()`**: Deterministically orders `TableCommit.create(tableId, baseTx.startMetadata(), baseTx.currentMetadata())` by `TableIdentifier`, calls `restCatalog.commitTransaction(tableCommits)`, invalidates committed tables in the REST catalog cache, and executes registered `onCommit` callbacks.
  - **`close()`**: On uncommitted transactions, invalidates enlisted tables in the catalog cache and—only for `CleanableFailure` without a `CommitStateUnknownException` cause—deletes newly staged data, delete, manifest, and manifest-list files via Iceberg `SnapshotChanges` and `CatalogUtil.deleteFiles`. Staged files are preserved on `CommitStateUnknownException`.
  - **New table creation**: Iceberg REST `commitTransaction` only updates existing tables (`UpdateTableRequest`). Missing tables are created empty by `loadIcebergTable` before `enlist`; if `commitTransaction` fails, the new table remains empty (0 rows) and succeeds on replay.

---

## Failure Modes & Guarantees

| Failure Point | Data Tables | Debezium Offset | Recovery Behavior |
| :--- | :--- | :--- | :--- |
| **Exception during staging** | Uncommitted; `writer.abort()` + `tx.close()` invalidate caches and delete staged files | Uncommitted (`handle()` throws before `record.commit()`) | Debezium replays from previous offset; zero duplicate rows. |
| **Cleanable failure during `commitTransaction`** | Atomically rejected by catalog; `tx.close()` invalidates caches and deletes staged files | Uncommitted | Debezium replays from previous offset; zero duplicate rows. |
| **`CommitStateUnknownException` (5xx / timeout)** | Outcome unknown; staged files are **never deleted** | Uncommitted | Staged files preserved for Iceberg GC (`remove_orphan_files`); Debezium replays on restart. |
| **Crash / offset-flush failure after `commitTransaction`** | **Already committed** atomically in Iceberg | **Uncommitted** (persisted separately after `handle()` returns) | Debezium replays on restart (at-least-once); enable `upsert=true` for idempotent replay. |
| **Success** | All batch tables committed atomically in one catalog transaction | Flushed synchronously when `AlwaysCommitOffsetPolicy` or `offset.flush.interval.ms=0` is configured | Batch data and source offset persisted before next batch. |
