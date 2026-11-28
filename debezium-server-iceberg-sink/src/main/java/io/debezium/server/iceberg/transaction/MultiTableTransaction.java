/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg.transaction;

import io.debezium.DebeziumException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseTransaction;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotChanges;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.TableCommit;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CleanableFailure;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.util.Tasks;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link BatchTransaction} implementation that stages updates across multiple Iceberg tables using
 * per-table {@link Transaction} instances and commits them atomically via {@link
 * RESTCatalog#commitTransaction(List)}.
 *
 * <p>On {@link CommitFailedException} conflicts, tables are reloaded and staged schema/file changes
 * are rebased onto the latest metadata (reusing already-written Parquet files) using Iceberg's
 * {@link Tasks} retry and exponential backoff defaults. On {@link CommitStateUnknownException},
 * staged snapshot IDs are reconciled against the catalog before failing, preserving uncommitted
 * files when outcome remains unknown.
 */
public class MultiTableTransaction implements BatchTransaction {

  private static final Logger LOGGER = LoggerFactory.getLogger(MultiTableTransaction.class);

  private enum State {
    OPEN,
    COMMITTED,
    CLOSED
  }

  private final RESTCatalog restCatalog;
  private final Map<TableIdentifier, Transaction> transactions = new ConcurrentHashMap<>();
  private final List<Runnable> onCommitActions = new CopyOnWriteArrayList<>();
  private final Set<BaseTransaction> uncommittedAttempts =
      Collections.newSetFromMap(new IdentityHashMap<>());
  private volatile State state = State.OPEN;
  private volatile boolean cleanupAllowed = true;

  public MultiTableTransaction(RESTCatalog restCatalog) {
    this.restCatalog = Objects.requireNonNull(restCatalog, "restCatalog must not be null");
  }

  @Override
  public Table enlist(TableIdentifier tableId, Table icebergTable) {
    Objects.requireNonNull(tableId, "tableId must not be null");
    Objects.requireNonNull(icebergTable, "icebergTable must not be null");
    if (state != State.OPEN) {
      throw new IllegalStateException(
          "Cannot enlist table after transaction has been committed or closed: " + tableId);
    }
    return transactions.computeIfAbsent(tableId, id -> icebergTable.newTransaction()).table();
  }

  @Override
  public boolean isStaged() {
    return true;
  }

  @Override
  public void onCommit(Runnable action) {
    Objects.requireNonNull(action, "action must not be null");
    if (state != State.OPEN) {
      throw new IllegalStateException(
          "Cannot register onCommit action after transaction has been committed or closed");
    }
    onCommitActions.add(action);
  }

  @Override
  public void commit() {
    if (state == State.CLOSED) {
      throw new IllegalStateException("Cannot commit a closed transaction");
    }
    if (state == State.COMMITTED) {
      throw new IllegalStateException("Transaction has already been committed");
    }

    Map<TableIdentifier, BaseTransaction> staged = new LinkedHashMap<>();
    transactions.entrySet().stream()
        .sorted(Comparator.comparing(e -> e.getKey().toString()))
        .forEach(
            entry -> {
              BaseTransaction baseTx = asBaseTransaction(entry.getValue());
              uncommittedAttempts.add(baseTx);
              if (hasChanges(baseTx)) {
                staged.put(entry.getKey(), baseTx);
              }
            });

    List<BaseTransaction> committedAttemptTxs =
        staged.isEmpty() ? List.of() : commitWithRetry(staged);

    state = State.COMMITTED;
    uncommittedAttempts.removeAll(committedAttemptTxs);
    if (!uncommittedAttempts.isEmpty()) {
      // Only delete manifests/manifest-lists from rejected attempts; committed attempts reuse the
      // underlying data and delete Parquet files.
      deleteTransactionFiles(uncommittedAttempts, false);
    }
    onCommitActions.forEach(SingleTableTransaction::runCommitAction);
  }

  @Override
  public void close() {
    State previous = state;
    if (previous == State.CLOSED) {
      return;
    }
    state = State.CLOSED;

    if (previous == State.COMMITTED) {
      return;
    }

    invalidateTables(transactions.keySet());

    if (!cleanupAllowed) {
      LOGGER.warn(
          "Skipping uncommitted file cleanup after non-cleanable multi-table commit failure");
      return;
    }

    for (Transaction tx : transactions.values()) {
      if (tx instanceof BaseTransaction baseTx) {
        uncommittedAttempts.add(baseTx);
      }
    }
    deleteTransactionFiles(uncommittedAttempts, true);
  }

  private List<BaseTransaction> commitWithRetry(Map<TableIdentifier, BaseTransaction> staged) {
    AtomicInteger attempt = new AtomicInteger();
    AtomicReference<List<BaseTransaction>> committed = new AtomicReference<>(List.of());

    Tasks.foreach(staged)
        .retry(TableProperties.COMMIT_NUM_RETRIES_DEFAULT)
        .exponentialBackoff(
            TableProperties.COMMIT_MIN_RETRY_WAIT_MS_DEFAULT,
            TableProperties.COMMIT_MAX_RETRY_WAIT_MS_DEFAULT,
            TableProperties.COMMIT_TOTAL_RETRY_TIME_MS_DEFAULT,
            2.0)
        .shouldRetryTest(e -> e instanceof CommitFailedException && !hasCommitStateUnknownCause(e))
        .throwFailureWhenFinished()
        .run(
            tables -> {
              int currentAttempt = attempt.incrementAndGet();
              boolean retry = currentAttempt > 1;
              List<BaseTransaction> attemptTxs = new ArrayList<>(tables.size());
              List<TableCommit> tableCommits = new ArrayList<>(tables.size());

              for (Map.Entry<TableIdentifier, BaseTransaction> entry : tables.entrySet()) {
                BaseTransaction tx =
                    retry ? rebase(entry.getKey(), entry.getValue()) : entry.getValue();
                attemptTxs.add(tx);
                tableCommits.add(
                    TableCommit.create(entry.getKey(), tx.startMetadata(), tx.currentMetadata()));
              }

              try {
                LOGGER.debug(
                    "Committing multi-table transaction with {} table commits (attempt {})",
                    tableCommits.size(),
                    currentAttempt);
                restCatalog.commitTransaction(tableCommits);
                invalidateTables(tables.keySet());
                committed.set(attemptTxs);
              } catch (CommitStateUnknownException e) {
                if (reconcileCommitted(tableCommits, e)) {
                  LOGGER.info(
                      "Reconciled multi-table transaction after CommitStateUnknownException; commit succeeded on server");
                  committed.set(attemptTxs);
                  return;
                }
                cleanupAllowed = false;
                throw e;
              } catch (Throwable t) {
                if (!isCleanableFailure(t)) {
                  cleanupAllowed = false;
                }
                throw t;
              }
            });

    return committed.get();
  }

  /**
   * Reloads {@code tableId} from the catalog and replays the schema updates and staged data/delete
   * files of {@code stagedTx} onto a fresh {@link Transaction}, reusing written Parquet files.
   */
  private BaseTransaction rebase(TableIdentifier tableId, BaseTransaction stagedTx) {
    restCatalog.invalidateTable(tableId);
    BaseTransaction rebased = asBaseTransaction(restCatalog.loadTable(tableId).newTransaction());
    // Register before replaying updates so partial-rebase failures still clean up any written
    // manifests in close().
    uncommittedAttempts.add(rebased);
    for (MetadataUpdate update : stagedTx.currentMetadata().changes()) {
      if (update instanceof MetadataUpdate.AddSchema addSchema) {
        replaySchema(rebased, tableId, addSchema.schema());
      } else if (update instanceof MetadataUpdate.AddSnapshot addSnapshot) {
        replaySnapshot(rebased, tableId, stagedTx.table(), addSnapshot.snapshot());
      }
    }
    return rebased;
  }

  private static void replaySchema(Transaction tx, TableIdentifier tableId, Schema stagedSchema) {
    if (tx.table().schema().sameSchema(stagedSchema)) {
      return;
    }
    tx.updateSchema()
        .unionByNameWith(stagedSchema)
        .setIdentifierFields(stagedSchema.identifierFieldNames())
        .commit();
    if (!tx.table().schema().sameSchema(stagedSchema)) {
      throw new DebeziumException(
          "Schema change of table "
              + tableId
              + " conflicts with concurrent schema evolution; cannot rebase commit on retry");
    }
  }

  private static void replaySnapshot(
      Transaction rebased, TableIdentifier tableId, Table stagedTable, Snapshot snapshot) {
    SnapshotChanges changes = SnapshotChanges.builderFor(stagedTable).snapshot(snapshot).build();
    if (changes.removedDataFiles().iterator().hasNext()
        || changes.removedDeleteFiles().iterator().hasNext()) {
      throw new DebeziumException(
          "Snapshot of table " + tableId + " removes files; cannot rebase commit on retry");
    }

    if (changes.addedDeleteFiles().iterator().hasNext()) {
      RowDelta rowDelta = rebased.newRowDelta();
      changes.addedDataFiles().forEach(rowDelta::addRows);
      changes.addedDeleteFiles().forEach(rowDelta::addDeletes);
      rowDelta.commit();
    } else {
      AppendFiles append = rebased.newAppend();
      changes.addedDataFiles().forEach(append::appendFile);
      append.commit();
    }
  }

  private boolean reconcileCommitted(
      List<TableCommit> tableCommits, CommitStateUnknownException originalError) {
    Map<TableIdentifier, List<Long>> expectedSnapshots = new LinkedHashMap<>();
    for (TableCommit tc : tableCommits) {
      List<Long> snapshotIds =
          stagedSnapshots(tc.updates()).stream().map(Snapshot::snapshotId).toList();
      if (snapshotIds.isEmpty()) {
        return false;
      }
      expectedSnapshots.put(tc.identifier(), snapshotIds);
    }

    try {
      for (Map.Entry<TableIdentifier, List<Long>> entry : expectedSnapshots.entrySet()) {
        restCatalog.invalidateTable(entry.getKey());
        Table refreshed = restCatalog.loadTable(entry.getKey());
        if (entry.getValue().stream().anyMatch(id -> refreshed.snapshot(id) == null)) {
          return false;
        }
      }
      return true;
    } catch (RuntimeException reconEx) {
      originalError.addSuppressed(reconEx);
      return false;
    }
  }

  private void deleteTransactionFiles(
      Collection<BaseTransaction> txs, boolean includeContentFiles) {
    Map<FileIO, Set<String>> filesByIo = new IdentityHashMap<>();
    for (BaseTransaction baseTx : txs) {
      if (!hasChanges(baseTx)) {
        continue;
      }
      try {
        FileIO io = baseTx.underlyingOps().io();
        Set<String> files = filesByIo.computeIfAbsent(io, k -> new LinkedHashSet<>());
        for (Snapshot snapshot : stagedSnapshots(baseTx.currentMetadata().changes())) {
          if (includeContentFiles) {
            SnapshotChanges changes =
                SnapshotChanges.builderFor(baseTx.table()).snapshot(snapshot).build();
            changes.addedDataFiles().forEach(df -> files.add(df.location()));
            changes.addedDeleteFiles().forEach(df -> files.add(df.location()));
          }
          snapshot.allManifests(io).stream()
              .filter(m -> Objects.equals(m.snapshotId(), snapshot.snapshotId()))
              .forEach(m -> files.add(m.path()));
          if (snapshot.manifestListLocation() != null) {
            files.add(snapshot.manifestListLocation());
          }
        }
      } catch (Exception e) {
        LOGGER.warn("Failed to collect uncommitted files for table {}", baseTx.table().name(), e);
      }
    }

    String fileType = includeContentFiles ? "uncommitted" : "rejected-attempt manifest";
    // CatalogUtil.deleteFiles uses Iceberg Tasks.runParallel, which aborts if the calling thread
    // is already interrupted (e.g. shutdown during parallel upload or retry backoff).
    boolean wasInterrupted = Thread.interrupted();
    try {
      filesByIo.forEach(
          (io, files) -> {
            if (!files.isEmpty()) {
              try {
                LOGGER.debug("Cleaning up {} {} files", files.size(), fileType);
                CatalogUtil.deleteFiles(io, files, fileType);
              } catch (Exception e) {
                LOGGER.warn("Failed to clean up {} files", fileType, e);
              }
            }
          });
    } finally {
      if (wasInterrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private static List<Snapshot> stagedSnapshots(List<MetadataUpdate> updates) {
    return updates.stream()
        .filter(MetadataUpdate.AddSnapshot.class::isInstance)
        .map(u -> ((MetadataUpdate.AddSnapshot) u).snapshot())
        .toList();
  }

  private void invalidateTables(Iterable<TableIdentifier> tableIds) {
    for (TableIdentifier tableId : tableIds) {
      try {
        restCatalog.invalidateTable(tableId);
      } catch (Exception e) {
        LOGGER.debug("Failed to invalidate catalog cache for table {}", tableId, e);
      }
    }
  }

  private static BaseTransaction asBaseTransaction(Transaction tx) {
    if (tx instanceof BaseTransaction baseTx) {
      return baseTx;
    }
    throw new DebeziumException(
        "Unsupported Iceberg transaction type for multi-table commit: " + tx.getClass().getName());
  }

  private static boolean hasChanges(BaseTransaction baseTx) {
    return baseTx.startMetadata() != baseTx.currentMetadata();
  }

  private static boolean isCleanableFailure(Throwable t) {
    return t instanceof CleanableFailure && !hasCommitStateUnknownCause(t);
  }

  private static boolean hasCommitStateUnknownCause(Throwable t) {
    Throwable current = t;
    while (current != null) {
      if (current instanceof CommitStateUnknownException) {
        return true;
      }
      current = current.getCause();
    }
    return false;
  }
}
