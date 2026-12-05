/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg.transaction;

import io.debezium.DebeziumException;
import io.debezium.server.iceberg.IcebergCommitPool;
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
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseTransaction;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.OverwriteFiles;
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
    FAILED,
    CLOSED
  }

  private final RESTCatalog restCatalog;
  private final Map<TableIdentifier, BaseTransaction> transactions = new ConcurrentHashMap<>();
  private final List<Runnable> onCommitActions = new CopyOnWriteArrayList<>();
  private final List<BaseTransaction> failedAttempts = new ArrayList<>();
  private volatile State state = State.OPEN;
  private boolean cleanupAllowed = true;

  public MultiTableTransaction(RESTCatalog restCatalog) {
    this.restCatalog = Objects.requireNonNull(restCatalog, "restCatalog must not be null");
  }

  @Override
  public Table enlist(TableIdentifier tableId, Table icebergTable) {
    Objects.requireNonNull(tableId, "tableId must not be null");
    Objects.requireNonNull(icebergTable, "icebergTable must not be null");
    requireOpen("enlist table " + tableId);
    return transactions.computeIfAbsent(tableId, id -> newBaseTransaction(icebergTable)).table();
  }

  @Override
  public boolean isStaged() {
    return true;
  }

  @Override
  public void onCommit(Runnable action) {
    Objects.requireNonNull(action, "action must not be null");
    requireOpen("register onCommit action");
    onCommitActions.add(action);
  }

  @Override
  public void commit() {
    requireOpen("commit");

    Map<TableIdentifier, BaseTransaction> staged = new LinkedHashMap<>();
    transactions.entrySet().stream()
        .filter(entry -> hasChanges(entry.getValue()))
        .sorted(Comparator.comparing(e -> e.getKey().toString()))
        .forEach(entry -> staged.put(entry.getKey(), entry.getValue()));

    try {
      if (!staged.isEmpty()) {
        commitWithRetry(staged);
      }
    } catch (Throwable t) {
      state = State.FAILED;
      throw t;
    }

    state = State.COMMITTED;
    if (!failedAttempts.isEmpty()) {
      // Only delete manifests/manifest-lists from rejected attempts; the committed attempt reuses
      // the underlying data and delete Parquet files.
      deleteFiles(List.of(), failedAttempts, "rejected-attempt manifest");
    }
    onCommitActions.forEach(this::runCommitAction);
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

    deleteFiles(transactions.values(), failedAttempts, "uncommitted");
  }

  private void commitWithRetry(Map<TableIdentifier, BaseTransaction> staged) {
    AtomicInteger attempt = new AtomicInteger();

    Tasks.foreach(staged)
        .retry(TableProperties.COMMIT_NUM_RETRIES_DEFAULT)
        .exponentialBackoff(
            TableProperties.COMMIT_MIN_RETRY_WAIT_MS_DEFAULT,
            TableProperties.COMMIT_MAX_RETRY_WAIT_MS_DEFAULT,
            TableProperties.COMMIT_TOTAL_RETRY_TIME_MS_DEFAULT,
            2.0)
        .shouldRetryTest(MultiTableTransaction::isRetryableConflict)
        .throwFailureWhenFinished()
        .run(batch -> executeCommitAttempt(batch, attempt.incrementAndGet()));
  }

  private void executeCommitAttempt(Map<TableIdentifier, BaseTransaction> staged, int attempt) {
    boolean retry = attempt > 1;
    List<BaseTransaction> attemptTxs = new ArrayList<>(staged.size());
    List<TableCommit> tableCommits = new ArrayList<>(staged.size());

    try {
      for (Map.Entry<TableIdentifier, BaseTransaction> entry : staged.entrySet()) {
        TableIdentifier tableId = entry.getKey();
        BaseTransaction tx = retry ? rebase(tableId, entry.getValue()) : entry.getValue();
        attemptTxs.add(tx);
        tableCommits.add(TableCommit.create(tableId, tx.startMetadata(), tx.currentMetadata()));
      }
      commitToCatalog(tableCommits, staged.keySet(), attempt);
    } catch (Throwable t) {
      failedAttempts.addAll(attemptTxs);
      throw t;
    }
  }

  private void commitToCatalog(
      List<TableCommit> tableCommits, Set<TableIdentifier> tableIds, int attempt) {
    try {
      LOGGER.debug(
          "Committing multi-table transaction with {} table commits (attempt {})",
          tableCommits.size(),
          attempt);
      restCatalog.commitTransaction(tableCommits);
      invalidateTables(tableIds);
    } catch (CommitStateUnknownException e) {
      if (reconcileCommitted(tableCommits, e)) {
        LOGGER.info(
            "Reconciled multi-table transaction after CommitStateUnknownException; commit succeeded on server");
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

  /**
   * Reloads {@code tableId} from the catalog and replays the schema updates and staged data/delete
   * files of {@code stagedTx} onto a fresh {@link BaseTransaction}, reusing written Parquet files.
   */
  private BaseTransaction rebase(TableIdentifier tableId, BaseTransaction stagedTx) {
    restCatalog.invalidateTable(tableId);
    BaseTransaction rebased = newBaseTransaction(restCatalog.loadTable(tableId));
    try {
      replayUpdates(rebased, tableId, stagedTx);
      return rebased;
    } catch (Throwable t) {
      // Preserve any manifests written before failure so close() can clean them up.
      failedAttempts.add(rebased);
      throw t;
    }
  }

  private static void replayUpdates(
      BaseTransaction rebased, TableIdentifier tableId, BaseTransaction stagedTx) {
    for (MetadataUpdate update : stagedTx.currentMetadata().changes()) {
      if (update instanceof MetadataUpdate.AddSchema addSchema) {
        replaySchema(rebased, tableId, addSchema.schema());
      } else if (update instanceof MetadataUpdate.AddSnapshot addSnapshot) {
        replaySnapshot(rebased, tableId, stagedTx.table(), addSnapshot.snapshot());
      } else if (!(update instanceof MetadataUpdate.SetCurrentSchema
          || update instanceof MetadataUpdate.SetSnapshotRef)) {
        throw new DebeziumException(
            "Unsupported metadata update "
                + update.getClass().getSimpleName()
                + " for table "
                + tableId
                + "; cannot rebase commit on retry");
      }
    }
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
    if (changes.removedDeleteFiles().iterator().hasNext()) {
      throw new DebeziumException(
          "Snapshot of table " + tableId + " removes delete files; cannot rebase commit on retry");
    }

    if (changes.removedDataFiles().iterator().hasNext()) {
      // Replacing files, e.g. the offset row, is only valid on the snapshot they were staged on: a
      // concurrent change of the table would be overwritten.
      Snapshot current = rebased.table().currentSnapshot();
      if (current == null || !Objects.equals(current.snapshotId(), snapshot.parentId())) {
        throw new DebeziumException(
            "Table "
                + tableId
                + " changed concurrently; cannot rebase a commit removing its files on retry");
      }
      OverwriteFiles overwrite = IcebergCommitPool.apply(rebased.newOverwrite());
      changes.removedDataFiles().forEach(overwrite::deleteFile);
      changes.addedDataFiles().forEach(overwrite::addFile);
      overwrite.commit();
    } else if (changes.addedDeleteFiles().iterator().hasNext()) {
      RowDelta rowDelta = IcebergCommitPool.apply(rebased.newRowDelta());
      changes.addedDataFiles().forEach(rowDelta::addRows);
      changes.addedDeleteFiles().forEach(rowDelta::addDeletes);
      rowDelta.commit();
    } else {
      AppendFiles append = IcebergCommitPool.apply(rebased.newAppend());
      changes.addedDataFiles().forEach(append::appendFile);
      append.commit();
    }
  }

  private void deleteFiles(
      Collection<BaseTransaction> contentTxs,
      Collection<BaseTransaction> manifestOnlyTxs,
      String fileType) {
    Map<FileIO, Set<String>> filesByIo = new IdentityHashMap<>();
    Set<BaseTransaction> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    for (BaseTransaction tx : contentTxs) {
      if (visited.add(tx)) {
        collectFiles(tx, true, filesByIo);
      }
    }
    for (BaseTransaction tx : manifestOnlyTxs) {
      if (visited.add(tx)) {
        collectFiles(tx, false, filesByIo);
      }
    }
    if (filesByIo.isEmpty()) {
      return;
    }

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

  private static void collectFiles(
      BaseTransaction baseTx, boolean includeContentFiles, Map<FileIO, Set<String>> filesByIo) {
    if (!hasChanges(baseTx)) {
      return;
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

  private static BaseTransaction newBaseTransaction(Table table) {
    Transaction tx = table.newTransaction();
    if (tx instanceof BaseTransaction baseTx) {
      return baseTx;
    }
    throw new DebeziumException(
        "Unsupported Iceberg transaction type for multi-table commit: "
            + (tx == null ? "null" : tx.getClass().getName()));
  }

  private static boolean hasChanges(BaseTransaction baseTx) {
    return baseTx.startMetadata() != baseTx.currentMetadata();
  }

  private static boolean isRetryableConflict(Throwable t) {
    return t instanceof CommitFailedException && !hasCommitStateUnknownCause(t);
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

  private void requireOpen(String action) {
    if (state != State.OPEN) {
      throw new IllegalStateException("Cannot " + action + " when transaction state is " + state);
    }
  }
}
