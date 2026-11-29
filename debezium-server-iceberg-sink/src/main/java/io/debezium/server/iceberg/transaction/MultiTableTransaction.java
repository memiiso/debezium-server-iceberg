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
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.iceberg.BaseTransaction;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotChanges;
import org.apache.iceberg.Table;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.TableCommit;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CleanableFailure;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.rest.RESTCatalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link BatchTransaction} implementation that stages updates across multiple Iceberg tables using
 * per-table {@link Transaction} instances and commits them atomically via {@link
 * RESTCatalog#commitTransaction(List)}.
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

    List<TableCommit> tableCommits = new ArrayList<>();
    transactions.entrySet().stream()
        .sorted(Comparator.comparing(e -> e.getKey().toString()))
        .forEach(
            entry -> {
              Transaction tx = entry.getValue();
              if (!(tx instanceof BaseTransaction baseTx)) {
                throw new DebeziumException(
                    "Unsupported Iceberg transaction type for multi-table commit: "
                        + tx.getClass().getName());
              }
              if (hasChanges(baseTx)) {
                tableCommits.add(
                    TableCommit.create(
                        entry.getKey(), baseTx.startMetadata(), baseTx.currentMetadata()));
              }
            });

    if (!tableCommits.isEmpty()) {
      LOGGER.debug("Committing multi-table transaction with {} table commits", tableCommits.size());
      commitToCatalog(tableCommits);
    }
    state = State.COMMITTED;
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

    for (Map.Entry<TableIdentifier, Transaction> entry : transactions.entrySet()) {
      if (entry.getValue() instanceof BaseTransaction baseTx && hasChanges(baseTx)) {
        cleanupUncommittedFiles(entry.getKey(), baseTx);
      }
    }
  }

  private void commitToCatalog(List<TableCommit> tableCommits) {
    try {
      restCatalog.commitTransaction(tableCommits);
      invalidateTables(tableCommits.stream().map(TableCommit::identifier).toList());
    } catch (Throwable t) {
      cleanupAllowed = isCleanableFailure(t);
      throw t;
    }
  }

  private void cleanupUncommittedFiles(TableIdentifier tableId, BaseTransaction baseTx) {
    try {
      FileIO io = baseTx.underlyingOps().io();
      Set<String> filesToDelete = new LinkedHashSet<>();
      for (MetadataUpdate change : baseTx.currentMetadata().changes()) {
        if (change instanceof MetadataUpdate.AddSnapshot addSnapshot
            && baseTx.startMetadata().snapshot(addSnapshot.snapshot().snapshotId()) == null) {
          Snapshot snapshot = addSnapshot.snapshot();
          SnapshotChanges changes =
              SnapshotChanges.builderFor(baseTx.table()).snapshot(snapshot).build();
          changes.addedDataFiles().forEach(df -> filesToDelete.add(df.location()));
          changes.addedDeleteFiles().forEach(df -> filesToDelete.add(df.location()));
          snapshot.allManifests(io).stream()
              .filter(m -> Objects.equals(m.snapshotId(), snapshot.snapshotId()))
              .forEach(m -> filesToDelete.add(m.path()));
          if (snapshot.manifestListLocation() != null) {
            filesToDelete.add(snapshot.manifestListLocation());
          }
        }
      }
      if (!filesToDelete.isEmpty()) {
        LOGGER.debug(
            "Cleaning up {} uncommitted files for table {}", filesToDelete.size(), tableId);
        CatalogUtil.deleteFiles(io, filesToDelete, "uncommitted");
      }
    } catch (Exception e) {
      LOGGER.warn("Failed to clean up uncommitted files for table {}", tableId, e);
    }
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
