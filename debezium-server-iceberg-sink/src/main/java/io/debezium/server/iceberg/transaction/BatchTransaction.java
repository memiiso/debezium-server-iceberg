/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg.transaction;

import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.slf4j.LoggerFactory;

/** Abstraction for a batch-level commit scope across one or more Iceberg tables. */
public interface BatchTransaction extends AutoCloseable {

  /**
   * Enlists {@code icebergTable} in this batch transaction and returns the {@link Table} view to
   * write against (either {@code icebergTable} directly for per-table commits, or an isolated
   * per-table transaction view for staged multi-table commits).
   *
   * @param tableId catalog identifier of the table
   * @param icebergTable loaded Iceberg table
   * @return the {@link Table} view to apply schema and data updates against
   */
  Table enlist(TableIdentifier tableId, Table icebergTable);

  /**
   * Returns {@code true} when table operations are staged in memory until {@link #commit()} rather
   * than committed directly to the catalog.
   */
  default boolean isStaged() {
    return false;
  }

  /**
   * Registers an action to run once table updates are committed (e.g., logging or lineage). Runs
   * immediately for per-table commits, or after atomic {@link #commit()} for multi-table commits.
   * Not invoked when commit fails; action failures are logged and ignored.
   */
  void onCommit(Runnable action);

  /** Commits all staged changes atomically and executes registered {@link #onCommit} actions. */
  void commit();

  /** Releases resources and cleans up uncommitted staged files when not committed. */
  @Override
  default void close() {}

  /** Executes a post-commit action, logging and ignoring any non-critical failure. */
  default void runCommitAction(Runnable action) {
    try {
      action.run();
    } catch (Exception e) {
      LoggerFactory.getLogger(getClass()).warn("Post-commit action failed (non-critical)", e);
    }
  }
}
