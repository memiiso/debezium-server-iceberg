/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg.transaction;

import java.util.Objects;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Default {@link BatchTransaction} implementation used when multi-table transactions are disabled.
 * Each table is committed independently during batch processing.
 */
public final class SingleTableTransaction implements BatchTransaction {

  private static final Logger LOGGER = LoggerFactory.getLogger(SingleTableTransaction.class);
  public static final SingleTableTransaction INSTANCE = new SingleTableTransaction();

  private SingleTableTransaction() {}

  @Override
  public Table enlist(TableIdentifier tableId, Table icebergTable) {
    return icebergTable;
  }

  /** Table updates are already committed; executes {@code action} immediately. */
  @Override
  public void onCommit(Runnable action) {
    Objects.requireNonNull(action, "action must not be null");
    runCommitAction(action);
  }

  @Override
  public void commit() {
    // Each table commits independently during batch processing.
  }

  static void runCommitAction(Runnable action) {
    try {
      action.run();
    } catch (Exception e) {
      LOGGER.warn("Post-commit action failed (non-critical)", e);
    }
  }
}
