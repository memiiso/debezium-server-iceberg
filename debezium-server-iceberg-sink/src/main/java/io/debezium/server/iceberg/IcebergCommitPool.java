/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg;

import java.util.concurrent.ExecutorService;
import org.apache.iceberg.SnapshotUpdate;
import org.apache.iceberg.util.ThreadPools;

/**
 * Thread pool for Iceberg commits which stays usable during JVM shutdown.
 *
 * <p>Iceberg commits run by default on {@link ThreadPools#getWorkerPool()}, which a JVM shutdown
 * hook shuts down while Debezium is still committing its last batch and offsets. This pool has no
 * such hook, and its daemon threads do not prevent the JVM from exiting. It is created on the first
 * commit.
 */
public final class IcebergCommitPool {
  private static final int POOL_SIZE = ThreadPools.WORKER_THREAD_POOL_SIZE;
  private static final ExecutorService POOL =
      ThreadPools.newFixedThreadPool("debezium-iceberg-commit-pool", POOL_SIZE);

  private IcebergCommitPool() {}

  /**
   * Makes {@code update} commit on this pool. Must be applied to every snapshot producing update,
   * otherwise commits fail on graceful shutdown.
   */
  public static <T extends SnapshotUpdate<T>> T apply(T update) {
    update.scanManifestsWith(POOL);
    update.writeManifestsWith(POOL, POOL_SIZE);
    return update;
  }
}
