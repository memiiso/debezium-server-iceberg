/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class IcebergChangeConsumerAwaitBatchTest {

  private final ExecutorService executor = Executors.newCachedThreadPool();

  @AfterEach
  void shutdown() {
    executor.shutdownNow();
  }

  @Test
  void testReturnsOnceBatchIsWritten() throws Exception {
    Future<?> batch = executor.submit(() -> null);
    assertFalse(IcebergChangeConsumer.awaitBatch(batch, Duration.ofSeconds(30)));
  }

  /** On stop, the engine interrupts the polling thread: the batch must be written anyway. */
  @Test
  void testWritesBatchWhenInterrupted() throws Exception {
    CountDownLatch written = new CountDownLatch(1);
    Future<?> batch =
        executor.submit(
            () -> {
              written.await();
              return null;
            });
    CompletableFuture<Boolean> awaited = new CompletableFuture<>();
    Thread pollingThread =
        new Thread(
            () -> {
              try {
                awaited.complete(IcebergChangeConsumer.awaitBatch(batch, Duration.ofSeconds(30)));
              } catch (Throwable e) {
                awaited.completeExceptionally(e);
              }
            });
    pollingThread.start();
    pollingThread.interrupt();

    assertThrows(TimeoutException.class, () -> awaited.get(200, TimeUnit.MILLISECONDS));
    written.countDown();
    assertTrue(awaited.get(10, TimeUnit.SECONDS));
    assertTrue(batch.isDone());
    assertFalse(batch.isCancelled());
  }

  @Test
  void testCancelsBatchNotWrittenInTimeAfterInterrupt() throws Exception {
    CountDownLatch batchInterrupted = new CountDownLatch(1);
    Future<?> batch =
        executor.submit(
            () -> {
              try {
                new CountDownLatch(1).await();
              } catch (InterruptedException e) {
                batchInterrupted.countDown();
                throw e;
              }
              return null;
            });

    Thread.currentThread().interrupt();
    assertThrows(
        InterruptedException.class,
        () -> IcebergChangeConsumer.awaitBatch(batch, Duration.ofMillis(100)));
    assertTrue(batch.isCancelled());
    assertTrue(batchInterrupted.await(10, TimeUnit.SECONDS));
  }

  @Test
  void testRethrowsBatchFailure() {
    IllegalStateException failure = new IllegalStateException("commit failed");
    Future<?> batch =
        executor.submit(
            (Callable<Void>)
                () -> {
                  throw failure;
                });
    assertSame(
        failure,
        assertThrows(
            IllegalStateException.class,
            () -> IcebergChangeConsumer.awaitBatch(batch, Duration.ofSeconds(30))));
  }
}
