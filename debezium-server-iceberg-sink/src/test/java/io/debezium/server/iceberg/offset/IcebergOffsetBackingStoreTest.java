/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg.offset;

import static io.debezium.server.iceberg.offset.IcebergOffsetBackingStore.fromByteBuffer;
import static io.debezium.server.iceberg.offset.IcebergOffsetBackingStore.toByteBuffer;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.runtime.WorkerConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class IcebergOffsetBackingStoreTest {

  @TempDir Path warehouse;

  /**
   * On stop, Debezium acknowledges the offsets it reads from the store to the source, e.g. it
   * flushes the Postgres replication slot. Offsets which failed to save must not be served, or the
   * slot gets ahead of the stored offset and the connector can refuse to restart.
   */
  @Test
  void testFailedSaveKeepsServingSavedOffsets() throws Exception {
    AtomicBoolean failSave = new AtomicBoolean();
    IcebergOffsetBackingStore store =
        new IcebergOffsetBackingStore() {
          @Override
          protected void save(Map<String, String> offsets) {
            if (failSave.get()) {
              throw new IllegalStateException("save failed");
            }
            super.save(offsets);
          }
        };
    store.configure(
        new WorkerConfig(
            new ConfigDef(),
            Map.of(
                "offset.storage.iceberg.catalog-impl", InMemoryCatalog.class.getName(),
                "offset.storage.iceberg.warehouse", warehouse.toString())) {});
    store.start();
    try {
      store.set(Map.of(toByteBuffer("key"), toByteBuffer("saved")), null).get();

      failSave.set(true);
      AtomicReference<Throwable> callbackError = new AtomicReference<>();
      Map<ByteBuffer, ByteBuffer> unsaved =
          Map.of(
              toByteBuffer("key"),
              toByteBuffer("unsaved"),
              toByteBuffer("new"),
              toByteBuffer("unsaved"));
      assertThrows(
          ExecutionException.class,
          () -> store.set(unsaved, (error, result) -> callbackError.set(error)).get());
      assertInstanceOf(IllegalStateException.class, callbackError.get());
      assertEquals("saved", get(store, "key"));
      assertNull(get(store, "new"));

      failSave.set(false);
      store.set(Map.of(toByteBuffer("new"), toByteBuffer("saved")), null).get();
      assertEquals("saved", get(store, "key"));
      assertEquals("saved", get(store, "new"));
    } finally {
      store.stop();
    }
  }

  private static String get(IcebergOffsetBackingStore store, String key) throws Exception {
    return fromByteBuffer(store.get(List.of(toByteBuffer(key))).get().get(toByteBuffer(key)));
  }
}
