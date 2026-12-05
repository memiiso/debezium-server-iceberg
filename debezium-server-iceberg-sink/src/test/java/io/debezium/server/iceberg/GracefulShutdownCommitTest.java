/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg;

import static io.debezium.server.iceberg.offset.IcebergOffsetBackingStore.toByteBuffer;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.debezium.config.Configuration;
import io.debezium.relational.history.HistoryRecordComparator;
import io.debezium.relational.history.SchemaHistoryListener;
import io.debezium.runtime.CapturingEvents;
import io.debezium.server.iceberg.history.IcebergSchemaHistory;
import io.debezium.server.iceberg.offset.IcebergOffsetBackingStore;
import io.debezium.server.iceberg.tableoperator.IcebergTableOperator;
import io.debezium.server.iceberg.tableoperator.IcebergTableWriterFactory;
import io.debezium.server.iceberg.transaction.BatchTransaction;
import io.debezium.server.iceberg.transaction.MultiTableTransaction;
import io.debezium.server.iceberg.transaction.SingleTableTransaction;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.BaseTaskWriter;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ThreadPools;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.runtime.WorkerConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * On SIGTERM a JVM shutdown hook of Iceberg shuts down its shared worker pool while Debezium is
 * still flushing its last batch and offsets, commits must keep working at that point.
 *
 * <p>The scenario needs a JVM which is shutting down, therefore it runs in a child JVM.
 */
class GracefulShutdownCommitTest {

  @Test
  void testCommitsSucceedDuringJvmShutdown(@TempDir Path tempDir)
      throws IOException, InterruptedException {
    Path output = tempDir.resolve("child-jvm.log");
    Process process =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Djava.util.logging.manager=org.jboss.logmanager.LogManager",
                "-cp",
                System.getProperty("java.class.path"),
                CommitDuringShutdown.class.getName(),
                tempDir.toString())
            .redirectErrorStream(true)
            .redirectOutput(output.toFile())
            .start();

    try {
      assertTrue(process.waitFor(2, TimeUnit.MINUTES), () -> "Child JVM timeout: " + read(output));
      assertEquals(0, process.exitValue(), () -> "Commit during shutdown failed: " + read(output));
    } finally {
      process.destroyForcibly();
    }
  }

  private static String read(Path file) {
    try {
      return Files.readString(file);
    } catch (IOException e) {
      return e.toString();
    }
  }

  /** Commits through every commit path of the sink, from a shutdown hook. */
  public static class CommitDuringShutdown {

    private static final Schema SCHEMA =
        new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()));
    private static final TableIdentifier TABLE_ID = TableIdentifier.of("default", "data");

    public static void main(String[] args) throws Exception {
      String warehouse = args[0];
      Map<String, String> storageProps =
          Map.of(
              "iceberg.catalog-impl",
              InMemoryCatalog.class.getName(),
              "iceberg.warehouse",
              warehouse);

      IcebergOffsetBackingStore offsetStore = new IcebergOffsetBackingStore();
      offsetStore.configure(
          new WorkerConfig(new ConfigDef(), prefixed("offset.storage.", storageProps)) {});
      offsetStore.start();

      IcebergSchemaHistory schemaHistory = new IcebergSchemaHistory();
      schemaHistory.configure(
          Configuration.from(prefixed("schema.history.internal.", storageProps)),
          HistoryRecordComparator.INSTANCE,
          SchemaHistoryListener.NOOP,
          true);
      schemaHistory.start();

      InMemoryCatalog catalog = new InMemoryCatalog();
      catalog.initialize("test", Map.of("warehouse", warehouse));
      catalog.createNamespace(Namespace.of("default"));
      Table table =
          catalog
              .buildTable(TABLE_ID, SCHEMA)
              .withProperty(TableProperties.FORMAT_VERSION, "2")
              .create();

      // initializes the iceberg worker pool, which registers its shutdown hook
      ThreadPools.getWorkerPool();

      Runtime.getRuntime()
          .addShutdownHook(
              new Thread(
                  () -> {
                    int status = 1;
                    try {
                      // iceberg's hook runs concurrently with this one, as with the engine shutdown
                      while (!ThreadPools.getWorkerPool().isShutdown()) {
                        Thread.sleep(10);
                      }
                      commitOffset(offsetStore);
                      schemaHistory.record(
                          Map.of("server", "test"), Map.of("pos", 1), "db", "CREATE TABLE t");
                      commitAppend(table);
                      commitRowDelta(table);
                      commitRebasedMultiTableTransaction(catalog);
                      commitEvents(table);
                      status = 0;
                    } catch (Throwable t) {
                      t.printStackTrace();
                    } finally {
                      System.out.flush();
                      System.err.flush();
                      Runtime.getRuntime().halt(status);
                    }
                  }));
      System.exit(0);
    }

    private static Map<String, String> prefixed(String prefix, Map<String, String> props) {
      return props.entrySet().stream()
          .collect(Collectors.toMap(e -> prefix + e.getKey(), Map.Entry::getValue));
    }

    private static void commitOffset(IcebergOffsetBackingStore store) throws Exception {
      store.set(Map.of(toByteBuffer("key"), toByteBuffer("value")), null).get();
    }

    private static void commitAppend(Table table) throws Exception {
      add(table, WriteResult.builder().addDataFiles(dataFile()), SingleTableTransaction.INSTANCE);
    }

    private static void commitRowDelta(Table table) throws Exception {
      add(
          table,
          WriteResult.builder().addDataFiles(dataFile()).addDeleteFiles(deleteFile()),
          SingleTableTransaction.INSTANCE);
    }

    /** The first attempt conflicts, so the staged append and row delta are replayed. */
    private static void commitRebasedMultiTableTransaction(InMemoryCatalog catalog)
        throws Exception {
      RESTCatalog restCatalog = mock(RESTCatalog.class);
      when(restCatalog.loadTable(TABLE_ID)).thenAnswer(i -> catalog.loadTable(TABLE_ID));
      doThrow(new CommitFailedException("conflict"))
          .doNothing()
          .when(restCatalog)
          .commitTransaction(anyList());

      try (MultiTableTransaction tx = new MultiTableTransaction(restCatalog)) {
        Table staged = tx.enlist(TABLE_ID, catalog.loadTable(TABLE_ID));
        add(staged, WriteResult.builder().addDataFiles(dataFile()), tx);
        add(staged, WriteResult.builder().addDeleteFiles(deleteFile()), tx);
        tx.commit();
      }
      verify(restCatalog, times(2)).commitTransaction(anyList());
    }

    @SuppressWarnings("unchecked")
    private static void commitEvents(Table table) throws InterruptedException {
      IcebergEventsChangeConsumer consumer = new IcebergEventsChangeConsumer();
      consumer.eventTable = table;
      consumer.handle(mock(CapturingEvents.class));
    }

    /** Commits {@code files} with the table operator, as if it had written them. */
    @SuppressWarnings("unchecked")
    private static void add(Table table, WriteResult.Builder files, BatchTransaction tx)
        throws Exception {
      BaseTaskWriter<Record> writer = mock(BaseTaskWriter.class);
      when(writer.complete()).thenReturn(files.build());

      GlobalConfig config = mock(GlobalConfig.class);
      when(config.iceberg()).thenReturn(mock(IcebergConfig.class));
      IcebergTableWriterFactory writerFactory = mock(IcebergTableWriterFactory.class);
      when(writerFactory.create(table)).thenReturn(writer);
      IcebergTableOperator operator = new IcebergTableOperator();
      setField(operator, "config", config);
      setField(operator, "writerFactory", writerFactory);

      operator.addToTable(table, List.of(), tx);
    }

    private static void setField(Object target, String name, Object value) throws Exception {
      Field field = target.getClass().getDeclaredField(name);
      field.setAccessible(true);
      field.set(target, value);
    }

    private static DataFile dataFile() {
      return DataFiles.builder(PartitionSpec.unpartitioned())
          .withPath("memory:/data-" + System.nanoTime() + ".parquet")
          .withFileSizeInBytes(10)
          .withRecordCount(1)
          .build();
    }

    private static DeleteFile deleteFile() {
      return FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
          .ofEqualityDeletes(1)
          .withPath("memory:/delete-" + System.nanoTime() + ".parquet")
          .withFileSizeInBytes(10)
          .withRecordCount(1)
          .build();
    }
  }
}
