/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Lists;
import io.debezium.DebeziumException;
import io.debezium.openlineage.DebeziumOpenLineageEmitter;
import io.debezium.runtime.BatchEvent;
import io.debezium.runtime.CapturingEvents;
import io.debezium.server.iceberg.converter.JsonEventConverter;
import io.debezium.server.iceberg.deduplication.RetainLastBatchDeduplicator;
import io.debezium.server.iceberg.mapper.DefaultIcebergTableMapper;
import io.debezium.server.iceberg.offset.IcebergOffsetBackingStore;
import io.debezium.server.iceberg.offset.IcebergOffsetBackingStoreIT.TestWorkerConfig;
import io.debezium.server.iceberg.tableoperator.IcebergTableOperator;
import io.debezium.server.iceberg.tableoperator.IcebergTableWriterFactory;
import io.debezium.server.iceberg.transaction.BatchTransaction;
import io.debezium.server.iceberg.transaction.MultiTableTransaction;
import io.debezium.server.iceberg.transaction.SingleTableTransaction;
import io.debezium.storage.kafka.offset.KafkaOffsetStoreConverter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SnapshotChanges;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableCommit;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.BaseTaskWriter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.relocated.com.google.common.util.concurrent.MoreExecutors;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.storage.OffsetStorageWriter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

/**
 * Unit tests for {@link MultiTableTransaction} and {@link IcebergChangeConsumer} multi-table batch
 * transactions covering real-world CDC scenarios, rollback, and staged-file cleanup.
 */
class IcebergChangeConsumerMultiTableTransactionTest {

  private static final String NAMESPACE = "default";

  @TempDir Path tempDir;

  private TestRestCatalog restCatalog;
  private GlobalConfig globalConfig;
  private IcebergConfig icebergConfig;
  private DebeziumConfig debeziumConfig;
  private IcebergTableOperator tableOperator;
  private IcebergChangeConsumer consumer;
  private IcebergOffsetBackingStore offsetStore;

  private static final String ENGINE_NAME = "test-engine";
  private static final String OFFSET_KEY = "[\"test-engine\",{\"server\":\"testc\"}]";

  @BeforeEach
  void setUp() throws Exception {
    restCatalog = new TestRestCatalog(tempDir.resolve("warehouse"));
    restCatalog.createNamespace(Namespace.of(NAMESPACE), Map.of());

    icebergConfig = mock(IcebergConfig.class);
    debeziumConfig = mock(DebeziumConfig.class);
    globalConfig = mock(GlobalConfig.class);

    lenient().when(globalConfig.iceberg()).thenReturn(icebergConfig);
    lenient().when(globalConfig.debezium()).thenReturn(debeziumConfig);
    lenient().when(globalConfig.batch()).thenReturn(mock(BatchConfig.class));

    lenient().when(icebergConfig.namespace()).thenReturn(NAMESPACE);
    lenient().when(icebergConfig.tablePrefix()).thenReturn(Optional.of("debeziumcdc_"));
    lenient().when(icebergConfig.destinationRegexp()).thenReturn(Optional.empty());
    lenient().when(icebergConfig.destinationRegexpReplace()).thenReturn(Optional.empty());
    lenient().when(icebergConfig.createIdentifierFields()).thenReturn(true);
    lenient().when(icebergConfig.writeFormat()).thenReturn("parquet");
    lenient().when(icebergConfig.formatVersion()).thenReturn("2");
    lenient().when(icebergConfig.allowFieldAddition()).thenReturn(true);
    lenient().when(icebergConfig.keepDeletes()).thenReturn(true);
    lenient().when(icebergConfig.cdcOpField()).thenReturn("__op");
    lenient().when(icebergConfig.cdcSourceTsField()).thenReturn(Optional.of("__source_ts_ns"));
    lenient().when(icebergConfig.multiTableTransaction()).thenReturn(true);
    lenient().when(icebergConfig.partitionBy()).thenReturn(Optional.empty());
    lenient().when(icebergConfig.partitionByForTable(anyString())).thenReturn(List.of());
    lenient().when(icebergConfig.useDv()).thenReturn(Optional.empty());

    lenient().when(debeziumConfig.keyValueChangeEventFormat()).thenReturn("json");
    lenient().when(debeziumConfig.eventSchemaEnabled()).thenReturn(true);
    lenient().when(debeziumConfig.isEventFlatteningEnabled()).thenReturn(true);
    lenient().when(debeziumConfig.topicHeartbeatSkipConsuming()).thenReturn(true);

    JsonEventConverter.initializeStaticSerdes();

    IcebergTableWriterFactory writerFactory = new IcebergTableWriterFactory();
    setField(writerFactory, "config", globalConfig);

    tableOperator = spy(new IcebergTableOperator());
    setField(tableOperator, "config", globalConfig);
    setField(tableOperator, "writerFactory", writerFactory);
    setField(tableOperator, "deduplicator", new RetainLastBatchDeduplicator());

    DefaultIcebergTableMapper mapper = new DefaultIcebergTableMapper();
    setField(mapper, "config", globalConfig);

    consumer = new IcebergChangeConsumer();
    consumer.config = globalConfig;
    consumer.icebergCatalog = restCatalog;
    consumer.icebergTableOperator = tableOperator;
    consumer.tableMapper = mapper;
    // Mockito static mocks only apply to the thread creating them, and a test interrupts the thread
    // committing the batch: write the batches on the calling thread
    consumer.executor = MoreExecutors.newDirectExecutorService();
    setField(consumer, "numConcurrentUploads", 1);
    setField(consumer, "concurrentUploadsTimeoutMinutes", 5);
    IcebergChangeConsumer.keyValueChangeEventFormat = "json";
  }

  @AfterEach
  void stopOffsetStore() {
    if (offsetStore != null) {
      offsetStore.stop();
    }
  }

  @Test
  void testFailFastWhenCatalogIsNotRestCatalog() {
    when(icebergConfig.catalogName()).thenReturn("in-memory");
    when(icebergConfig.icebergConfigs())
        .thenReturn(
            Map.of(
                CatalogProperties.CATALOG_IMPL,
                InMemoryCatalog.class.getName(),
                CatalogProperties.WAREHOUSE_LOCATION,
                tempDir.resolve("wh2").toString()));

    DebeziumException ex = assertThrows(DebeziumException.class, consumer::connect);
    assertTrue(ex.getMessage().contains("RESTCatalog"));
    assertThrows(NullPointerException.class, () -> new MultiTableTransaction(null));
  }

  @Test
  void testSequentialAndParallelAtomicCommitWithDeterministicOrder() throws Exception {
    BatchEvent zEvent = createBatchEvent("z_orders", 10, "Order-10", 101L);
    BatchEvent aEvent = createBatchEvent("a_customers", 1, "Alice", 102L);
    consumer.handle(createCapturingEvents(List.of(zEvent, aEvent)));

    assertEquals(1, restCatalog.committedBatches.size());
    assertEquals(
        List.of(tableId("debeziumcdc_a_customers"), tableId("debeziumcdc_z_orders")),
        restCatalog.committedBatches.get(0).stream().map(TableCommit::identifier).toList());
    assertEquals(1, restCatalog.readRecords(tableId("debeziumcdc_a_customers")).size());
    assertEquals(1, restCatalog.readRecords(tableId("debeziumcdc_z_orders")).size());
    verify(zEvent, times(1)).commit();
    verify(aEvent, times(1)).commit();

    // the production executor, so the tables are written by concurrent threads
    consumer.executor = Executors.newVirtualThreadPerTaskExecutor();
    setField(consumer, "numConcurrentUploads", 4);
    setField(consumer, "concurrencyLimiter", new Semaphore(4));
    Set<Thread> writerThreads = ConcurrentHashMap.newKeySet();
    doAnswer(
            invocation -> {
              writerThreads.add(Thread.currentThread());
              return invocation.callRealMethod();
            })
        .when(tableOperator)
        .addToTable(any(Table.class), anyList(), any(MultiTableTransaction.class));
    BatchEvent c2 = createBatchEvent("a_customers", 2, "Bob", 201L);
    BatchEvent o2 = createBatchEvent("z_orders", 11, "Order-11", 202L);
    BatchEvent p1 = createBatchEvent("m_products", 100, "Widget", 203L);
    consumer.handle(createCapturingEvents(List.of(c2, o2, p1)));

    assertEquals(2, restCatalog.committedBatches.size());
    assertEquals(3, writerThreads.size(), "each table should be written by its own thread");
    assertEquals(2, restCatalog.readRecords(tableId("debeziumcdc_a_customers")).size());
    assertEquals(2, restCatalog.readRecords(tableId("debeziumcdc_z_orders")).size());
    assertEquals(1, restCatalog.readRecords(tableId("debeziumcdc_m_products")).size());
    verify(c2, times(1)).commit();
    verify(o2, times(1)).commit();
    verify(p1, times(1)).commit();
  }

  /** On stop, the engine interrupts the polling thread: the batch must be written anyway. */
  @Test
  void testWritesBatchWhenPollingThreadIsInterrupted() throws Exception {
    consumer.executor = Executors.newVirtualThreadPerTaskExecutor();
    CountDownLatch committing = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    // like a real catalog or S3 call, the commit fails if its thread is interrupted
    restCatalog.onCommitAttempt =
        () -> {
          committing.countDown();
          try {
            release.await();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("commit interrupted", e);
          }
        };
    BatchEvent customer = createBatchEvent("inventory.customers", 1, "Alice", 100L);
    BatchEvent order = createBatchEvent("inventory.orders", 10, "Order-10", 101L);
    CompletableFuture<Boolean> interruptedAfterHandle = new CompletableFuture<>();
    Thread pollingThread =
        new Thread(
            () -> {
              try {
                consumer.handle(createCapturingEvents(List.of(customer, order)));
                interruptedAfterHandle.complete(Thread.currentThread().isInterrupted());
              } catch (Throwable e) {
                interruptedAfterHandle.completeExceptionally(e);
              }
            });
    pollingThread.start();
    assertTrue(committing.await(30, TimeUnit.SECONDS));
    pollingThread.interrupt();

    assertThrows(
        TimeoutException.class,
        () -> interruptedAfterHandle.get(500, TimeUnit.MILLISECONDS),
        "handle() should keep waiting for the batch after the interrupt");
    release.countDown();
    assertTrue(
        interruptedAfterHandle.get(30, TimeUnit.SECONDS), "interrupt status should be restored");
    assertEquals(1, restCatalog.committedBatches.size());
    assertEquals(1, restCatalog.readRecords(tableId("debeziumcdc_inventory_customers")).size());
    assertEquals(1, restCatalog.readRecords(tableId("debeziumcdc_inventory_orders")).size());
    verify(customer, times(1)).commit();
    verify(order, times(1)).commit();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testMultipleTopicsMappedToSameTableCommittedOncePerBatch(boolean multiTxEnabled)
      throws Exception {
    when(icebergConfig.multiTableTransaction()).thenReturn(multiTxEnabled);
    when(icebergConfig.destinationRegexp()).thenReturn(Optional.of("_shard\\d+"));
    when(icebergConfig.destinationRegexpReplace()).thenReturn(Optional.of(""));

    BatchEvent shard1 = createBatchEvent("inventory.orders_shard1", 1, "Order-1", 301L);
    BatchEvent shard2 = createBatchEvent("inventory.orders_shard2", 2, "Order-2", 302L);
    consumer.handle(createCapturingEvents(List.of(shard1, shard2)));

    assertEquals(multiTxEnabled ? 1 : 0, restCatalog.committedBatches.size());
    assertEquals(2, restCatalog.readRecords(tableId("debeziumcdc_inventory_orders")).size());
    if (multiTxEnabled) {
      verify(tableOperator, times(1))
          .addToTable(any(Table.class), anyList(), any(MultiTableTransaction.class));
    } else {
      verify(tableOperator, times(1))
          .addToTable(any(Table.class), anyList(), any(SingleTableTransaction.class));
    }
    verify(shard1, times(1)).commit();
    verify(shard2, times(1)).commit();
  }

  @Test
  void testSchemaEvolutionInsideMultiTableTransaction() throws Exception {
    consumer.handle(
        createCapturingEvents(List.of(createBatchEvent("inventory.customers", 1, "Alice", 100L))));

    BatchEvent withEmail =
        createJsonBatchEvent(
            "inventory.customers", 2, "Bob", "c", 200L, "email", "bob@example.com");
    BatchEvent withNote =
        createJsonBatchEvent("inventory.customers", 3, "Carol", "c", 201L, "note", "vip");
    BatchEvent order = createBatchEvent("inventory.orders", 10, "Order-10", 202L);
    consumer.handle(createCapturingEvents(List.of(withEmail, withNote, order)));

    assertEquals(2, restCatalog.committedBatches.size());
    TableIdentifier customersId = tableId("debeziumcdc_inventory_customers");
    Table customersTable = restCatalog.loadTable(customersId);
    assertEquals(Set.of("id"), customersTable.schema().identifierFieldNames());
    assertNotNull(customersTable.schema().findField("email"));
    assertNotNull(customersTable.schema().findField("note"));
    assertEquals(3, restCatalog.readRecords(customersId).size());
  }

  @Test
  void testMidBatchUploadFailureRollsBackAndCleansUpStagedFiles() throws Exception {
    consumer.handle(
        createCapturingEvents(List.of(createBatchEvent("inventory.customers", 1, "Alice", 100L))));
    Set<Path> committedFilesBefore = restCatalog.listDataAndManifestFiles();

    doThrow(new DebeziumException("Simulated table 2 upload failure"))
        .when(tableOperator)
        .addToTable(
            argThat((Table t) -> t.name().contains("orders")),
            anyList(),
            any(BatchTransaction.class));

    BatchEvent b2Customer = createBatchEvent("inventory.customers", 2, "Bob", 200L);
    BatchEvent b2Order = createBatchEvent("inventory.orders", 10, "Order-10", 201L);

    assertThrows(
        DebeziumException.class,
        () -> consumer.handle(createCapturingEvents(List.of(b2Customer, b2Order))));

    assertEquals(1, restCatalog.committedBatches.size());
    verify(b2Customer, never()).commit();
    verify(b2Order, never()).commit();
    assertEquals(1, restCatalog.readRecords(tableId("debeziumcdc_inventory_customers")).size());
    assertEquals(committedFilesBefore, restCatalog.listDataAndManifestFiles());
  }

  @Test
  @SuppressWarnings("unchecked")
  void testStagingIoFailureInsideTransactionAlwaysAbortsWriter() throws Exception {
    BaseTaskWriter<Record> writer = mock(BaseTaskWriter.class);
    when(writer.complete()).thenReturn(WriteResult.builder().build());

    AppendFiles appendFiles = mock(AppendFiles.class);
    doThrow(new UncheckedIOException(new IOException("manifest write failed")))
        .when(appendFiles)
        .commit();

    Table table = mock(Table.class);
    when(table.name()).thenReturn("test_table");
    when(table.schema())
        .thenReturn(new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get())));
    when(table.newAppend()).thenReturn(appendFiles);

    IcebergTableWriterFactory writerFactory = mock(IcebergTableWriterFactory.class);
    when(writerFactory.create(table)).thenReturn(writer);

    IcebergTableOperator operator = new IcebergTableOperator();
    setField(operator, "config", globalConfig);
    setField(operator, "writerFactory", writerFactory);
    when(icebergConfig.allowFieldAddition()).thenReturn(false);

    BatchTransaction batchTx = mock(BatchTransaction.class);
    when(batchTx.isStaged()).thenReturn(true);

    assertThrows(DebeziumException.class, () -> operator.addToTable(table, List.of(), batchTx));
    verify(writer).abort();
  }

  @Test
  void testRealConcurrentConflictRebasesReusingFilesAndLifecycleGuards() throws Exception {
    consumer.handle(
        createCapturingEvents(
            List.of(
                createBatchEvent("inventory.customers", 1, "Alice", 100L),
                createBatchEvent("inventory.orders", 10, "Order-10", 101L))));
    TableIdentifier customersId = tableId("debeziumcdc_inventory_customers");
    TableIdentifier ordersId = tableId("debeziumcdc_inventory_orders");

    // Stage updates across both tables, then advance 'orders' concurrently before commit().
    // Attempt 1 hits a real Iceberg requirement validation CommitFailedException; attempt 2
    // rebases the staged Parquet files onto refreshed metadata and commits both tables atomically.
    AtomicBoolean onCommitRan = new AtomicBoolean(false);
    Set<Path> parquetFilesBeforeCommit;
    try (MultiTableTransaction tx = new MultiTableTransaction(restCatalog)) {
      assertTrue(tx.isStaged());
      Table txCustomers = tx.enlist(customersId, restCatalog.loadTable(customersId));
      Table txOrders = tx.enlist(ordersId, restCatalog.loadTable(ordersId));

      tableOperator.addToTable(
          restCatalog.loadTable(ordersId),
          List.of(
              new JsonEventConverter(
                  createBatchEvent("inventory.orders", 11, "ConcurrentOrder", 201L), globalConfig)),
          SingleTableTransaction.INSTANCE);

      tableOperator.addToTable(
          txCustomers,
          List.of(
              new JsonEventConverter(
                  createBatchEvent("inventory.customers", 2, "Bob", 200L), globalConfig)),
          tx);
      tableOperator.addToTable(
          txOrders,
          List.of(
              new JsonEventConverter(
                  createBatchEvent("inventory.orders", 12, "RebasedOrder", 202L), globalConfig)),
          tx);
      tx.onCommit(() -> onCommitRan.set(true));

      parquetFilesBeforeCommit = restCatalog.listParquetFiles();
      tx.commit();
    }

    assertTrue(onCommitRan.get());
    assertEquals(parquetFilesBeforeCommit, restCatalog.listParquetFiles());
    assertEquals(2, restCatalog.readRecords(customersId).size());
    assertEquals(3, restCatalog.readRecords(ordersId).size());

    // Verify rejected attempt-1 manifests were deleted (only live snapshot manifests remain)
    Set<Path> liveAvroFiles =
        Stream.of(customersId, ordersId)
            .flatMap(id -> restCatalog.liveManifestAndListPaths(id).stream())
            .collect(Collectors.toSet());
    assertEquals(liveAvroFiles, restCatalog.listAvroFiles());

    // Lifecycle guards on MultiTableTransaction and SingleTableTransaction
    try (MultiTableTransaction tx = new MultiTableTransaction(restCatalog)) {
      tx.commit();
      assertThrows(
          IllegalStateException.class,
          () -> tx.enlist(customersId, restCatalog.loadTable(customersId)));
      assertThrows(IllegalStateException.class, () -> tx.onCommit(() -> {}));
      assertThrows(IllegalStateException.class, tx::commit);
      tx.close();
      tx.close();
      assertThrows(IllegalStateException.class, tx::commit);
    }

    try (BatchTransaction singleTx = SingleTableTransaction.INSTANCE) {
      Table loaded = restCatalog.loadTable(customersId);
      assertFalse(singleTx.isStaged());
      assertSame(loaded, singleTx.enlist(customersId, loaded));
      AtomicBoolean ran = new AtomicBoolean(false);
      singleTx.onCommit(() -> ran.set(true));
      assertTrue(ran.get());
      singleTx.onCommit(
          () -> {
            throw new RuntimeException("ignored telemetry failure");
          });
      singleTx.commit();
    }
  }

  @Test
  void testConflictRetryReusesStagedFilesExhaustsAndHandlesInterrupt() throws Exception {
    consumer.handle(
        createCapturingEvents(
            List.of(
                createBatchEvent("inventory.customers", 1, "Alice", 100L),
                createBatchEvent("inventory.orders", 10, "Order-10", 101L))));
    TableIdentifier customersId = tableId("debeziumcdc_inventory_customers");
    TableIdentifier ordersId = tableId("debeziumcdc_inventory_orders");

    // 1. Transient 409 conflict: retries via rebase without re-running addToTable
    restCatalog.commitExceptions.add(new CommitFailedException("transient 409"));
    BatchEvent c2 = createBatchEvent("inventory.customers", 2, "Bob", 200L);
    BatchEvent o2 = createBatchEvent("inventory.orders", 11, "Order-11", 201L);
    consumer.handle(createCapturingEvents(List.of(c2, o2)));
    verify(c2, times(1)).commit();
    verify(o2, times(1)).commit();
    // 2 calls from batch 1 + 2 calls from batch 2 (NOT 4 on batch 2, proving rebase reused files)
    verify(tableOperator, times(4))
        .addToTable(any(Table.class), anyList(), any(MultiTableTransaction.class));
    assertEquals(2, restCatalog.readRecords(customersId).size());
    assertEquals(2, restCatalog.readRecords(ordersId).size());

    // 2. Exhausted conflicts (default retries + 1 attempts): throws CommitFailedException and
    // deletes all staged files across all attempts
    Set<Path> filesBeforeExhaustion = restCatalog.listDataAndManifestFiles();
    restCatalog.enqueueCommitFailures(
        TableProperties.COMMIT_NUM_RETRIES_DEFAULT + 1,
        () -> new CommitFailedException("persistent 409"));
    BatchEvent c3 = createBatchEvent("inventory.customers", 3, "Carol", 300L);
    assertThrows(
        CommitFailedException.class, () -> consumer.handle(createCapturingEvents(List.of(c3))));
    verify(c3, never()).commit();
    assertEquals(filesBeforeExhaustion, restCatalog.listDataAndManifestFiles());

    // 3. Wrapped CommitStateUnknownException inside CommitFailedException: must NOT retry and must
    // preserve staged files
    AtomicInteger attempts = new AtomicInteger();
    restCatalog.commitExceptions.add(
        new CommitFailedException(
            new CommitStateUnknownException(new RuntimeException("ambiguous 409")),
            "wrapped unknown"));
    restCatalog.onCommitAttempt = attempts::incrementAndGet;
    try {
      BatchEvent c4 = createBatchEvent("inventory.customers", 4, "Dave", 400L);
      assertThrows(
          CommitFailedException.class, () -> consumer.handle(createCapturingEvents(List.of(c4))));
      assertEquals(1, attempts.get());
      verify(c4, never()).commit();
      assertTrue(restCatalog.listDataAndManifestFiles().size() > filesBeforeExhaustion.size());
    } finally {
      restCatalog.onCommitAttempt = null;
    }

    // 4. Thread interrupted during retry backoff: restores interrupt status and cleans staged files
    Set<Path> filesBeforeInterrupt = restCatalog.listDataAndManifestFiles();
    restCatalog.commitExceptions.add(new CommitFailedException("conflict before interrupt"));
    restCatalog.onCommitAttempt = () -> Thread.currentThread().interrupt();
    try {
      BatchEvent c5 = createBatchEvent("inventory.customers", 5, "Eve", 500L);
      RuntimeException ex =
          assertThrows(
              RuntimeException.class, () -> consumer.handle(createCapturingEvents(List.of(c5))));
      assertInstanceOf(InterruptedException.class, ex.getCause());
      assertTrue(Thread.interrupted(), "Interrupt status should be restored");
      verify(c5, never()).commit();
      assertEquals(filesBeforeInterrupt, restCatalog.listDataAndManifestFiles());
    } finally {
      restCatalog.onCommitAttempt = null;
      Thread.interrupted();
    }
  }

  @Test
  void testRebaseFailsFastOnIncompatibleConcurrentSchemaEvolution() throws Exception {
    consumer.handle(
        createCapturingEvents(List.of(createBatchEvent("inventory.customers", 1, "Alice", 100L))));
    TableIdentifier customersId = tableId("debeziumcdc_inventory_customers");

    try (MultiTableTransaction tx = new MultiTableTransaction(restCatalog)) {
      Table txCustomers = tx.enlist(customersId, restCatalog.loadTable(customersId));

      // Concurrent writer evolves the same table with a different column 'phone' (taking field id
      // 6), while our already-enlisted transaction still starts from the older schema
      tableOperator.addToTable(
          restCatalog.loadTable(customersId),
          List.of(
              new JsonEventConverter(
                  createJsonBatchEvent(
                      "inventory.customers", 3, "Carol", "c", 201L, "phone", "555-0100"),
                  globalConfig)),
          SingleTableTransaction.INSTANCE);
      Set<Path> filesAfterConcurrentWrite = restCatalog.listDataAndManifestFiles();

      // Batch stages a new column 'email' (also assigned field id 6 against txCustomers' start
      // schema), causing attempt 1 to conflict and rebase to detect incompatible field IDs
      tableOperator.addToTable(
          txCustomers,
          List.of(
              new JsonEventConverter(
                  createJsonBatchEvent(
                      "inventory.customers", 2, "Bob", "c", 200L, "email", "bob@example.com"),
                  globalConfig)),
          tx);

      DebeziumException ex = assertThrows(DebeziumException.class, tx::commit);
      assertTrue(ex.getMessage().contains("conflicts with concurrent schema evolution"));
      // Failed commit transitions to FAILED, blocking further operations until close() cleans up
      assertThrows(
          IllegalStateException.class,
          () -> tx.enlist(customersId, restCatalog.loadTable(customersId)));
      assertThrows(IllegalStateException.class, () -> tx.onCommit(() -> {}));
      assertThrows(IllegalStateException.class, tx::commit);
      tx.close();
      // Staged files from the aborted batch are cleaned up; concurrent writer's files stay intact
      assertEquals(2, restCatalog.readRecords(customersId).size());
      assertNotNull(restCatalog.loadTable(customersId).schema().findField("phone"));
      assertEquals(filesAfterConcurrentWrite, restCatalog.listDataAndManifestFiles());
    }
  }

  @Test
  void testRebaseFailsFastOnUnsupportedMetadataUpdate() throws Exception {
    consumer.handle(
        createCapturingEvents(List.of(createBatchEvent("inventory.customers", 1, "Alice", 100L))));
    TableIdentifier customersId = tableId("debeziumcdc_inventory_customers");
    Set<Path> filesBefore = restCatalog.listDataAndManifestFiles();

    restCatalog.commitExceptions.add(new CommitFailedException("transient 409"));
    try (MultiTableTransaction tx = new MultiTableTransaction(restCatalog)) {
      Table txCustomers = tx.enlist(customersId, restCatalog.loadTable(customersId));
      txCustomers.updateProperties().set("custom.prop", "v1").commit();
      tableOperator.addToTable(
          txCustomers,
          List.of(
              new JsonEventConverter(
                  createBatchEvent("inventory.customers", 2, "Bob", 200L), globalConfig)),
          tx);

      DebeziumException ex = assertThrows(DebeziumException.class, tx::commit);
      assertTrue(ex.getMessage().contains("Unsupported metadata update"));
    }

    assertEquals(1, restCatalog.readRecords(customersId).size());
    assertEquals(filesBefore, restCatalog.listDataAndManifestFiles());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testRebaseReplacesDataFilesOnlyWhenTableUnchanged(boolean changedConcurrently)
      throws Exception {
    consumer.handle(
        createCapturingEvents(List.of(createBatchEvent("inventory.customers", 1, "Alice", 100L))));
    TableIdentifier customersId = tableId("debeziumcdc_inventory_customers");

    // a data file to replace Alice's one with, written but not committed
    Transaction scratch = restCatalog.loadTable(customersId).newTransaction();
    tableOperator.addToTable(
        scratch.table(),
        List.of(
            new JsonEventConverter(
                createBatchEvent("inventory.customers", 2, "Bob", 200L), globalConfig)),
        SingleTableTransaction.INSTANCE);
    DataFile replacement =
        SnapshotChanges.builderFor(scratch.table())
            .snapshot(scratch.table().currentSnapshot())
            .build()
            .addedDataFiles()
            .iterator()
            .next();

    if (changedConcurrently) {
      onFirstCommitAttempt(
          () ->
              tableOperator.addToTable(
                  restCatalog.loadTable(customersId),
                  List.of(
                      new JsonEventConverter(
                          createBatchEvent("inventory.customers", 3, "Carol", 300L), globalConfig)),
                  SingleTableTransaction.INSTANCE));
    } else {
      restCatalog.commitExceptions.add(new CommitFailedException("transient 409"));
    }

    try (MultiTableTransaction tx = new MultiTableTransaction(restCatalog)) {
      tx.enlist(customersId, restCatalog.loadTable(customersId))
          .newOverwrite()
          .overwriteByRowFilter(Expressions.alwaysTrue())
          .addFile(replacement)
          .commit();
      if (changedConcurrently) {
        DebeziumException ex = assertThrows(DebeziumException.class, tx::commit);
        assertTrue(ex.getMessage().contains("changed concurrently"), ex.getMessage());
      } else {
        tx.commit();
      }
    }

    // a concurrent change is kept, not overwritten by the retry
    assertEquals(
        changedConcurrently ? List.of("Alice", "Carol") : List.of("Bob"),
        restCatalog.readRecords(customersId).stream()
            .map(r -> (String) r.getField("first_name"))
            .sorted()
            .toList());
  }

  @Test
  void testCommitStateUnknownReconciliationAndFilePreservation() throws Exception {
    when(icebergConfig.openlineageEnabled()).thenReturn(true);
    consumer.handle(
        createCapturingEvents(List.of(createBatchEvent("inventory.customers", 1, "Alice", 100L))));

    // 1. Server actually committed before throwing CommitStateUnknownException -> reconciled!
    restCatalog.commitThenThrowUnknown = true;
    BatchEvent cReconciled = createBatchEvent("inventory.customers", 2, "Bob", 200L);
    try (MockedStatic<DebeziumOpenLineageEmitter> emitter =
        mockStatic(DebeziumOpenLineageEmitter.class)) {
      consumer.handle(createCapturingEvents(List.of(cReconciled)));
      emitter.verify(() -> DebeziumOpenLineageEmitter.emit(any(), any(), anyList()), times(1));
    } finally {
      restCatalog.commitThenThrowUnknown = false;
    }
    verify(cReconciled, times(1)).commit();
    assertEquals(2, restCatalog.readRecords(tableId("debeziumcdc_inventory_customers")).size());

    // 2. Server did NOT commit before throwing CommitStateUnknownException -> fails & preserves
    // staged files
    Set<Path> filesBeforeUnknown = restCatalog.listDataAndManifestFiles();
    restCatalog.commitExceptions.add(
        new CommitStateUnknownException(new RuntimeException("504 gateway timeout")));
    BatchEvent cUnknown = createBatchEvent("inventory.customers", 3, "Carol", 300L);
    try (MockedStatic<DebeziumOpenLineageEmitter> emitter =
        mockStatic(DebeziumOpenLineageEmitter.class)) {
      assertThrows(
          CommitStateUnknownException.class,
          () -> consumer.handle(createCapturingEvents(List.of(cUnknown))));
      emitter.verifyNoInteractions();
    }
    verify(cUnknown, never()).commit();
    assertFalse(restCatalog.listDataAndManifestFiles().equals(filesBeforeUnknown));
    assertTrue(restCatalog.listDataAndManifestFiles().size() > filesBeforeUnknown.size());
  }

  @ParameterizedTest
  @ValueSource(strings = {"2", "3"})
  void testUpsertModeMultiTableCommitAndRollbackCleanup(String formatVersion) throws Exception {
    when(icebergConfig.upsert()).thenReturn(true);
    when(icebergConfig.formatVersion()).thenReturn(formatVersion);

    consumer.handle(
        createCapturingEvents(
            List.of(
                createJsonBatchEvent("inventory.customers", 1, "Alice", "c", 100L, null, null),
                createJsonBatchEvent("inventory.orders", 10, "Order-10", "c", 101L, null, null))));
    assertEquals(1, restCatalog.committedBatches.size());

    when(icebergConfig.keepDeletes()).thenReturn(false);
    consumer.handle(
        createCapturingEvents(
            List.of(
                createJsonBatchEvent(
                    "inventory.customers", 1, "Alice-Updated", "u", 200L, null, null),
                createJsonBatchEvent("inventory.orders", 10, "Order-10", "d", 201L, null, null))));
    assertEquals(2, restCatalog.committedBatches.size());

    List<Record> customerRows = restCatalog.readRecords(tableId("debeziumcdc_inventory_customers"));
    assertEquals(1, customerRows.size());
    assertEquals("Alice-Updated", customerRows.get(0).getField("first_name"));
    assertEquals(0, restCatalog.readRecords(tableId("debeziumcdc_inventory_orders")).size());

    Set<Path> filesBeforeFailure = restCatalog.listDataAndManifestFiles();
    restCatalog.enqueueCommitFailures(
        TableProperties.COMMIT_NUM_RETRIES_DEFAULT + 1,
        () -> new CommitFailedException("Upsert conflict"));
    assertThrows(
        CommitFailedException.class,
        () ->
            consumer.handle(
                createCapturingEvents(
                    List.of(
                        createJsonBatchEvent(
                            "inventory.customers",
                            1,
                            "Alice-ShouldRollback",
                            "u",
                            300L,
                            null,
                            null),
                        createJsonBatchEvent(
                            "inventory.orders", 11, "Order-11", "c", 301L, null, null)))));

    assertEquals(filesBeforeFailure, restCatalog.listDataAndManifestFiles());
    assertEquals(
        "Alice-Updated",
        restCatalog
            .readRecords(tableId("debeziumcdc_inventory_customers"))
            .get(0)
            .getField("first_name"));
  }

  @Test
  void testEmptyHeartbeatOpenLineageDeferralPostCommitErrorIsolationAndConnectFormat()
      throws Exception {
    when(debeziumConfig.isHeartbeatTopic("__debezium-heartbeat.testc")).thenReturn(true);
    consumer.handle(createCapturingEvents(List.of()));
    BatchEvent heartbeat = createBatchEvent("__debezium-heartbeat.testc", 1, "hb", 1L);
    consumer.handle(createCapturingEvents(List.of(heartbeat)));
    assertEquals(0, restCatalog.committedBatches.size());
    verify(heartbeat, times(1)).commit();

    when(icebergConfig.openlineageEnabled()).thenReturn(true);
    try (MockedStatic<DebeziumOpenLineageEmitter> emitter =
        mockStatic(DebeziumOpenLineageEmitter.class)) {
      restCatalog.enqueueCommitFailures(
          TableProperties.COMMIT_NUM_RETRIES_DEFAULT + 1,
          () -> new CommitFailedException("Simulated failure"));
      assertThrows(
          CommitFailedException.class,
          () ->
              consumer.handle(
                  createCapturingEvents(
                      List.of(
                          createBatchEvent("inventory.customers", 1, "Alice", 100L),
                          createBatchEvent("inventory.orders", 10, "Order-10", 101L)))));
      emitter.verifyNoInteractions();

      consumer.handle(
          createCapturingEvents(
              List.of(
                  createBatchEvent("inventory.customers", 2, "Bob", 200L),
                  createBatchEvent("inventory.orders", 11, "Order-11", 201L))));
      emitter.verify(() -> DebeziumOpenLineageEmitter.emit(any(), any(), anyList()), times(2));
    }

    // OpenLineage emission failure inside logCommitAndEmitLineage must NOT block offset marking
    try (MockedStatic<DebeziumOpenLineageEmitter> emitter =
        mockStatic(DebeziumOpenLineageEmitter.class)) {
      emitter
          .when(() -> DebeziumOpenLineageEmitter.emit(any(), any(), anyList()))
          .thenThrow(new RuntimeException("OpenLineage failure"));
      BatchEvent cAfterCommitErr = createBatchEvent("inventory.customers", 3, "Carol", 300L);
      consumer.handle(createCapturingEvents(List.of(cAfterCommitErr)));
      verify(cAfterCommitErr, times(1)).commit();
    }

    when(debeziumConfig.keyValueChangeEventFormat()).thenReturn("connect");
    IcebergChangeConsumer.keyValueChangeEventFormat = "connect";
    try {
      BatchEvent connectCustomer = createConnectBatchEvent("inventory.customers", 4, "Dave", 400L);
      consumer.handle(createCapturingEvents(List.of(connectCustomer)));
      verify(connectCustomer, times(1)).commit();
    } finally {
      IcebergChangeConsumer.keyValueChangeEventFormat = "json";
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 4})
  void testAtomicOffsetCommitCommitsOffsetsWithData(int concurrentUploads) throws Exception {
    setField(consumer, "numConcurrentUploads", concurrentUploads);
    setField(consumer, "concurrencyLimiter", new Semaphore(concurrentUploads));
    TableIdentifier offsetTableId = startAtomicOffsetStore(true);
    BatchEvent customer = createOffsetBatchEvent("inventory.customers", 1, 101L);
    BatchEvent order = createOffsetBatchEvent("inventory.orders", 10, 102L);

    consumer.handle(createCapturingEvents(List.of(customer, order)));

    assertEquals(1, restCatalog.committedBatches.size());
    assertTrue(
        restCatalog.committedBatches.get(0).stream()
            .anyMatch(c -> c.identifier().equals(offsetTableId)));
    assertEquals(3, restCatalog.committedBatches.get(0).size());
    assertEquals("{\"lsn\":102}", readOffset(offsetTableId));
    verify(customer).commit();
    verify(order).commit();

    // the engine flushes the same offsets once the batch is processed, nothing to save
    long snapshotId = snapshotId(offsetTableId);
    engineFlush(102L);
    assertEquals(snapshotId, snapshotId(offsetTableId));

    // a heartbeat only batch has no data to commit with, the engine saves its offsets
    when(debeziumConfig.isHeartbeatTopic("__debezium-heartbeat.testc")).thenReturn(true);
    consumer.handle(
        createCapturingEvents(
            List.of(createOffsetBatchEvent("__debezium-heartbeat.testc", 1, 103L))));
    engineFlush(103L);
    assertEquals(1, restCatalog.committedBatches.size());
    assertEquals("{\"lsn\":103}", readOffset(offsetTableId));
  }

  @Test
  void testAtomicOffsetCommitFailureKeepsDataAndOffsetsUnchanged() throws Exception {
    TableIdentifier offsetTableId = startAtomicOffsetStore(true);
    consumer.handle(
        createCapturingEvents(List.of(createOffsetBatchEvent("inventory.customers", 1, 101L))));
    Set<Path> filesBefore = restCatalog.listDataAndManifestFiles();

    restCatalog.enqueueCommitFailures(
        TableProperties.COMMIT_NUM_RETRIES_DEFAULT + 1,
        () -> new CommitFailedException("persistent conflict"));
    BatchEvent failed = createOffsetBatchEvent("inventory.customers", 2, 102L);
    assertThrows(
        CommitFailedException.class, () -> consumer.handle(createCapturingEvents(List.of(failed))));

    verify(failed, never()).commit();
    assertEquals("{\"lsn\":101}", readOffset(offsetTableId));
    assertEquals(1, restCatalog.readRecords(tableId("debeziumcdc_inventory_customers")).size());
    // including the offset data file
    assertEquals(filesBefore, restCatalog.listDataAndManifestFiles());
  }

  @Test
  void testUnknownCommitOutcomeDoesNotLetEngineSaveOlderOffsets() throws Exception {
    TableIdentifier offsetTableId = startAtomicOffsetStore(true);
    consumer.handle(
        createCapturingEvents(List.of(createOffsetBatchEvent("inventory.customers", 1, 101L))));

    // applied by the catalog, but the response is lost and the catalog cannot be reached to check
    restCatalog.commitThenThrowUnknown = true;
    restCatalog.onCommitAttempt =
        () -> restCatalog.loadFailure = new RuntimeException("catalog unreachable");
    BatchEvent unknown = createOffsetBatchEvent("inventory.customers", 2, 103L);
    assertThrows(
        CommitStateUnknownException.class,
        () -> consumer.handle(createCapturingEvents(List.of(unknown))));
    restCatalog.loadFailure = null;
    assertEquals("{\"lsn\":103}", readOffset(offsetTableId));

    // when stopping, the engine flushes the offsets it still holds, e.g. of a heartbeat it
    // processed before the failed batch: saving them would replay the batch
    assertThrows(ExecutionException.class, () -> engineFlush(102L));
    assertEquals("{\"lsn\":103}", readOffset(offsetTableId));
  }

  @Test
  void testAtomicOffsetCommitRetriesConflictWithOffsets() throws Exception {
    TableIdentifier offsetTableId = startAtomicOffsetStore(true);
    consumer.handle(
        createCapturingEvents(List.of(createOffsetBatchEvent("inventory.customers", 1, 101L))));
    TableIdentifier customersId = tableId("debeziumcdc_inventory_customers");

    // a concurrent writer changes the data table while the batch is being committed
    onFirstCommitAttempt(
        () ->
            tableOperator.addToTable(
                restCatalog.loadTable(customersId),
                List.of(
                    new JsonEventConverter(
                        createBatchEvent("inventory.customers", 3, "Concurrent", 200L),
                        globalConfig)),
                SingleTableTransaction.INSTANCE));
    BatchEvent retried = createOffsetBatchEvent("inventory.customers", 2, 102L);
    consumer.handle(createCapturingEvents(List.of(retried)));

    verify(retried).commit();
    assertEquals(2, restCatalog.committedBatches.size());
    assertEquals(3, restCatalog.readRecords(customersId).size());
    assertEquals("{\"lsn\":102}", readOffset(offsetTableId));
    // the engine flush of the committed offsets is still a no-op
    long snapshotId = snapshotId(offsetTableId);
    engineFlush(102L);
    assertEquals(snapshotId, snapshotId(offsetTableId));
  }

  @Test
  void testAtomicOffsetCommitFailsWhenOffsetTableChangedConcurrently() throws Exception {
    TableIdentifier offsetTableId = startAtomicOffsetStore(true);
    consumer.handle(
        createCapturingEvents(List.of(createOffsetBatchEvent("inventory.customers", 1, 101L))));
    Set<Path> filesBefore = restCatalog.listParquetFiles();

    // e.g. another server using the same offset table, its offsets must not be overwritten
    onFirstCommitAttempt(
        () ->
            restCatalog
                .loadTable(offsetTableId)
                .newDelete()
                .deleteFromRowFilter(Expressions.alwaysTrue())
                .commit());
    BatchEvent failed = createOffsetBatchEvent("inventory.customers", 2, 102L);
    DebeziumException ex =
        assertThrows(
            DebeziumException.class, () -> consumer.handle(createCapturingEvents(List.of(failed))));

    assertTrue(ex.getMessage().contains("changed concurrently"), ex.getMessage());
    verify(failed, never()).commit();
    assertEquals(0, restCatalog.readRecords(offsetTableId).size());
    assertEquals(1, restCatalog.readRecords(tableId("debeziumcdc_inventory_customers")).size());
    assertEquals(filesBefore, restCatalog.listParquetFiles());
  }

  @Test
  void testEngineCannotSaveOffsetsBeforeTheBatchIsMarkedProcessed() throws Exception {
    TableIdentifier offsetTableId = startAtomicOffsetStore(true);
    BatchEvent event = createOffsetBatchEvent("inventory.customers", 1, 102L);
    // e.g. the engine stops between the commit and the marking of the records
    doThrow(new DebeziumException("interrupted")).when(event).commit();
    assertThrows(
        DebeziumException.class, () -> consumer.handle(createCapturingEvents(List.of(event))));

    assertThrows(ExecutionException.class, () -> engineFlush(101L));
    assertEquals("{\"lsn\":102}", readOffset(offsetTableId));
  }

  @Test
  void testAtomicOffsetCommitRequiresOffsetTableInSinkCatalog() throws Exception {
    startAtomicOffsetStore(false);
    BatchEvent event = createOffsetBatchEvent("inventory.customers", 1, 101L);

    DebeziumException ex =
        assertThrows(
            DebeziumException.class, () -> consumer.handle(createCapturingEvents(List.of(event))));

    assertTrue(ex.getMessage().contains("not in the sink catalog"), ex.getMessage());
    assertEquals(0, restCatalog.committedBatches.size());
    verify(event, never()).commit();
  }

  @Test
  void testAtomicOffsetCommitStartupRequirements() {
    when(icebergConfig.multiTableTransaction()).thenReturn(false);
    when(icebergConfig.atomicOffsetCommit()).thenReturn(true);
    when(debeziumConfig.offsetStorage()).thenReturn(IcebergOffsetBackingStore.class.getName());
    when(debeziumConfig.tasksMax()).thenReturn(1);
    consumer.validateMultiTableTransaction();
    assertTrue(consumer.openTransaction() instanceof MultiTableTransaction);

    when(debeziumConfig.tasksMax()).thenReturn(2);
    DebeziumException tasks =
        assertThrows(DebeziumException.class, consumer::validateMultiTableTransaction);
    assertTrue(tasks.getMessage().contains("tasks.max"), tasks.getMessage());

    when(debeziumConfig.offsetStorage())
        .thenReturn("org.apache.kafka.connect.storage.FileOffsetBackingStore");
    DebeziumException storage =
        assertThrows(DebeziumException.class, consumer::validateMultiTableTransaction);
    assertTrue(storage.getMessage().contains("offset.storage"), storage.getMessage());
  }

  /**
   * Enables atomic offset commit with a started offset store.
   *
   * @param inSinkCatalog whether the store uses the catalog of the sink
   * @return the offset table
   */
  private TableIdentifier startAtomicOffsetStore(boolean inSinkCatalog) throws Exception {
    when(icebergConfig.atomicOffsetCommit()).thenReturn(true);
    TableIdentifier offsetTableId = tableId("offsets");
    restCatalog
        .buildTable(
            offsetTableId,
            new Schema(
                Types.NestedField.required(1, "id", Types.StringType.get()),
                Types.NestedField.optional(2, "offset_data", Types.StringType.get()),
                Types.NestedField.optional(3, "record_insert_ts", Types.TimestampType.withZone())))
        .create();

    offsetStore = new IcebergOffsetBackingStore();
    offsetStore.configure(
        new TestWorkerConfig(
            Map.of(
                "name",
                ENGINE_NAME,
                "offset.storage.iceberg.catalog-impl",
                InMemoryCatalog.class.getName(),
                "offset.storage.iceberg.warehouse",
                tempDir.resolve("offset-warehouse").toString(),
                "offset.storage.iceberg.table-namespace",
                NAMESPACE,
                "offset.storage.iceberg.table-name",
                "offsets")));
    if (inSinkCatalog) {
      setField(offsetStore, "icebergCatalog", restCatalog);
    }
    offsetStore.start();
    return offsetTableId;
  }

  /** Flushes an offset the way the Debezium engine does. */
  private void engineFlush(long lsn) throws Exception {
    OffsetStorageWriter writer =
        new OffsetStorageWriter(
            offsetStore,
            ENGINE_NAME,
            KafkaOffsetStoreConverter.jsonConverter(true),
            KafkaOffsetStoreConverter.jsonConverter(false));
    writer.offset(Map.of("server", "testc"), Map.of("lsn", lsn));
    assertTrue(writer.beginFlush());
    writer.doFlush((error, result) -> {}).get();
  }

  private String readOffset(TableIdentifier offsetTableId) throws IOException {
    List<Record> rows = restCatalog.readRecords(offsetTableId);
    assertEquals(1, rows.size());
    try {
      return new ObjectMapper()
          .readTree((String) rows.get(0).getField("offset_data"))
          .get(OFFSET_KEY)
          .asText();
    } catch (JsonProcessingException e) {
      throw new UncheckedIOException(e);
    }
  }

  private long snapshotId(TableIdentifier tableId) {
    return restCatalog.loadTable(tableId).currentSnapshot().snapshotId();
  }

  private static BatchEvent createOffsetBatchEvent(String destination, int id, long lsn) {
    BatchEvent event = createBatchEvent(destination, id, "name-" + id, lsn);
    lenient()
        .when(event.record())
        .thenReturn(
            new SourceRecord(
                Map.of("server", "testc"), Map.of("lsn", lsn), destination, null, null));
    return event;
  }

  /** Runs {@code concurrentChange} just before the first attempt of the next commit. */
  private void onFirstCommitAttempt(Runnable concurrentChange) {
    restCatalog.onCommitAttempt =
        () -> {
          restCatalog.onCommitAttempt = null;
          concurrentChange.run();
        };
  }

  private static TableIdentifier tableId(String name) {
    return TableIdentifier.of(NAMESPACE, name);
  }

  @SuppressWarnings("unchecked")
  private static CapturingEvents<BatchEvent> createCapturingEvents(List<BatchEvent> records) {
    CapturingEvents<BatchEvent> batch = mock(CapturingEvents.class);
    when(batch.records()).thenReturn(records);
    return batch;
  }

  private static BatchEvent createBatchEvent(String destination, int id, String name, long lsn) {
    return createJsonBatchEvent(destination, id, name, "c", lsn, null, null);
  }

  private static BatchEvent createJsonBatchEvent(
      String destination,
      int id,
      String name,
      String op,
      long lsn,
      String extraFieldName,
      String extraFieldValue) {
    String key =
        """
        {"schema":{"type":"struct","fields":[{"type":"int32","optional":false,"field":"id"}],"optional":false},"payload":{"id":%d}}
        """
            .formatted(id);
    String extraSchema =
        (extraFieldName != null)
            ? ",{\"type\":\"string\",\"optional\":true,\"field\":\"%s\"}".formatted(extraFieldName)
            : "";
    String extraPayload =
        (extraFieldName != null) ? ",\"%s\":\"%s\"".formatted(extraFieldName, extraFieldValue) : "";
    String val =
        """
        {"schema":{"type":"struct","fields":[{"type":"int32","optional":false,"field":"id"},{"type":"string","optional":true,"field":"first_name"},{"type":"string","optional":true,"field":"__op"},{"type":"int64","optional":true,"field":"__source_ts_ns"},{"type":"boolean","optional":true,"field":"__deleted"}%s],"optional":false},"payload":{"id":%d,"first_name":"%s","__op":"%s","__source_ts_ns":%d,"__deleted":%s%s}}
        """
            .formatted(extraSchema, id, name, op, lsn, "d".equals(op), extraPayload);

    BatchEvent batchEvent = mock(BatchEvent.class);
    lenient().when(batchEvent.destination()).thenReturn(destination);
    lenient().when(batchEvent.key()).thenReturn(key);
    lenient().when(batchEvent.value()).thenReturn(val);
    return batchEvent;
  }

  private static BatchEvent createConnectBatchEvent(
      String destination, int id, String name, long lsn) {
    org.apache.kafka.connect.data.Schema keySchema =
        SchemaBuilder.struct()
            .field("id", org.apache.kafka.connect.data.Schema.INT32_SCHEMA)
            .build();
    org.apache.kafka.connect.data.Schema valSchema =
        SchemaBuilder.struct()
            .field("id", org.apache.kafka.connect.data.Schema.INT32_SCHEMA)
            .field("first_name", org.apache.kafka.connect.data.Schema.OPTIONAL_STRING_SCHEMA)
            .field("__op", org.apache.kafka.connect.data.Schema.OPTIONAL_STRING_SCHEMA)
            .field("__source_ts_ns", org.apache.kafka.connect.data.Schema.OPTIONAL_INT64_SCHEMA)
            .field("__deleted", org.apache.kafka.connect.data.Schema.OPTIONAL_BOOLEAN_SCHEMA)
            .build();
    Struct keyStruct = new Struct(keySchema).put("id", id);
    Struct valStruct =
        new Struct(valSchema)
            .put("id", id)
            .put("first_name", name)
            .put("__op", "c")
            .put("__source_ts_ns", lsn)
            .put("__deleted", false);
    SourceRecord sourceRecord =
        new SourceRecord(null, null, destination, null, keySchema, keyStruct, valSchema, valStruct);

    BatchEvent batchEvent = mock(BatchEvent.class);
    lenient().when(batchEvent.destination()).thenReturn(destination);
    lenient().when(batchEvent.record()).thenReturn(sourceRecord);
    return batchEvent;
  }

  private static void setField(Object target, String fieldName, Object value) throws Exception {
    Class<?> clazz = target.getClass();
    while (clazz != null) {
      try {
        Field field = clazz.getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(target, value);
        return;
      } catch (NoSuchFieldException e) {
        clazz = clazz.getSuperclass();
      }
    }
    throw new NoSuchFieldException(fieldName);
  }

  /** Lightweight in-memory {@link RESTCatalog} backed by local-disk {@link FileIO}. */
  private static class TestRestCatalog extends RESTCatalog {
    private final Path warehouseDir;
    private final InMemoryCatalog delegate = new InMemoryCatalog();
    final List<List<TableCommit>> committedBatches = new ArrayList<>();
    final Queue<RuntimeException> commitExceptions = new ArrayDeque<>();
    boolean commitThenThrowUnknown = false;
    Runnable onCommitAttempt = null;
    RuntimeException loadFailure = null;

    TestRestCatalog(Path warehouseDir) throws Exception {
      this.warehouseDir = warehouseDir;
      delegate.initialize(
          "test-rest", Map.of(CatalogProperties.WAREHOUSE_LOCATION, warehouseDir.toString()));
      setField(delegate, "io", localFileIO());
    }

    void enqueueCommitFailures(int count, Supplier<RuntimeException> factory) {
      for (int i = 0; i < count; i++) {
        commitExceptions.add(factory.get());
      }
    }

    Set<Path> listDataAndManifestFiles() throws IOException {
      if (!Files.exists(warehouseDir)) {
        return Set.of();
      }
      try (Stream<Path> paths = Files.walk(warehouseDir)) {
        return paths
            .filter(Files::isRegularFile)
            .filter(
                p -> {
                  String name = p.getFileName().toString();
                  return name.endsWith(".parquet")
                      || name.endsWith(".avro")
                      || name.endsWith(".puffin");
                })
            .collect(Collectors.toSet());
      }
    }

    Set<Path> listParquetFiles() throws IOException {
      return listDataAndManifestFiles().stream()
          .filter(p -> p.getFileName().toString().endsWith(".parquet"))
          .collect(Collectors.toSet());
    }

    Set<Path> listAvroFiles() throws IOException {
      return listDataAndManifestFiles().stream()
          .filter(p -> p.getFileName().toString().endsWith(".avro"))
          .collect(Collectors.toSet());
    }

    Set<Path> liveManifestAndListPaths(TableIdentifier tableId) {
      Table table = loadTable(tableId);
      Set<Path> paths = new java.util.HashSet<>();
      table
          .snapshots()
          .forEach(
              s -> {
                if (s.manifestListLocation() != null) {
                  paths.add(toPath(s.manifestListLocation()));
                }
                s.allManifests(table.io()).forEach(m -> paths.add(toPath(m.path())));
              });
      return paths;
    }

    private static Path toPath(String location) {
      return location.startsWith("file:") ? Path.of(URI.create(location)) : Path.of(location);
    }

    List<Record> readRecords(TableIdentifier tableId) throws IOException {
      try (CloseableIterable<Record> iterable = IcebergGenerics.read(loadTable(tableId)).build()) {
        return Lists.newArrayList(iterable);
      }
    }

    @Override
    public void createNamespace(Namespace namespace, Map<String, String> meta) {
      delegate.createNamespace(namespace, meta);
    }

    @Override
    public boolean namespaceExists(Namespace namespace) {
      return delegate.namespaceExists(namespace);
    }

    @Override
    public Table loadTable(TableIdentifier identifier) {
      if (loadFailure != null) {
        throw loadFailure;
      }
      return delegate.loadTable(identifier);
    }

    @Override
    public TableBuilder buildTable(TableIdentifier identifier, Schema schema) {
      return delegate.buildTable(identifier, schema);
    }

    @Override
    public void invalidateTable(TableIdentifier identifier) {
      delegate.invalidateTable(identifier);
    }

    @Override
    public void commitTransaction(List<TableCommit> commits) {
      if (onCommitAttempt != null) {
        onCommitAttempt.run();
      }
      RuntimeException failure = commitExceptions.poll();
      if (failure != null) {
        throw failure;
      }

      List<BaseTable> tables = new ArrayList<>(commits.size());
      List<TableMetadata> current = new ArrayList<>(commits.size());
      List<TableMetadata> updated = new ArrayList<>(commits.size());
      for (TableCommit tc : commits) {
        BaseTable baseTable = (BaseTable) delegate.loadTable(tc.identifier());
        TableMetadata meta = baseTable.operations().current();
        tc.requirements().forEach(r -> r.validate(meta));
        TableMetadata.Builder builder = TableMetadata.buildFrom(meta);
        tc.updates().forEach(u -> u.applyTo(builder));
        tables.add(baseTable);
        current.add(meta);
        updated.add(builder.build());
      }
      for (int i = 0; i < commits.size(); i++) {
        tables.get(i).operations().commit(current.get(i), updated.get(i));
      }
      committedBatches.add(List.copyOf(commits));
      if (commitThenThrowUnknown) {
        throw new CommitStateUnknownException(new RuntimeException("504 after server commit"));
      }
    }

    private static FileIO localFileIO() {
      return new FileIO() {
        private String strip(String path) {
          return path.startsWith("file:") ? Path.of(URI.create(path)).toString() : path;
        }

        @Override
        public InputFile newInputFile(String path) {
          return org.apache.iceberg.Files.localInput(strip(path));
        }

        @Override
        public OutputFile newOutputFile(String path) {
          return org.apache.iceberg.Files.localOutput(strip(path));
        }

        @Override
        public void deleteFile(String path) {
          try {
            Files.deleteIfExists(Path.of(strip(path)));
          } catch (IOException e) {
            throw new UncheckedIOException(e);
          }
        }
      };
    }
  }
}
