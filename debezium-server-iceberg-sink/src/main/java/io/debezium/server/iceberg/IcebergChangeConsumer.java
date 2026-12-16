/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg;

import io.debezium.DebeziumException;
import io.debezium.runtime.BatchEvent;
import io.debezium.runtime.CapturingEvents;
import io.debezium.server.api.DebeziumServerConsumer;
import io.debezium.server.iceberg.converter.EventConverter;
import io.debezium.server.iceberg.converter.JsonEventConverter;
import io.debezium.server.iceberg.converter.StructEventConverter;
import io.debezium.server.iceberg.converter.geospatial.GeospatialTypes;
import io.debezium.server.iceberg.mapper.IcebergTableMapper;
import io.debezium.server.iceberg.offset.IcebergOffsetBackingStore;
import io.debezium.server.iceberg.tableoperator.IcebergTableOperator;
import io.debezium.server.iceberg.transaction.BatchTransaction;
import io.debezium.server.iceberg.transaction.MultiTableTransaction;
import io.debezium.server.iceberg.transaction.SingleTableTransaction;
import io.debezium.util.Clock;
import io.debezium.util.Strings;
import io.debezium.util.Threads;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.Dependent;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.inject.Named;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.relocated.com.google.common.base.Throwables;
import org.apache.iceberg.relocated.com.google.common.util.concurrent.Uninterruptibles;
import org.apache.iceberg.rest.RESTCatalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/**
 * Implementation of the consumer that delivers the messages to iceberg tables.
 *
 * @author Ismail Simsek
 */
@Named("iceberg")
@Dependent
public class IcebergChangeConsumer implements DebeziumServerConsumer<CapturingEvents<BatchEvent>> {

  protected static final Duration LOG_INTERVAL = Duration.ofMinutes(15);
  private static final Logger LOGGER = LoggerFactory.getLogger(IcebergChangeConsumer.class);
  protected final Clock clock = Clock.system();
  final Configuration hadoopConf = new Configuration();
  protected long consumerStart = clock.currentTimeInMillis();
  protected long numConsumedEvents = 0;
  protected Threads.Timer logTimer = Threads.timer(clock, LOG_INTERVAL);
  protected static String keyValueChangeEventFormat;

  Catalog icebergCatalog;
  @Inject IcebergTableOperator icebergTableOperator;
  @Inject GlobalConfig config;

  @Inject @Any Instance<IcebergTableMapper> tableMappers;
  IcebergTableMapper tableMapper;
  private int numConcurrentUploads;
  private int concurrentUploadsTimeoutMinutes;
  ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
  private Semaphore concurrencyLimiter;

  @PostConstruct
  void connect() {
    config.debezium().validateTemporalPrecisionMode();
    GeospatialTypes.validateConfig(config.iceberg());

    JsonEventConverter.initializeStaticSerdes();
    keyValueChangeEventFormat = config.debezium().keyValueChangeEventFormat();
    LOGGER.info(
        "IcebergChangeConsumer is configured to use the '{}' format for processing events.",
        keyValueChangeEventFormat);
    // pass iceberg properties to iceberg and hadoop
    config.iceberg().icebergConfigs().forEach(this.hadoopConf::set);

    icebergCatalog =
        CatalogUtil.buildIcebergCatalog(
            config.iceberg().catalogName(), config.iceberg().icebergConfigs(), hadoopConf);
    if (useMultiTableTransaction()) {
      validateMultiTableTransaction();
    }
    tableMapper = IcebergUtil.selectInstance(tableMappers, config.iceberg().tableMapper());

    this.numConcurrentUploads = config.batch().concurrentUploads();
    this.concurrentUploadsTimeoutMinutes = config.batch().concurrentUploadsTimeoutMinutes();

    // Initialize the semaphore for parallel processing
    if (numConcurrentUploads > 1) {
      this.concurrencyLimiter = new Semaphore(numConcurrentUploads);
      LOGGER.info("Parallel uploads enabled with concurrency limit: {}", numConcurrentUploads);
    }
  }

  @PreDestroy
  void close() {
    try {
      LOGGER.info("Shutting down executor service.");
      executor.shutdown();
      if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
        LOGGER.warn("Executor service did not terminate in 30 seconds. Forcing shutdown.");
        executor.shutdownNow();
      }
    } catch (InterruptedException e) {
      LOGGER.warn("Interrupted while shutting down executor service.");
      executor.shutdownNow();
      Thread.currentThread().interrupt();
    }
  }

  @Override
  public void handle(CapturingEvents<BatchEvent> events) throws InterruptedException {
    Map<TableIdentifier, List<EventConverter>> result = groupByTable(events);

    // set when the offsets of the batch are committed in the same transaction as its data
    IcebergOffsetBackingStore atomicOffsetStore = null;

    // consume list of events for each destination table
    if (!result.isEmpty()) {
      // The engine interrupts this thread on stop: write the batch on another thread and wait
      // through the interrupt, so it isn't aborted after some of its tables are committed.
      Future<IcebergOffsetBackingStore> batch =
          executor.submit(withMdc(() -> writeBatch(events.records(), result)));
      try {
        // restores the interrupt flag when done, so the engine keeps stopping
        atomicOffsetStore = Uninterruptibles.getUninterruptibly(batch);
      } catch (ExecutionException e) {
        Throwables.throwIfUnchecked(e.getCause());
        throw new DebeziumException("Failed to write the batch", e.getCause());
      }
    }

    for (BatchEvent record : events.records()) {
      LOGGER.trace("Processed event '{}'", record);
      record.commit();
    }
    if (atomicOffsetStore != null) {
      atomicOffsetStore.endAtomicCommit();
    }
    this.logConsumerProgress(events.records().size());
  }

  /**
   * Filters skipped heartbeat events and groups the events by mapped TableIdentifier (per iceberg
   * table).
   */
  private Map<TableIdentifier, List<EventConverter>> groupByTable(
      CapturingEvents<BatchEvent> events) {
    final boolean skipHeartbeats = config.debezium().topicHeartbeatSkipConsuming();
    final Map<String, TableIdentifier> destinationCache = new HashMap<>();
    return events.records().stream()
        .filter(
            (BatchEvent e) ->
                !(skipHeartbeats && config.debezium().isHeartbeatTopic(e.destination())))
        .map(
            (BatchEvent e) -> {
              return switch (keyValueChangeEventFormat) {
                case "json" -> new JsonEventConverter(e, config);
                case "connect" -> new StructEventConverter(e, config);
                default ->
                    throw new DebeziumException("Unsupported format:" + keyValueChangeEventFormat);
              };
            })
        .collect(
            Collectors.groupingBy(
                e -> destinationCache.computeIfAbsent(e.destination(), this::mapDestination),
                LinkedHashMap::new,
                Collectors.toList()));
  }

  /**
   * Writes and commits the batch to its destination tables.
   *
   * @param records all the records of the batch, their offsets are committed with the data when
   *     atomic offset commit is enabled
   * @return the offset store when the offsets of the batch were committed with its data, else null
   */
  private IcebergOffsetBackingStore writeBatch(
      List<BatchEvent> records, Map<TableIdentifier, List<EventConverter>> eventsByTable)
      throws Exception {
    IcebergOffsetBackingStore atomicOffsetStore = null;
    try (BatchTransaction tx = openTransaction()) {
      if (numConcurrentUploads > 1) {
        this.processTablesInParallel(eventsByTable, tx);
      } else {
        this.processTablesSequentially(eventsByTable, tx);
      }
      if (config.iceberg().atomicOffsetCommit()) {
        atomicOffsetStore = startedOffsetStore();
        atomicOffsetStore.stageOffsets(
            tx, icebergCatalog, records.stream().map(BatchEvent::record).toList());
      }
      tx.commit();
    }
    return atomicOffsetStore;
  }

  /** Wraps the task to run with the caller's MDC, so the connector log context is kept. */
  private static <T> Callable<T> withMdc(Callable<T> task) {
    Map<String, String> loggingContext = MDC.getCopyOfContextMap();
    return () -> {
      if (loggingContext != null) {
        MDC.setContextMap(loggingContext);
      }
      try {
        return task.call();
      } finally {
        MDC.clear();
      }
    };
  }

  protected BatchTransaction openTransaction() {
    if (useMultiTableTransaction()) {
      return new MultiTableTransaction((RESTCatalog) icebergCatalog);
    }
    return SingleTableTransaction.INSTANCE;
  }

  /** Atomic offset commit is a multi-table transaction including the offset table. */
  private boolean useMultiTableTransaction() {
    return config.iceberg().multiTableTransaction() || config.iceberg().atomicOffsetCommit();
  }

  void validateMultiTableTransaction() {
    if (!(icebergCatalog instanceof RESTCatalog)) {
      throw new DebeziumException(
          "Multi-table transaction (debezium.sink.iceberg.multi-table-transaction=true or debezium.sink.iceberg.atomic-offset-commit=true) requires a RESTCatalog, but found: "
              + (icebergCatalog == null ? "null" : icebergCatalog.getClass().getName()));
    }
    if (!config.iceberg().atomicOffsetCommit()) {
      LOGGER.info(
          "Multi-table transaction enabled; ensure Debezium synchronous offset commits are configured "
              + "(e.g., AlwaysCommitOffsetPolicy or offset.flush.interval.ms=0) to minimize replay duplicates on restart.");
      return;
    }
    if (!IcebergOffsetBackingStore.class.getName().equals(config.debezium().offsetStorage())) {
      throw new DebeziumException(
          "Atomic offset commit (debezium.sink.iceberg.atomic-offset-commit=true) requires `debezium.source.offset.storage` to be "
              + IcebergOffsetBackingStore.class.getName());
    }
    // concurrent tasks would commit the single offset row concurrently
    if (config.debezium().tasksMax() > 1) {
      throw new DebeziumException(
          "Atomic offset commit (debezium.sink.iceberg.atomic-offset-commit=true) requires a single connector task, but `debezium.source.tasks.max` is "
              + config.debezium().tasksMax());
    }
    LOGGER.info("Atomic offset commit enabled, data and offsets are committed in one transaction");
  }

  private IcebergOffsetBackingStore startedOffsetStore() {
    return IcebergOffsetBackingStore.started()
        .orElseThrow(() -> new DebeziumException("Iceberg offset storage is not started!"));
  }

  /**
   * Processes events for each destination table sequentially in a single thread.
   *
   * @param eventsByTable A map where keys are destination table identifiers and values are lists of
   *     events for that table.
   * @param tx Active batch transaction.
   */
  private void processTablesSequentially(
      Map<TableIdentifier, List<EventConverter>> eventsByTable, BatchTransaction tx) {
    for (Map.Entry<TableIdentifier, List<EventConverter>> tableEvents : eventsByTable.entrySet()) {
      Table icebergTable =
          tx.enlist(
              tableEvents.getKey(),
              this.loadIcebergTable(tableEvents.getKey(), tableEvents.getValue().get(0)));
      icebergTableOperator.addToTable(icebergTable, tableEvents.getValue(), tx);
    }
  }

  /**
   * Processes events for each destination table in parallel using a virtual thread pool.
   *
   * @param eventsByTable A map where keys are destination table identifiers and values are lists of
   *     events for that table.
   * @param tx Active batch transaction.
   */
  private void processTablesInParallel(
      Map<TableIdentifier, List<EventConverter>> eventsByTable, BatchTransaction tx)
      throws InterruptedException {
    List<Callable<Void>> tasks = new ArrayList<>();
    for (Map.Entry<TableIdentifier, List<EventConverter>> tableEvents : eventsByTable.entrySet()) {
      tasks.add(
          () -> {
            boolean acquired = false;
            try {
              // Acquire a permit from the Semaphore to enforce the concurrency limit.
              LOGGER.trace(
                  "Task for destination '{}' waiting for permit. Available: {}",
                  tableEvents.getKey(),
                  concurrencyLimiter.availablePermits());
              concurrencyLimiter.acquire();
              acquired = true;
              LOGGER.debug(
                  "Task for destination '{}' acquired permit. Starting processing.",
                  tableEvents.getKey());

              Table icebergTable =
                  tx.enlist(
                      tableEvents.getKey(),
                      this.loadIcebergTable(tableEvents.getKey(), tableEvents.getValue().get(0)));
              icebergTableOperator.addToTable(icebergTable, tableEvents.getValue(), tx);
              return null; // Callable must return a value
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt(); // Restore interrupted status
              LOGGER.warn("Task for destination '{}' was interrupted.", tableEvents.getKey(), e);
              throw e;
            } catch (Exception e) {
              // Log and rethrow. This will be wrapped in an ExecutionException by the Future.
              LOGGER.error("Task for destination '{}' failed.", tableEvents.getKey(), e);
              throw e;
            } finally {
              // Always release the permit if acquired, even if an exception occurred.
              if (acquired) {
                concurrencyLimiter.release();
                LOGGER.trace(
                    "Task for destination '{}' released permit. Available: {}",
                    tableEvents.getKey(),
                    concurrencyLimiter.availablePermits());
              }
            }
          });
    }

    LOGGER.debug("Invoking {} parallel tasks and waiting for completion...", tasks.size());
    try {
      // Invoke all tasks and wait for them to complete, with a timeout.
      List<Future<Void>> futures =
          executor.invokeAll(tasks, concurrentUploadsTimeoutMinutes, TimeUnit.MINUTES);

      // Track failures and re-throw to prevent silent data loss.
      // Without this, a failed parallel task is only logged: the loop exits normally,
      // Debezium considers the batch successful, and commits the source offset.
      // The data for the failed table is permanently lost.
      boolean hasFailures = false;
      DebeziumException firstException = null;
      int failureCount = 0;

      // Check the status of each task
      for (Future<Void> future : futures) {
        try {
          // future.get() will throw an exception if the task failed or was cancelled.
          future.get();
        } catch (CancellationException e) {
          hasFailures = true;
          failureCount++;
          LOGGER.error("A task was cancelled, likely due to timeout.", e);
          if (firstException == null) {
            firstException = new DebeziumException("Task cancelled due to timeout", e);
          }
        } catch (ExecutionException e) {
          hasFailures = true;
          failureCount++;
          // The original exception from the Callable is wrapped in ExecutionException
          LOGGER.error(
              "A task failed with an exception: {}", e.getCause().getMessage(), e.getCause());
          if (firstException == null) {
            firstException =
                new DebeziumException("Parallel table processing failed", e.getCause());
          }
        }
      }

      // Re-throw if any task failed: prevents Debezium from committing the source offset
      // when at least one table write did not succeed. The whole batch is retried, which
      // is the correct behavior since offsets are committed at batch granularity.
      if (hasFailures) {
        LOGGER.error(
            "CRITICAL: {} out of {} parallel tasks failed. Aborting batch to prevent data loss.",
            failureCount,
            tasks.size());
        throw firstException;
      }
      LOGGER.debug("All parallel tasks have been processed.");

    } catch (InterruptedException e) {
      LOGGER.warn("Main thread interrupted while waiting for tasks to complete.", e);
      Thread.currentThread().interrupt();
      throw e;
    }
  }

  /**
   * @param tableId iceberg table identifier
   * @param sampleEvent sample debezium event. event schema used to create iceberg table when table
   *     not found
   * @return iceberg table, throws RuntimeException when table not found, and it's not possible to
   *     create it
   */
  public Table loadIcebergTable(TableIdentifier tableId, EventConverter sampleEvent) {
    return IcebergUtil.loadIcebergTable(icebergCatalog, tableId)
        .orElseGet(() -> this.createIcebergTable(tableId, sampleEvent));
  }

  private Table createIcebergTable(TableIdentifier tableId, EventConverter sampleEvent) {
    if (!config.debezium().eventSchemaEnabled()
        && !Objects.equals(config.debezium().keyValueChangeEventFormat(), "connect")) {
      throw new RuntimeException(
          "Table '"
              + tableId
              + "' not found! "
              + "Set `debezium.format.value.schemas.enable` to true to create tables automatically!");
    }
    try {
      final Schema schema;
      final SortOrder sortOrder;
      if (!config.iceberg().createIdentifierFields()) {
        LOGGER.warn(
            "Creating identifier fields is disabled, creating schema without identifier fields!");
        schema = sampleEvent.icebergSchema(false);
        sortOrder = SortOrder.unsorted();
      } else if (config.iceberg().nestedAsVariant()) {
        LOGGER.warn(
            "Identifier fields are not supported when data consumed to variant fields, creating schema without identifier fields!");
        schema = sampleEvent.icebergSchema(false);
        sortOrder = SortOrder.unsorted();
      } else if (sampleEvent.isSchemaChangeEvent()) {
        // Check if the message is a schema change event (DDL statement).
        // Schema change events are identified by the presence of "ddl", "databaseName",
        // and "tableChanges" fields.
        // "schema change topic"
        // https://debezium.io/documentation/reference/3.0/connectors/mysql.html#mysql-schema-change-topic
        LOGGER.warn(
            "Creating schema change topic/table without identifier fields for append-only mode.");
        schema = sampleEvent.icebergSchema(false);
        sortOrder = SortOrder.unsorted();
      } else if (config.debezium().isHeartbeatTopic(sampleEvent.destination())) {
        schema = sampleEvent.icebergSchema(false);
        sortOrder = SortOrder.unsorted();
      } else {
        schema = sampleEvent.icebergSchema(true);
        sortOrder = sampleEvent.sortOrder(schema);
      }

      final List<String> partitionByOptions =
          config.iceberg().partitionByForTable(sampleEvent.destination());
      final boolean isTableSpecific =
          config.iceberg().isPartitionByTableSpecific(sampleEvent.destination());
      PartitionSpec spec =
          IcebergUtil.createPartitionSpec(schema, partitionByOptions, isTableSpecific);

      // for backward compatibility, to be removed and set to "3" with one of the next
      // releases
      // Format 3 will be used when variant data type is used
      final String tableFormatVersion =
          config.iceberg().nestedAsVariant() ? "3" : config.iceberg().formatVersion();
      return IcebergUtil.createIcebergTable(
          icebergCatalog,
          tableId,
          schema,
          spec,
          sortOrder,
          config.iceberg().writeFormat(),
          tableFormatVersion);
    } catch (Exception e) {
      throw new DebeziumException(
          "Failed to create table from debezium event table:"
              + tableId
              + " Error:"
              + e.getMessage(),
          e);
    }
  }

  /**
   * periodically log number of events consumed
   *
   * @param numUploadedEvents number of events consumed
   */
  protected void logConsumerProgress(long numUploadedEvents) {
    numConsumedEvents += numUploadedEvents;
    if (logTimer.expired()) {
      LOGGER.info(
          "Consumed {} records after {}",
          numConsumedEvents,
          Strings.duration(clock.currentTimeInMillis() - consumerStart));
      numConsumedEvents = 0;
      consumerStart = clock.currentTimeInMillis();
      logTimer = Threads.timer(clock, LOG_INTERVAL);
    }
  }

  public TableIdentifier mapDestination(String destination) {
    return tableMapper.mapDestination(destination);
  }
}
