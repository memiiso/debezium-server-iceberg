/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg;

import io.debezium.engine.ChangeEvent;
import io.debezium.engine.DebeziumEngine.RecordCommitter;
import io.debezium.server.iceberg.batchsizewait.BatchSizeWait;
import io.quarkus.debezium.engine.capture.consumer.ChangeConsumerFactory;
import io.quarkus.debezium.engine.capture.consumer.GeneralChangeConsumerProducer;
import io.quarkus.debezium.engine.capture.consumer.QuarkusChangeConsumer;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.context.Dependent;
import jakarta.enterprise.inject.Alternative;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.interceptor.Interceptor;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Runs {@link BatchSizeWait} between batches: after the offset commit, before the next poll.
 *
 * <p>Order per batch: {@code IcebergChangeConsumer.handle()} (Iceberg commit) → {@code
 * committer.markBatchFinished()} (offset commit) → {@link BatchSizeWait#waitMs} → next poll.
 *
 * <p>The sink SPI has no hook after {@code markBatchFinished()}, so this class replaces Debezium's
 * {@link ChangeConsumerFactory} with one that wraps Debezium's own consumer.
 */
@ApplicationScoped
public class BatchSizeWaitConsumerFactory {

  // Config holding `debezium.sink.batch.batch-size-wait`, e.g. "MaxBatchSizeWait".
  @Inject BatchConfig config;

  // All BatchSizeWait beans (NoBatchSizeWait, MaxBatchSizeWait); one is picked by name below.
  @Inject @Any Instance<BatchSizeWait> batchSizeWaits;

  // @Alternative + @Priority makes Quarkus inject this ChangeConsumerFactory into DebeziumFactory
  // instead of the one from GeneralChangeConsumerProducer.produce(). Debezium itself is unchanged.
  @Produces
  @Dependent
  @Alternative
  @Priority(Interceptor.Priority.APPLICATION)
  public ChangeConsumerFactory produce(GeneralChangeConsumerProducer debeziumProducer) {
    // Debezium's default factory (DefaultChangeConsumerFactory); null if no @Capturing handler.
    ChangeConsumerFactory debeziumFactory = debeziumProducer.produce();
    if (debeziumFactory == null) {
      return null;
    }

    // Pick the configured strategy, e.g. batch-size-wait=MaxBatchSizeWait → MaxBatchSizeWait bean.
    BatchSizeWait batchSizeWait =
        IcebergUtil.selectInstance(batchSizeWaits, config.batchSizeWaitName());
    // Validate its settings once at startup, e.g. wait-interval-ms must be < max-wait-ms.
    batchSizeWait.initizalize();

    // Called by DebeziumFactory once per engine (manifest id e.g. "default").
    return manifest -> {
      // NOT IcebergChangeConsumer: Debezium's anonymous consumer from DefaultChangeConsumerFactory,
      // which reaches IcebergChangeConsumer via ChangeConsumerHolder and calls markBatchFinished().
      QuarkusChangeConsumer debeziumConsumer = debeziumFactory.get(manifest);

      // Thin wrapper the engine calls instead of debeziumConsumer, adding the wait at the end.
      return new QuarkusChangeConsumer() {
        @Override
        public void handleBatch(
            List<ChangeEvent<Object, Object>> records,
            RecordCommitter<ChangeEvent<Object, Object>> committer)
            throws InterruptedException {
          // Start time, so the wait strategy gets this batch's processing time in ms.
          Instant start = Instant.now();
          // Runs the whole batch in Debezium (debezium-quarkus-engine / debezium-server-core 3.7):
          //   DefaultChangeConsumerFactory.get(manifest).handleBatch(records, committer)
          //   └─ RoutedQuarkusChangeConsumer.handle(manifest, records, committer)
          //      ├─ AllDestinationsChangeConsumer.handle(...)  records → BatchEvent(committer)
          //      │  └─ @Capturing DefaultChangeConsumer.handleBatch(events)
          //      │     └─ ChangeConsumerHolder.get().handle(events)  → IcebergChangeConsumer
          //      │        ├─ tx.commit()                          Iceberg data commit
          //      │        └─ record.commit()                      → committer.markProcessed(record)
          //      └─ committer.markBatchFinished()                 offset commit, done by Debezium
          // So do NOT call committer.markBatchFinished() here; it already ran for this batch.
          debeziumConsumer.handleBatch(records, committer);
          // Reached only if the batch and offset commit succeeded (exceptions skip it), e.g.
          // MaxBatchSizeWait sleeps until the queue holds max.batch.size events; then the engine
          // polls the next batch.
          batchSizeWait.waitMs(
              records.size(), (int) Duration.between(start, Instant.now()).toMillis());
        }

        @Override
        public boolean supportsTombstoneEvents() {
          // Keep Debezium's answer: a CapturingTombstoneEvents bean if present, else true.
          return debeziumConsumer.supportsTombstoneEvents();
        }
      };
    };
  }
}
