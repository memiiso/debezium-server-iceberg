/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.*;

import io.debezium.engine.ChangeEvent;
import io.debezium.engine.DebeziumEngine.RecordCommitter;
import io.debezium.runtime.EngineManifest;
import io.debezium.server.iceberg.batchsizewait.BatchSizeWait;
import io.quarkus.debezium.engine.capture.consumer.ChangeConsumerFactory;
import io.quarkus.debezium.engine.capture.consumer.GeneralChangeConsumerProducer;
import io.quarkus.debezium.engine.capture.consumer.QuarkusChangeConsumer;
import jakarta.enterprise.inject.Instance;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

@SuppressWarnings("unchecked")
class BatchSizeWaitConsumerFactoryTest {

  private final List<String> calls = new ArrayList<>();
  private final List<ChangeEvent<Object, Object>> records =
      List.of(mock(ChangeEvent.class), mock(ChangeEvent.class));

  private QuarkusChangeConsumer debeziumConsumer;
  private GeneralChangeConsumerProducer debeziumProducer;
  private RecordCommitter<ChangeEvent<Object, Object>> committer;
  private BatchSizeWaitConsumerFactory factory;

  @BeforeEach
  void setUp() throws InterruptedException {
    debeziumConsumer = mock(QuarkusChangeConsumer.class);
    ChangeConsumerFactory debeziumFactory = manifest -> debeziumConsumer;
    debeziumProducer = mock(GeneralChangeConsumerProducer.class);
    when(debeziumProducer.produce()).thenReturn(debeziumFactory);

    committer = mock(RecordCommitter.class);
    doAnswer(inv -> calls.add("markProcessed")).when(committer).markProcessed(any());
    doAnswer(inv -> calls.add("markBatchFinished")).when(committer).markBatchFinished();
    // mimics Debezium's RoutedQuarkusChangeConsumer: handle, mark records, finish batch
    doAnswer(
            inv -> {
              calls.add("handle");
              for (ChangeEvent<Object, Object> r : records) {
                committer.markProcessed(r);
              }
              committer.markBatchFinished();
              return null;
            })
        .when(debeziumConsumer)
        .handleBatch(any(), any());

    BatchSizeWait batchSizeWait = mock(BatchSizeWait.class);
    doAnswer(inv -> calls.add("waitMs:" + inv.getArgument(0)))
        .when(batchSizeWait)
        .waitMs(anyInt(), anyInt());
    Instance<BatchSizeWait> batchSizeWaits = mock(Instance.class);
    when(batchSizeWaits.select(any())).thenReturn(batchSizeWaits);
    when(batchSizeWaits.get()).thenReturn(batchSizeWait);

    factory = new BatchSizeWaitConsumerFactory();
    factory.config = mock(BatchConfig.class);
    factory.batchSizeWaits = batchSizeWaits;
    when(factory.config.batchSizeWaitName()).thenReturn("MaxBatchSizeWait");
  }

  private QuarkusChangeConsumer consumer() {
    return factory.produce(debeziumProducer).get(new EngineManifest("default"));
  }

  @Test
  void waitsAfterOffsetCommit() throws InterruptedException {
    consumer().handleBatch(records, committer);
    assertEquals(
        List.of("handle", "markProcessed", "markProcessed", "markBatchFinished", "waitMs:2"),
        calls);
  }

  @Test
  void skipsWaitWhenBatchFails() throws InterruptedException {
    doThrow(new IllegalStateException("boom")).when(debeziumConsumer).handleBatch(any(), any());
    assertThrows(IllegalStateException.class, () -> consumer().handleBatch(records, committer));
    assertFalse(calls.contains("waitMs:2"));
  }

  @Test
  void returnsNullWhenDebeziumFactoryIsNull() {
    when(debeziumProducer.produce()).thenReturn(null);
    assertNull(factory.produce(debeziumProducer));
  }

  @Test
  void delegatesTombstoneSupport() {
    when(debeziumConsumer.supportsTombstoneEvents()).thenReturn(false);
    assertFalse(consumer().supportsTombstoneEvents());
    when(debeziumConsumer.supportsTombstoneEvents()).thenReturn(true);
    assertTrue(consumer().supportsTombstoneEvents());
  }
}
