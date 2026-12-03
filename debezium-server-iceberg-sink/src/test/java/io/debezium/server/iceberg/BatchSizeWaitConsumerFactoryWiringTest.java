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
import static org.mockito.Mockito.*;

import io.debezium.embedded.EmbeddedEngineChangeEvent;
import io.debezium.engine.ChangeEvent;
import io.debezium.engine.DebeziumEngine.RecordCommitter;
import io.debezium.runtime.BatchEvent;
import io.debezium.runtime.CapturingEvents;
import io.debezium.runtime.EngineManifest;
import io.debezium.server.api.DebeziumServerConsumer;
import io.debezium.server.iceberg.batchsizewait.BatchSizeWait;
import io.quarkus.debezium.engine.capture.consumer.ChangeConsumerFactory;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.context.Dependent;
import jakarta.inject.Inject;
import jakarta.inject.Named;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Verifies that Quarkus uses {@link BatchSizeWaitConsumerFactory} instead of Debezium's. */
@QuarkusTest
@TestProfile(BatchSizeWaitConsumerFactoryWiringTest.TestProfile.class)
class BatchSizeWaitConsumerFactoryWiringTest {

  static final String SINK = "batch-size-wait-test";
  static final String WAIT = "RecordingBatchSizeWait";

  @Inject ChangeConsumerFactory factory;
  @Inject Recorder recorder;

  @Test
  @SuppressWarnings("unchecked")
  void waitRunsAfterOffsetCommit() throws InterruptedException {
    recorder.clear();
    EmbeddedEngineChangeEvent<Object, Object, ?> event = mock(EmbeddedEngineChangeEvent.class);
    when(event.destination()).thenReturn("testc.inventory.customers");
    RecordCommitter<ChangeEvent<Object, Object>> committer = mock(RecordCommitter.class);
    doAnswer(inv -> recorder.add("markProcessed")).when(committer).markProcessed(any());
    doAnswer(inv -> recorder.add("markBatchFinished")).when(committer).markBatchFinished();

    factory.get(new EngineManifest("default")).handleBatch(List.of(event), committer);

    assertEquals(
        List.of("handle", "markProcessed", "markBatchFinished", "waitMs:1"), recorder.events());
  }

  @ApplicationScoped
  public static class Recorder {
    private final List<String> events = new ArrayList<>();

    public boolean add(String event) {
      return events.add(event);
    }

    public void clear() {
      events.clear();
    }

    public List<String> events() {
      return List.copyOf(events);
    }
  }

  @Named(SINK)
  @ApplicationScoped
  public static class RecordingConsumer
      implements DebeziumServerConsumer<CapturingEvents<BatchEvent>> {
    @Inject Recorder recorder;

    @Override
    public void handle(CapturingEvents<BatchEvent> batch) {
      recorder.add("handle");
      batch.records().forEach(BatchEvent::commit);
    }
  }

  @Named(WAIT)
  @Dependent
  public static class RecordingBatchSizeWait implements BatchSizeWait {
    @Inject Recorder recorder;

    @Override
    public void waitMs(Integer numRecordsProcessed, Integer processingTimeMs) {
      recorder.add("waitMs:" + numRecordsProcessed);
    }
  }

  public static class TestProfile implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of(
          "debezium.sink.type", SINK,
          "debezium.sink.batch.batch-size-wait", WAIT,
          "quarkus.log.level", "ERROR");
    }
  }
}
