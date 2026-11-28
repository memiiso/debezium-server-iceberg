/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.debezium.runtime.BatchEvent;
import io.debezium.runtime.CapturingEvents;
import io.debezium.server.iceberg.batchsizewait.NoBatchSizeWait;
import io.debezium.server.iceberg.converter.EventConverter;
import io.debezium.server.iceberg.converter.JsonEventConverter;
import io.debezium.server.iceberg.mapper.DefaultIcebergTableMapper;
import io.debezium.server.iceberg.tableoperator.IcebergTableOperator;
import java.lang.reflect.Field;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Semaphore;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

/** Unit tests for grouping batch events by mapped {@link TableIdentifier} (#761). */
class IcebergChangeConsumerGroupByTableTest {

  private static final String NAMESPACE = "default";

  private IcebergConfig icebergConfig;
  private DebeziumConfig debeziumConfig;
  private Catalog catalog;
  private IcebergTableOperator tableOperator;
  private IcebergChangeConsumer consumer;

  @BeforeEach
  void setUp() throws Exception {
    icebergConfig = mock(IcebergConfig.class);
    debeziumConfig = mock(DebeziumConfig.class);
    GlobalConfig globalConfig = mock(GlobalConfig.class);

    lenient().when(globalConfig.iceberg()).thenReturn(icebergConfig);
    lenient().when(globalConfig.debezium()).thenReturn(debeziumConfig);
    lenient().when(globalConfig.batch()).thenReturn(mock(BatchConfig.class));

    lenient().when(icebergConfig.namespace()).thenReturn(NAMESPACE);
    lenient().when(icebergConfig.tablePrefix()).thenReturn(Optional.of("debeziumcdc_"));
    lenient().when(icebergConfig.destinationRegexp()).thenReturn(Optional.of("_shard\\d+"));
    lenient().when(icebergConfig.destinationRegexpReplace()).thenReturn(Optional.of(""));

    lenient().when(debeziumConfig.topicHeartbeatSkipConsuming()).thenReturn(true);

    JsonEventConverter.initializeStaticSerdes();

    DefaultIcebergTableMapper mapper = new DefaultIcebergTableMapper();
    Field configField = DefaultIcebergTableMapper.class.getDeclaredField("config");
    configField.setAccessible(true);
    configField.set(mapper, globalConfig);

    catalog = mock(Catalog.class);
    tableOperator = mock(IcebergTableOperator.class);

    consumer = new IcebergChangeConsumer();
    consumer.config = globalConfig;
    consumer.icebergCatalog = catalog;
    consumer.icebergTableOperator = tableOperator;
    consumer.tableMapper = mapper;
    consumer.batchSizeWait = new NoBatchSizeWait();
    setField(consumer, "numConcurrentUploads", 1);
    setField(consumer, "concurrentUploadsTimeoutMinutes", 5);
    IcebergChangeConsumer.keyValueChangeEventFormat = "json";
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 4})
  @SuppressWarnings("unchecked")
  void testMultipleTopicsMappedToSameTableCommittedOncePerBatch(int concurrentUploads)
      throws Exception {
    if (concurrentUploads > 1) {
      setField(consumer, "numConcurrentUploads", concurrentUploads);
      setField(consumer, "concurrencyLimiter", new Semaphore(concurrentUploads));
    }

    TableIdentifier expectedId = TableIdentifier.of(NAMESPACE, "debeziumcdc_inventory_orders");
    Table mockTable = mock(Table.class);
    when(catalog.loadTable(expectedId)).thenReturn(mockTable);

    BatchEvent shard1 = createBatchEvent("inventory.orders_shard1", 1);
    BatchEvent shard2 = createBatchEvent("inventory.orders_shard2", 2);

    consumer.handle(createCapturingEvents(List.of(shard1, shard2)));

    ArgumentCaptor<List<EventConverter>> eventsCaptor = ArgumentCaptor.forClass(List.class);
    verify(tableOperator, times(1)).addToTable(any(Table.class), eventsCaptor.capture());
    assertEquals(2, eventsCaptor.getValue().size());
    verify(shard1, times(1)).commit();
    verify(shard2, times(1)).commit();
  }

  @Test
  void testEmptyAndHeartbeatOnlyBatchCommitsOffsetsWithoutTableWrites() throws Exception {
    when(debeziumConfig.isHeartbeatTopic("__debezium-heartbeat.testc")).thenReturn(true);

    consumer.handle(createCapturingEvents(List.of()));

    BatchEvent heartbeat = createBatchEvent("__debezium-heartbeat.testc", 1);
    consumer.handle(createCapturingEvents(List.of(heartbeat)));

    verify(tableOperator, never()).addToTable(any(Table.class), anyList());
    verify(heartbeat, times(1)).commit();
  }

  @SuppressWarnings("unchecked")
  private static CapturingEvents<BatchEvent> createCapturingEvents(List<BatchEvent> records) {
    CapturingEvents<BatchEvent> batch = mock(CapturingEvents.class);
    when(batch.records()).thenReturn(records);
    return batch;
  }

  private static BatchEvent createBatchEvent(String destination, int id) {
    String key =
        "{\"schema\":{\"type\":\"struct\",\"fields\":[{\"type\":\"int32\",\"optional\":false,\"field\":\"id\"}],\"optional\":false},\"payload\":{\"id\":"
            + id
            + "}}";
    String val =
        "{\"schema\":{\"type\":\"struct\",\"fields\":[{\"type\":\"int32\",\"optional\":false,\"field\":\"id\"}],\"optional\":false},\"payload\":{\"id\":"
            + id
            + "}}";
    BatchEvent event = mock(BatchEvent.class);
    lenient().when(event.destination()).thenReturn(destination);
    lenient().when(event.key()).thenReturn(key);
    lenient().when(event.value()).thenReturn(val);
    return event;
  }

  private static void setField(Object target, String fieldName, Object value) throws Exception {
    Field field = target.getClass().getDeclaredField(fieldName);
    field.setAccessible(true);
    field.set(target, value);
  }
}
