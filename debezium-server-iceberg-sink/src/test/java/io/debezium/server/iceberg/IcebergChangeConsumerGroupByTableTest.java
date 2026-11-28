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
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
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
import io.debezium.server.iceberg.transaction.BatchTransaction;
import java.lang.reflect.Field;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Semaphore;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.AfterEach;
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
  private DefaultIcebergTableMapper tableMapper;
  private IcebergChangeConsumer consumer;
  private String previousFormat;

  @BeforeEach
  void setUp() throws Exception {
    previousFormat = IcebergChangeConsumer.keyValueChangeEventFormat;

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

    DefaultIcebergTableMapper realMapper = new DefaultIcebergTableMapper();
    Field configField = DefaultIcebergTableMapper.class.getDeclaredField("config");
    configField.setAccessible(true);
    configField.set(realMapper, globalConfig);
    tableMapper = spy(realMapper);

    catalog = mock(Catalog.class);
    tableOperator = mock(IcebergTableOperator.class);

    consumer = new IcebergChangeConsumer();
    consumer.config = globalConfig;
    consumer.icebergCatalog = catalog;
    consumer.icebergTableOperator = tableOperator;
    consumer.tableMapper = tableMapper;
    consumer.batchSizeWait = new NoBatchSizeWait();
    setField(consumer, "numConcurrentUploads", 1);
    setField(consumer, "concurrentUploadsTimeoutMinutes", 5);
    IcebergChangeConsumer.keyValueChangeEventFormat = "json";
  }

  @AfterEach
  void tearDown() {
    IcebergChangeConsumer.keyValueChangeEventFormat = previousFormat;
    if (consumer != null) {
      consumer.close();
    }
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

    BatchEvent shard1First = createBatchEvent("inventory.orders_shard1", 1);
    BatchEvent shard2First = createBatchEvent("inventory.orders_shard2", 2);
    BatchEvent shard1Second = createBatchEvent("inventory.orders_shard1", 3);
    BatchEvent shard2Second = createBatchEvent("inventory.orders_shard2", 4);

    consumer.handle(
        createCapturingEvents(List.of(shard1First, shard2First, shard1Second, shard2Second)));

    verify(catalog, times(1)).loadTable(expectedId);
    verify(tableMapper, times(1)).mapDestination("inventory.orders_shard1");
    verify(tableMapper, times(1)).mapDestination("inventory.orders_shard2");

    ArgumentCaptor<List<EventConverter>> eventsCaptor = ArgumentCaptor.forClass(List.class);
    verify(tableOperator, times(1))
        .addToTable(eq(mockTable), eventsCaptor.capture(), any(BatchTransaction.class));
    List<EventConverter> captured = eventsCaptor.getValue();
    assertEquals(4, captured.size());
    assertEquals(
        List.of(
            "inventory.orders_shard1",
            "inventory.orders_shard2",
            "inventory.orders_shard1",
            "inventory.orders_shard2"),
        captured.stream().map(EventConverter::destination).toList());
    verify(shard1First, times(1)).commit();
    verify(shard2First, times(1)).commit();
    verify(shard1Second, times(1)).commit();
    verify(shard2Second, times(1)).commit();
  }

  @Test
  void testEmptyAndHeartbeatOnlyBatchCommitsOffsetsWithoutTableWrites() throws Exception {
    when(debeziumConfig.isHeartbeatTopic("__debezium-heartbeat.testc")).thenReturn(true);

    consumer.handle(createCapturingEvents(List.of()));

    BatchEvent heartbeat = createBatchEvent("__debezium-heartbeat.testc", 1);
    consumer.handle(createCapturingEvents(List.of(heartbeat)));

    verify(tableMapper, never()).mapDestination(anyString());
    verify(tableOperator, never())
        .addToTable(any(Table.class), anyList(), any(BatchTransaction.class));
    verify(heartbeat, times(1)).commit();
  }

  @Test
  @SuppressWarnings("unchecked")
  void testMixedHeartbeatAndDataBatchSkipsOnlyHeartbeat() throws Exception {
    when(debeziumConfig.isHeartbeatTopic("__debezium-heartbeat.testc")).thenReturn(true);

    TableIdentifier expectedId = TableIdentifier.of(NAMESPACE, "debeziumcdc_inventory_orders");
    Table mockTable = mock(Table.class);
    when(catalog.loadTable(expectedId)).thenReturn(mockTable);

    BatchEvent heartbeat = createBatchEvent("__debezium-heartbeat.testc", 1);
    BatchEvent dataEvent = createBatchEvent("inventory.orders_shard1", 2);

    consumer.handle(createCapturingEvents(List.of(heartbeat, dataEvent)));

    verify(tableMapper, never()).mapDestination("__debezium-heartbeat.testc");
    verify(tableMapper, times(1)).mapDestination("inventory.orders_shard1");

    ArgumentCaptor<List<EventConverter>> eventsCaptor = ArgumentCaptor.forClass(List.class);
    verify(tableOperator, times(1))
        .addToTable(eq(mockTable), eventsCaptor.capture(), any(BatchTransaction.class));
    assertEquals(1, eventsCaptor.getValue().size());
    assertEquals("inventory.orders_shard1", eventsCaptor.getValue().get(0).destination());
    verify(heartbeat, times(1)).commit();
    verify(dataEvent, times(1)).commit();
  }

  @Test
  void testHeartbeatConsumedWhenSkipDisabled() throws Exception {
    when(debeziumConfig.topicHeartbeatSkipConsuming()).thenReturn(false);
    when(debeziumConfig.isHeartbeatTopic("__debezium-heartbeat.testc")).thenReturn(true);

    TableIdentifier expectedId =
        TableIdentifier.of(NAMESPACE, "debeziumcdc___debezium-heartbeat_testc");
    Table mockTable = mock(Table.class);
    when(catalog.loadTable(expectedId)).thenReturn(mockTable);

    BatchEvent heartbeat = createBatchEvent("__debezium-heartbeat.testc", 1);
    consumer.handle(createCapturingEvents(List.of(heartbeat)));

    verify(tableOperator, times(1))
        .addToTable(eq(mockTable), anyList(), any(BatchTransaction.class));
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
        "{\"schema\":{\"type\":\"struct\",\"name\":\""
            + destination
            + ".Key\",\"fields\":[{\"type\":\"int32\",\"optional\":false,\"field\":\"id\"}],\"optional\":false},\"payload\":{\"id\":"
            + id
            + "}}";
    String val =
        "{\"schema\":{\"type\":\"struct\",\"name\":\""
            + destination
            + ".Value\",\"fields\":[{\"type\":\"int32\",\"optional\":false,\"field\":\"id\"}],\"optional\":false},\"payload\":{\"id\":"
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
