package io.debezium.server.iceberg.tableoperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.debezium.DebeziumException;
import io.debezium.jdbc.TemporalPrecisionMode;
import io.debezium.server.iceberg.DebeziumConfig;
import io.debezium.server.iceberg.GlobalConfig;
import io.debezium.server.iceberg.IcebergConfig;
import io.debezium.server.iceberg.converter.EventConverter;
import io.debezium.server.iceberg.converter.JsonEventConverter;
import io.debezium.server.iceberg.converter.StructEventConverter;
import io.debezium.server.iceberg.transaction.SingleTableTransaction;
import io.debezium.time.IsoTimestamp;
import io.debezium.time.MicroTimestamp;
import io.debezium.time.NanoTimestamp;
import io.debezium.time.ZonedTimestamp;
import java.io.IOException;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Timestamps with nanoseconds are written to real Iceberg tables and read back. */
class TimestampNsTest {

  private static final Schema KEY = SchemaBuilder.struct().field("id", Schema.INT32_SCHEMA).build();
  private static final Schema VALUE =
      SchemaBuilder.struct()
          .field("id", Schema.INT32_SCHEMA)
          .field("ts", NanoTimestamp.builder().optional().build())
          .field("us", MicroTimestamp.builder().optional().build())
          .field("__op", Schema.STRING_SCHEMA)
          .build();
  private static final long NANOS = 1_766_880_000_123_456_700L;
  private static final LocalDateTime TIME = LocalDateTime.parse("2025-12-28T00:00:00.123456700");

  private final IcebergConfig config = mock(IcebergConfig.class);
  private final DebeziumConfig debeziumConfig = mock(DebeziumConfig.class);
  private final GlobalConfig globalConfig = mock(GlobalConfig.class);
  private final IcebergTableOperator operator = new IcebergTableOperator();
  private InMemoryCatalog catalog;

  @BeforeEach
  void setUp() {
    JsonEventConverter.initializeStaticSerdes();
    when(globalConfig.iceberg()).thenReturn(config);
    when(globalConfig.debezium()).thenReturn(debeziumConfig);
    when(debeziumConfig.isEventFlatteningEnabled()).thenReturn(true);
    when(config.timestampNsEnabled()).thenReturn(true);
    when(config.formatVersion()).thenReturn("3");
    when(config.createIdentifierFields()).thenReturn(true);
    when(config.allowFieldAddition()).thenReturn(true);
    when(config.upsert()).thenReturn(true);
    when(config.cdcOpField()).thenReturn("__op");
    when(config.useDv()).thenReturn(Optional.empty());
    when(config.deduplicator()).thenReturn(Optional.empty());
    when(config.cdcSourceTsField()).thenReturn(Optional.empty());
    operator.config = globalConfig;
    operator.writerFactory = new IcebergTableWriterFactory();
    operator.writerFactory.config = globalConfig;
    operator.init();
    catalog = new InMemoryCatalog();
    catalog.initialize("test", Map.of());
    catalog.createNamespace(Namespace.of("db"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"parquet", "avro"})
  void testExactValues(String format) throws IOException {
    Table table = createTable(format, false);
    // the first and the last value of the type, and one before 1970
    long[] values = {NANOS, 0, -1, -1_000_000_001L, Long.MIN_VALUE, Long.MAX_VALUE};
    List<String> expected = new ArrayList<>();
    for (int i = 0; i < values.length; i++) {
      commit(table, event(i, values[i], "c"));
      LocalDateTime time =
          LocalDateTime.of(1970, 1, 1, 0, 0)
              .plusSeconds(Math.floorDiv(values[i], 1_000_000_000L))
              .plusNanos(Math.floorMod(values[i], 1_000_000_000L));
      expected.add(i + " " + time);
    }
    commit(table, event(9, null, "c"));
    expected.add("9 null");
    assertEquals(Types.TimestampNanoType.withoutZone(), table.schema().findType("ts"));
    assertEquals(Types.TimestampType.withoutZone(), table.schema().findType("us"));
    assertEquals(expected, read(table));
  }

  @Test
  void testPartitionByDayOfTheTimestamp() throws IOException {
    Table table = createTable("parquet", true);
    commit(table, event(1, NANOS, "c"), event(2, NANOS, "c"));
    commit(table, event(1, NANOS + 100, "u"), event(2, NANOS, "d"));
    commit(table, event(3, NANOS + 5 * 86_400_000_000_000L, "c"));
    assertEquals(List.of("1 " + TIME.plusNanos(100), "3 " + TIME.plusDays(5)), read(table));
    try (CloseableIterable<Record> rows =
        IcebergGenerics.read(table)
            .where(Expressions.greaterThan("ts", "2026-01-02T00:00:00.123456699"))
            .build()) {
      assertEquals(1, count(rows));
    }
  }

  @Test
  void testMicrosecondsWithoutTheSetting() throws IOException {
    when(config.timestampNsEnabled()).thenReturn(false);
    Table table = createTable("parquet", false);
    commit(table, event(1, NANOS, "c"));
    assertEquals(Types.TimestampType.withoutZone(), table.schema().findType("ts"));
    assertEquals(List.of("1 2025-12-28T00:00:00.123456"), read(table));
  }

  @Test
  void testExistingMicrosecondColumnIsRefused() {
    when(config.timestampNsEnabled()).thenReturn(false);
    Table table = createTable("parquet", false);
    when(config.timestampNsEnabled()).thenReturn(true);
    assertThrows(IllegalArgumentException.class, () -> commit(table, event(1, NANOS, "c")));
  }

  /** This field always has milliseconds, whatever the precision mode is. */
  @Test
  void testSourceTimestampInNanosecondColumn() {
    when(debeziumConfig.temporalPrecisionMode()).thenReturn(TemporalPrecisionMode.NANOSECONDS);
    Schema value =
        SchemaBuilder.struct()
            .field("__source_ts_ms", Schema.INT64_SCHEMA)
            .field("__op", Schema.STRING_SCHEMA)
            .build();
    Struct struct = new Struct(value).put("__source_ts_ms", 1_766_880_000_123L).put("__op", "u");
    org.apache.iceberg.Schema schema =
        new org.apache.iceberg.Schema(
            Types.NestedField.optional(1, "__source_ts_ms", Types.TimestampNanoType.withZone()));
    assertEquals(
        OffsetDateTime.parse("2025-12-28T00:00:00.123Z"),
        new StructEventConverter(
                "test",
                new SourceRecord(Map.of(), Map.of(), "test", null, null, value, struct),
                globalConfig)
            .convert(schema)
            .getField("__source_ts_ms"));
    assertEquals(
        OffsetDateTime.parse("2025-12-28T00:00:00.123Z"),
        json(
                "{'type':'int64','optional':false,'field':'__source_ts_ms'}",
                "'__source_ts_ms':1766880000123")
            .convert(schema)
            .getField("__source_ts_ms"));
  }

  /** Equality deletes must tell keys apart that are equal in microseconds. */
  @ParameterizedTest
  @ValueSource(strings = {"parquet", "avro"})
  void testTimestampInKey(String format) throws IOException {
    Table table =
        catalog
            .buildTable(TableIdentifier.of("db", "t"), keyEvent(0, NANOS, "c").icebergSchema(true))
            .withProperty("format-version", "3")
            .withProperty("write.format.default", format)
            .create();
    assertEquals(Set.of("ts"), table.schema().identifierFieldNames());
    commit(
        table,
        keyEvent(1, NANOS, "c"),
        keyEvent(2, NANOS + 100, "c"),
        keyEvent(3, NANOS + 200, "c"));
    commit(table, keyEvent(4, NANOS + 100, "u"), keyEvent(3, NANOS + 200, "d"));
    assertEquals(List.of("1 " + TIME, "4 " + TIME.plusNanos(100)), read(table));
  }

  /** The default precision mode sends strings, the time zone types are strings in every mode. */
  @ParameterizedTest
  @CsvSource({"connect,true", "connect,false", "json,true", "json,false"})
  void testStrings(String eventFormat, boolean enabled) throws IOException {
    when(config.timestampNsEnabled()).thenReturn(enabled);
    when(debeziumConfig.temporalPrecisionMode()).thenReturn(TemporalPrecisionMode.ISOSTRING);
    OffsetDateTime zoned = TIME.atOffset(ZoneOffset.ofHours(2));
    EventConverter event = strings(eventFormat, TIME, zoned);
    Table table = createTable(event.icebergSchema(true));
    commit(table, event);

    Type ts = enabled ? Types.TimestampNanoType.withoutZone() : Types.TimestampType.withoutZone();
    Type tz = enabled ? Types.TimestampNanoType.withZone() : Types.TimestampType.withZone();
    assertEquals(ts, table.schema().findType("ts"));
    assertEquals(tz, table.schema().findType("tz"));
    int cut = enabled ? 0 : 700;
    try (CloseableIterable<Record> rows = IcebergGenerics.read(table).build()) {
      Record row = rows.iterator().next();
      assertEquals(TIME.minusNanos(cut), row.getField("ts"));
      assertEquals(zoned.minusNanos(cut).withOffsetSameInstant(ZoneOffset.UTC), row.getField("tz"));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"connect", "json"})
  void testValueOutOfRangeIsRefused(String eventFormat) {
    when(debeziumConfig.temporalPrecisionMode()).thenReturn(TemporalPrecisionMode.ISOSTRING);
    LocalDateTime tooLate = LocalDateTime.parse("9999-12-31T00:00:00");
    Table table = createStringTable(eventFormat);
    for (EventConverter event :
        List.of(
            strings(eventFormat, tooLate, TIME.atOffset(ZoneOffset.UTC)),
            strings(eventFormat, TIME, tooLate.atOffset(ZoneOffset.UTC)))) {
      Exception e = assertThrows(DebeziumException.class, () -> commit(table, event));
      assertEquals(ArithmeticException.class, e.getCause().getClass());
    }
    assertNull(table.currentSnapshot());
  }

  /** Numbers of json events have no unit, the precision mode defines it. */
  @ParameterizedTest
  @ValueSource(longs = {NANOS, 0, -1})
  void testJsonNumbers(long nanos) throws IOException {
    when(debeziumConfig.temporalPrecisionMode()).thenReturn(TemporalPrecisionMode.NANOSECONDS);
    EventConverter event = json("int64", NanoTimestamp.SCHEMA_NAME, nanos);
    Table table = createTable(event.icebergSchema(true));
    commit(table, event);
    assertEquals(Types.TimestampNanoType.withoutZone(), table.schema().findType("ts"));
    assertEquals(List.of("1 " + LocalDateTime.of(1970, 1, 1, 0, 0).plusNanos(nanos)), read(table));

    when(debeziumConfig.temporalPrecisionMode()).thenReturn(TemporalPrecisionMode.MICROSECONDS);
    assertEquals(
        Types.TimestampType.withoutZone(),
        json("int64", NanoTimestamp.SCHEMA_NAME, nanos).icebergSchema(true).findType("ts"));
  }

  @Test
  void testValidateConfig() {
    doCallRealMethod().when(config).validateTimestampNs();
    config.validateTimestampNs();
    when(config.formatVersion()).thenReturn("2");
    assertThrows(DebeziumException.class, config::validateTimestampNs);
    when(config.formatVersion()).thenReturn("x");
    assertThrows(DebeziumException.class, config::validateTimestampNs);
    when(config.timestampNsEnabled()).thenReturn(false);
    config.validateTimestampNs();
  }

  private Table createTable(String format, boolean byDay) {
    org.apache.iceberg.Schema schema = event(0, 0L, "c").icebergSchema(true);
    return catalog
        .buildTable(TableIdentifier.of("db", "t"), schema)
        .withPartitionSpec(
            byDay
                ? PartitionSpec.builderFor(schema).day("ts").build()
                : PartitionSpec.unpartitioned())
        .withProperty("format-version", "3")
        .withProperty("write.format.default", format)
        .create();
  }

  private Table createStringTable(String eventFormat) {
    return createTable(
        strings(eventFormat, TIME, TIME.atOffset(ZoneOffset.UTC)).icebergSchema(true));
  }

  private Table createTable(org.apache.iceberg.Schema schema) {
    return catalog
        .buildTable(TableIdentifier.of("db", "t"), schema)
        .withProperty("format-version", "3")
        .create();
  }

  private EventConverter strings(String eventFormat, LocalDateTime ts, OffsetDateTime tz) {
    String local = IsoTimestamp.toIsoString(ts, null);
    String zoned = ZonedTimestamp.toIsoString(tz, null);
    if (eventFormat.equals("json")) {
      return json(
          "{'type':'string','optional':true,'name':'%s','field':'ts'},"
                  .formatted(IsoTimestamp.SCHEMA_NAME)
              + "{'type':'string','optional':true,'name':'%s','field':'tz'}"
                  .formatted(ZonedTimestamp.SCHEMA_NAME),
          "'ts':'%s','tz':'%s'".formatted(local, zoned));
    }
    Schema schema =
        SchemaBuilder.struct()
            .field("id", Schema.INT32_SCHEMA)
            .field("ts", IsoTimestamp.builder().optional().build())
            .field("tz", ZonedTimestamp.builder().optional().build())
            .field("__op", Schema.STRING_SCHEMA)
            .build();
    Struct value =
        new Struct(schema).put("id", 1).put("ts", local).put("tz", zoned).put("__op", "c");
    return new StructEventConverter(
        "test",
        new SourceRecord(
            Map.of(), Map.of(), "test", KEY, new Struct(KEY).put("id", 1), schema, value),
        globalConfig);
  }

  private EventConverter json(String type, String name, long value) {
    return json(
        "{'type':'%s','optional':true,'name':'%s','field':'ts'}".formatted(type, name),
        "'ts':%d".formatted(value));
  }

  private EventConverter json(String fields, String values) {
    String id = "{'type':'int32','optional':false,'field':'id'}";
    String event = "{'schema':{'type':'struct','fields':[%s]},'payload':{%s}}";
    return new JsonEventConverter(
        "test",
        event
            .formatted(
                id + "," + fields + ",{'type':'string','optional':false,'field':'__op'}",
                "'id':1," + values + ",'__op':'c'")
            .replace('\'', '"'),
        event.formatted(id, "'id':1").replace('\'', '"'),
        globalConfig);
  }

  private void commit(Table table, EventConverter... events) {
    operator.addToTable(table, List.of(events), SingleTableTransaction.INSTANCE);
  }

  private StructEventConverter event(int id, Long nanos, String op) {
    Struct value =
        new Struct(VALUE)
            .put("id", id)
            .put("ts", nanos)
            .put("us", nanos == null ? null : Math.floorDiv(nanos, 1000L))
            .put("__op", op);
    return new StructEventConverter(
        "test",
        new SourceRecord(
            Map.of(), Map.of(), "test", KEY, new Struct(KEY).put("id", id), VALUE, value),
        globalConfig);
  }

  private StructEventConverter keyEvent(int id, long nanos, String op) {
    Schema key = SchemaBuilder.struct().field("ts", NanoTimestamp.schema()).build();
    Schema schema =
        SchemaBuilder.struct()
            .field("id", Schema.INT32_SCHEMA)
            .field("ts", NanoTimestamp.schema())
            .field("__op", Schema.STRING_SCHEMA)
            .build();
    Struct value = new Struct(schema).put("id", id).put("ts", nanos).put("__op", op);
    return new StructEventConverter(
        "test",
        new SourceRecord(
            Map.of(), Map.of(), "test", key, new Struct(key).put("ts", nanos), schema, value),
        globalConfig);
  }

  private static int count(CloseableIterable<Record> rows) {
    int count = 0;
    for (Record ignored : rows) {
      count++;
    }
    return count;
  }

  private static List<String> read(Table table) throws IOException {
    table.refresh();
    List<String> result = new ArrayList<>();
    try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
      records.forEach(r -> result.add(r.getField("id") + " " + r.getField("ts")));
    }
    result.sort(null);
    return result;
  }
}
