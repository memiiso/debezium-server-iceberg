package io.debezium.server.iceberg;

import static org.apache.iceberg.TableProperties.DEFAULT_FILE_FORMAT;
import static org.apache.iceberg.TableProperties.DEFAULT_FILE_FORMAT_DEFAULT;

import io.debezium.DebeziumException;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import io.smallrye.config.WithName;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.types.Types;

@ConfigRoot
@ConfigMapping
public interface IcebergConfig {
  String PROP_PREFIX = "debezium.sink.iceberg";

  @WithName(PROP_PREFIX)
  Map<String, String> icebergConfigs();

  @WithName("debezium.sink.iceberg.partition-by")
  Optional<List<String>> partitionBy();

  @WithName("debezium.sink.iceberg.upsert-op-field")
  @WithDefault("__op")
  String cdcOpField();

  @WithName("debezium.sink.iceberg.upsert-dedup-column")
  Optional<String> cdcSourceTsField();

  @WithName("debezium.sink.iceberg.deduplicator")
  Optional<String> deduplicator();

  @WithName("debezium.sink.iceberg.upsert")
  @WithDefault("false")
  boolean upsert();

  @WithName("debezium.sink.iceberg.upsert-keep-deletes")
  @WithDefault("true")
  boolean keepDeletes();

  @WithName("debezium.sink.iceberg.upsert-use-dv")
  Optional<Boolean> useDv();

  @WithName("debezium.sink.iceberg." + CatalogProperties.WAREHOUSE_LOCATION)
  String warehouseLocation();

  @WithName("debezium.sink.iceberg.table-mapper")
  @WithDefault("default-mapper")
  String tableMapper();

  @WithName("debezium.sink.iceberg.destination-regexp")
  // @WithDefault("")
  Optional<String> destinationRegexp();

  @WithName("debezium.sink.iceberg.destination-regexp-replace")
  // @WithDefault("")
  Optional<String> destinationRegexpReplace();

  @WithName("debezium.sink.iceberg.destination-uppercase-table-names")
  @WithDefault("false")
  boolean destinationUppercaseTableNames();

  @WithName("debezium.sink.iceberg.destination-lowercase-table-names")
  @WithDefault("false")
  boolean destinationLowercaseTableNames();

  @WithName("debezium.sink.iceberg.table-prefix")
  // @WithDefault("")
  Optional<String> tablePrefix();

  @WithName("debezium.sink.iceberg.table-namespace")
  @WithDefault("default")
  String namespace();

  @WithName("debezium.sink.iceberg.catalog-name")
  @WithDefault("default")
  String catalogName();

  @WithName("debezium.sink.iceberg.create-identifier-fields")
  @WithDefault("true")
  boolean createIdentifierFields();

  @WithName("debezium.sink.iceberg." + DEFAULT_FILE_FORMAT)
  @WithDefault(DEFAULT_FILE_FORMAT_DEFAULT)
  String writeFormat();

  @WithName("debezium.sink.iceberg.allow-field-addition")
  @WithDefault("true")
  boolean allowFieldAddition();

  @WithName("debezium.sink.iceberg.excluded-columns")
  Optional<List<String>> excludedColumns();

  @WithName("debezium.sink.iceberg.io-impl")
  @WithDefault("org.apache.iceberg.io.ResolvingFileIO")
  String ioImpl();

  @WithName("debezium.sink.iceberg.preserve-required-property")
  @WithDefault("false")
  boolean preserveRequiredProperty();

  @WithName("debezium.sink.iceberg.replace-null-with-default")
  @WithDefault("false")
  boolean replaceNullWithDefault();

  @WithName("debezium.sink.iceberg.nested-as-variant")
  @WithDefault("false")
  boolean nestedAsVariant();

  @WithName("debezium.sink.iceberg.geospatial-types-enabled")
  @WithDefault("false")
  boolean geospatialTypesEnabled();

  @WithName("debezium.sink.iceberg.geometry-crs")
  @WithDefault(Types.GeometryType.DEFAULT_CRS)
  String geometryCrs();

  @WithName("debezium.sink.iceberg.geospatial-allow-missing-srid")
  @WithDefault("false")
  boolean geospatialAllowMissingSrid();

  @WithName("debezium.sink.iceberg.timestamp-ns-enabled")
  @WithDefault("false")
  boolean timestampNsEnabled();

  @WithName("debezium.sink.iceberg.format-version")
  @WithDefault("3")
  String formatVersion();

  @WithName("debezium.sink.iceberg.openlineage-enabled")
  @WithDefault("false")
  boolean openlineageEnabled();

  @WithName("debezium.sink.iceberg.multi-table-transaction")
  @WithDefault("false")
  boolean multiTableTransaction();

  /** Iceberg has nanosecond types since format version 3, so fail at startup and not later. */
  default void validateTimestampNs() {
    if (!timestampNsEnabled()) {
      return;
    }
    int formatVersion;
    try {
      formatVersion = Integer.parseInt(formatVersion());
    } catch (NumberFormatException e) {
      throw new DebeziumException(
          "invalid debezium.sink.iceberg.format-version: " + formatVersion(), e);
    }
    if (formatVersion < 3) {
      throw new DebeziumException(
          "debezium.sink.iceberg.timestamp-ns-enabled requires"
              + " debezium.sink.iceberg.format-version 3 or later");
    }
  }

  /** Gets the partitionBy value for a given table, falling back to global if not specified. */
  default List<String> partitionByForTable(String destination) {
    String tableKey = PROP_PREFIX + ".partition-by." + destination;
    Optional<List<String>> tableVal =
        org.eclipse.microprofile.config.ConfigProvider.getConfig()
            .getOptionalValues(tableKey, String.class);
    if (tableVal.isPresent()) {
      return tableVal.get();
    }
    return partitionBy().orElse(List.of());
  }

  /** Checks if partitioning is explicitly configured for the table. */
  default boolean isPartitionByTableSpecific(String destination) {
    String tableKey = PROP_PREFIX + ".partition-by." + destination;
    return org.eclipse.microprofile.config.ConfigProvider.getConfig()
        .getOptionalValues(tableKey, String.class)
        .isPresent();
  }
}
