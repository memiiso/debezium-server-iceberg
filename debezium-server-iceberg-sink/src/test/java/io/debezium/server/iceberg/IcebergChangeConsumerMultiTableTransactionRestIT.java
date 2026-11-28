/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg;

import com.google.common.collect.Lists;
import io.debezium.server.iceberg.testresources.CatalogRest;
import io.debezium.server.iceberg.testresources.S3Minio;
import io.debezium.server.iceberg.testresources.SourcePostgresqlDB;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfEnvironmentVariable;

/**
 * Integration test that verifies multi-table batch transactions with synchronous offset commits
 * against an Iceberg REST catalog.
 */
@QuarkusTest
@QuarkusTestResource(value = CatalogRest.class, restrictToAnnotatedClass = true)
@QuarkusTestResource(value = S3Minio.class, restrictToAnnotatedClass = true)
@QuarkusTestResource(value = SourcePostgresqlDB.class, restrictToAnnotatedClass = true)
@TestProfile(IcebergChangeConsumerMultiTableTransactionRestIT.TestProfile.class)
@DisabledIfEnvironmentVariable(named = "GITHUB_ACTIONS", matches = "true")
public class IcebergChangeConsumerMultiTableTransactionRestIT extends BaseTest {

  @Test
  public void testMultiTableTransactionRestCatalog() throws Exception {
    Assertions.assertTrue(consumer.config.iceberg().multiTableTransaction());

    // 1. Wait for initial multi-table snapshot
    Awaitility.await()
        .atMost(Duration.ofSeconds(120))
        .until(
            () -> {
              try (CloseableIterable<Record> customers =
                      getTableDataV2("testc.inventory.customers");
                  CloseableIterable<Record> orders = getTableDataV2("testc.inventory.orders")) {
                return Lists.newArrayList(customers).size() >= 4
                    && Lists.newArrayList(orders).size() >= 4;
              } catch (Exception e) {
                return false;
              }
            });

    List<TableIdentifier> tables =
        consumer.icebergCatalog.listTables(Namespace.of(consumer.config.iceberg().namespace()));
    Assertions.assertTrue(
        tables.contains(
            TableIdentifier.of(
                Namespace.of(consumer.config.iceberg().namespace()),
                "debezium_offset_storage_table")));
    Assertions.assertTrue(
        tables.contains(
            TableIdentifier.of(
                Namespace.of(consumer.config.iceberg().namespace()),
                "debeziumcdc_testc_inventory_customers")));
    Assertions.assertTrue(
        tables.contains(
            TableIdentifier.of(
                Namespace.of(consumer.config.iceberg().namespace()),
                "debeziumcdc_testc_inventory_orders")));

    // 2. Execute a multi-table PostgreSQL transaction and verify both tables receive it
    SourcePostgresqlDB.runSQL(
        """
        BEGIN;
        INSERT INTO inventory.customers (id, first_name, last_name, email)
        VALUES (9999, 'Tx', 'User', 'tx.user@example.com');
        INSERT INTO inventory.orders (order_date, purchaser, quantity, product_id)
        VALUES ('2026-01-01', 9999, 5, 102);
        COMMIT;
        """);

    Awaitility.await()
        .atMost(Duration.ofSeconds(120))
        .until(
            () -> {
              try (CloseableIterable<Record> customers =
                      getTableDataV2("testc.inventory.customers");
                  CloseableIterable<Record> orders = getTableDataV2("testc.inventory.orders")) {
                boolean customerReplicated =
                    Lists.newArrayList(customers).stream()
                        .anyMatch(r -> "tx.user@example.com".equals(r.getField("email")));
                boolean orderReplicated =
                    Lists.newArrayList(orders).stream()
                        .anyMatch(r -> Integer.valueOf(9999).equals(r.getField("purchaser")));
                return customerReplicated && orderReplicated;
              } catch (Exception e) {
                return false;
              }
            });
  }

  public static class TestProfile implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of(
          "debezium.sink.iceberg.multi-table-transaction",
          "true",
          "debezium.source.offset.flush.interval.ms",
          "0");
    }
  }
}
