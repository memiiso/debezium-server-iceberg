/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg;

import com.google.common.collect.Lists;
import io.debezium.DebeziumException;
import io.debezium.server.iceberg.converter.EventConverter;
import io.debezium.server.iceberg.converter.JsonEventConverter;
import io.debezium.server.iceberg.testresources.CatalogRest;
import io.debezium.server.iceberg.testresources.PostgresTestProfile;
import io.debezium.server.iceberg.testresources.S3Minio;
import io.debezium.server.iceberg.testresources.SourcePostgresqlDB;
import io.debezium.server.iceberg.transaction.MultiTableTransaction;
import io.debezium.server.iceberg.transaction.SingleTableTransaction;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.rest.RESTCatalog;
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

  @Test
  public void testRealRestCatalogConflictRebaseAndAtomicRollback() throws Exception {
    RESTCatalog restCatalog =
        Assertions.assertInstanceOf(RESTCatalog.class, consumer.icebergCatalog);
    String ns = consumer.config.iceberg().namespace();
    TableIdentifier tableAId = TableIdentifier.of(Namespace.of(ns), "debeziumcdc_rest_tx_a");
    TableIdentifier tableBId = TableIdentifier.of(Namespace.of(ns), "debeziumcdc_rest_tx_b");

    // Seed two tables in the live REST catalog
    EventConverter seedA = event("rest_tx_a", 1, "Alice", 100L, null, null);
    EventConverter seedB = event("rest_tx_b", 1, "Order-1", 101L, null, null);
    icebergTableOperator.addToTable(
        consumer.loadIcebergTable(tableAId, seedA),
        List.of(seedA),
        SingleTableTransaction.INSTANCE);
    icebergTableOperator.addToTable(
        consumer.loadIcebergTable(tableBId, seedB),
        List.of(seedB),
        SingleTableTransaction.INSTANCE);

    // 1. Real HTTP 409 conflict on table B -> MultiTableTransaction reloads, rebases staged
    // Parquet files, and commits both tables atomically on retry
    AtomicBoolean onCommitRan = new AtomicBoolean(false);
    try (MultiTableTransaction tx = new MultiTableTransaction(restCatalog)) {
      Table txA = tx.enlist(tableAId, restCatalog.loadTable(tableAId));
      Table txB = tx.enlist(tableBId, restCatalog.loadTable(tableBId));

      // Concurrent writer advances table B directly on the REST catalog
      icebergTableOperator.addToTable(
          restCatalog.loadTable(tableBId),
          List.of(event("rest_tx_b", 2, "ConcurrentOrder", 200L, null, null)),
          SingleTableTransaction.INSTANCE);

      icebergTableOperator.addToTable(
          txA, List.of(event("rest_tx_a", 2, "RebasedBob", 201L, null, null)), tx);
      icebergTableOperator.addToTable(
          txB, List.of(event("rest_tx_b", 3, "RebasedOrder", 202L, null, null)), tx);
      tx.onCommit(() -> onCommitRan.set(true));

      tx.commit();
    }

    Assertions.assertTrue(onCommitRan.get());
    Assertions.assertEquals(2, readRecords(tableAId).size());
    Assertions.assertEquals(3, readRecords(tableBId).size());

    // 2. Real REST catalog conflict with incompatible concurrent schema evolution on table B ->
    // fails fast and rolls back both tables atomically (table A snapshot does not advance)
    long snapshotABeforeFailure = restCatalog.loadTable(tableAId).currentSnapshot().snapshotId();
    try (MultiTableTransaction tx = new MultiTableTransaction(restCatalog)) {
      Table txA = tx.enlist(tableAId, restCatalog.loadTable(tableAId));
      Table txB = tx.enlist(tableBId, restCatalog.loadTable(tableBId));

      // Concurrent writer evolves table B with column 'phone'
      icebergTableOperator.addToTable(
          restCatalog.loadTable(tableBId),
          List.of(event("rest_tx_b", 4, "ConcurrentWithPhone", 300L, "phone", "555-0100")),
          SingleTableTransaction.INSTANCE);

      // Stage valid row on table A + conflicting schema column 'email' on table B
      icebergTableOperator.addToTable(
          txA, List.of(event("rest_tx_a", 3, "ShouldRollbackA", 301L, null, null)), tx);
      icebergTableOperator.addToTable(
          txB, List.of(event("rest_tx_b", 5, "ShouldRollbackB", 302L, "email", "b@ex.com")), tx);

      DebeziumException ex = Assertions.assertThrows(DebeziumException.class, tx::commit);
      Assertions.assertTrue(ex.getMessage().contains("conflicts with concurrent schema evolution"));
    }

    restCatalog.invalidateTable(tableAId);
    restCatalog.invalidateTable(tableBId);
    Assertions.assertEquals(
        snapshotABeforeFailure, restCatalog.loadTable(tableAId).currentSnapshot().snapshotId());
    Assertions.assertEquals(2, readRecords(tableAId).size());
    Assertions.assertNotNull(restCatalog.loadTable(tableBId).schema().findField("phone"));
    Assertions.assertNull(restCatalog.loadTable(tableBId).schema().findField("email"));
    Assertions.assertEquals(4, readRecords(tableBId).size());
  }

  private JsonEventConverter event(
      String destination, int id, String name, long ts, String extraField, String extraValue) {
    eventBuilder
        .destination(destination)
        .addKeyField("id", id)
        .addField("first_name", name)
        .addField("__op", "c")
        .addField("__source_ts_ns", ts)
        .addField("__deleted", false);
    if (extraField != null) {
      eventBuilder.addField(extraField, extraValue);
    }
    return eventBuilder.build();
  }

  private List<Record> readRecords(TableIdentifier tableId) throws Exception {
    try (CloseableIterable<Record> records = getTableDataV2(tableId)) {
      return Lists.newArrayList(records);
    }
  }

  public static class TestProfile extends PostgresTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      Map<String, String> config = super.getConfigOverrides();
      config.put("debezium.sink.iceberg.multi-table-transaction", "true");
      config.put("debezium.source.offset.flush.interval.ms", "0");
      return config;
    }
  }
}
