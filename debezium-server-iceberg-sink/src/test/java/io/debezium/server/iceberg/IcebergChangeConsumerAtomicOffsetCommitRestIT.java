/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Lists;
import io.debezium.server.iceberg.testresources.CatalogRest;
import io.debezium.server.iceberg.testresources.PostgresTestProfile;
import io.debezium.server.iceberg.testresources.S3Minio;
import io.debezium.server.iceberg.testresources.SourcePostgresqlDB;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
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

/** Verifies the offsets are committed with the data, against an Iceberg REST catalog. */
@QuarkusTest
@QuarkusTestResource(value = CatalogRest.class, restrictToAnnotatedClass = true)
@QuarkusTestResource(value = S3Minio.class, restrictToAnnotatedClass = true)
@QuarkusTestResource(value = SourcePostgresqlDB.class, restrictToAnnotatedClass = true)
@TestProfile(IcebergChangeConsumerAtomicOffsetCommitRestIT.TestProfile.class)
@DisabledIfEnvironmentVariable(named = "GITHUB_ACTIONS", matches = "true")
public class IcebergChangeConsumerAtomicOffsetCommitRestIT extends BaseTest {

  @Test
  public void testOffsetsCommittedWithData() throws Exception {
    Awaitility.await()
        .atMost(Duration.ofSeconds(120))
        .until(() -> hasRows("testc.inventory.customers", 4));

    long lsnBeforeInsert = currentLsn();
    SourcePostgresqlDB.runSQL(
        "INSERT INTO inventory.customers (id, first_name, last_name, email)"
            + " VALUES (9998, 'Exactly', 'Once', 'exactly.once@example.com')");
    Awaitility.await()
        .atMost(Duration.ofSeconds(120))
        .until(() -> hasRows("testc.inventory.customers", 5));

    // the engine does not flush again within the test, so the offsets come from the transaction
    TableIdentifier offsetTableId =
        TableIdentifier.of(
            Namespace.of(consumer.config.iceberg().namespace()), "debezium_offset_storage_table");
    List<Record> rows;
    try (CloseableIterable<Record> data = getTableDataV2(offsetTableId)) {
      rows = Lists.newArrayList(data);
    }
    Assertions.assertEquals(1, rows.size());
    ObjectMapper mapper = new ObjectMapper();
    JsonNode offsets = mapper.readTree((String) rows.get(0).getField("offset_data"));
    // a second key would mean the engine serializes the offset key differently than the sink
    Assertions.assertEquals(1, offsets.size(), offsets.toString());
    long committedLsn = mapper.readTree(offsets.elements().next().asText()).get("lsn").asLong();
    Assertions.assertTrue(
        committedLsn > lsnBeforeInsert,
        "committed lsn " + committedLsn + " is not after " + lsnBeforeInsert);
  }

  private boolean hasRows(String table, int count) {
    try (CloseableIterable<Record> data = getTableDataV2(table)) {
      return Lists.newArrayList(data).size() >= count;
    } catch (Exception e) {
      return false;
    }
  }

  private static long currentLsn() throws Exception {
    try (Connection connection = SourcePostgresqlDB.connection();
        Statement statement = connection.createStatement();
        ResultSet result = statement.executeQuery("SELECT pg_current_wal_lsn() - '0/0'::pg_lsn")) {
      result.next();
      return result.getLong(1);
    }
  }

  public static class TestProfile extends PostgresTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      Map<String, String> config = super.getConfigOverrides();
      config.put("debezium.sink.iceberg.atomic-offset-commit", "true");
      config.put("debezium.source.offset.flush.interval.ms", "3600000");
      return config;
    }
  }
}
