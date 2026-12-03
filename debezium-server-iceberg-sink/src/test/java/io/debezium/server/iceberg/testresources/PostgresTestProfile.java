/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg.testresources;

import io.quarkus.test.junit.QuarkusTestProfile;
import java.util.HashMap;
import java.util.Map;

/**
 * Test profile for PostgreSQL-based integration tests. Configures the Debezium connector to use
 * PostgreSQL as the source database.
 */
public class PostgresTestProfile implements QuarkusTestProfile {

  @Override
  public Map<String, String> getConfigOverrides() {
    Map<String, String> config = new HashMap<>();
    config.put("quarkus.profile", "postgresql");
    config.put(
        "debezium.source.connector.class", "io.debezium.connector.postgresql.PostgresConnector");
    return config;
  }

  @Override
  public String getConfigProfile() {
    return "postgresql";
  }
}
