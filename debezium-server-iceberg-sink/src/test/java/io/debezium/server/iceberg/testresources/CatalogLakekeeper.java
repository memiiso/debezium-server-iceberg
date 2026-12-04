/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg.testresources;

import io.debezium.server.iceberg.TestConfigSource;
import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.net.spi.InetAddressResolver;
import java.net.spi.InetAddressResolverProvider;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.startupcheck.OneShotStartupCheckStrategy;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

/**
 * Lakekeeper REST catalog, with its Postgres database, storing the tables in an {@link S3Minio}
 * bucket.
 */
public class CatalogLakekeeper implements QuarkusTestResourceLifecycleManager {
  public static final String LAKEKEEPER_IMAGE = "quay.io/lakekeeper/catalog:v0.14.2";
  public static final String WAREHOUSE = "lakekeeper_warehouse";
  private static final int PORT = 8181;

  private final S3Minio s3Minio = new S3Minio();
  private final Network network = Network.newNetwork();
  private final GenericContainer<?> db =
      new GenericContainer<>(DockerImageName.parse("postgres:17"))
          .withNetwork(network)
          .withNetworkAliases("db")
          .withEnv("POSTGRES_PASSWORD", "postgres")
          .waitingFor(Wait.forLogMessage(".*database system is ready to accept connections.*", 2));
  private GenericContainer<?> lakekeeper;

  private GenericContainer<?> lakekeeperContainer() {
    return new GenericContainer<>(DockerImageName.parse(LAKEKEEPER_IMAGE))
        .withNetwork(network)
        .withAccessToHost(true)
        .withEnv("LAKEKEEPER__PG_ENCRYPTION_KEY", "This-is-NOT-Secure!")
        .withEnv(
            "LAKEKEEPER__PG_DATABASE_URL_READ", "postgresql://postgres:postgres@db:5432/postgres")
        .withEnv(
            "LAKEKEEPER__PG_DATABASE_URL_WRITE", "postgresql://postgres:postgres@db:5432/postgres");
  }

  @Override
  public Map<String, String> start() {
    Map<String, String> config = new ConcurrentHashMap<>(s3Minio.start());
    int minioPort = S3Minio.container.getMappedPort(9000);
    Testcontainers.exposeHostPorts(minioPort);
    String s3Url =
        String.format("http://%s:%s", GenericContainer.INTERNAL_HOST_HOSTNAME, minioPort);

    db.start();
    // create the catalog schema then start the server
    try (GenericContainer<?> migrate =
        lakekeeperContainer()
            .withCommand("migrate")
            .withStartupCheckStrategy(
                new OneShotStartupCheckStrategy().withTimeout(Duration.ofMinutes(2)))) {
      migrate.start();
    }
    lakekeeper =
        lakekeeperContainer()
            .withCommand("serve")
            .withExposedPorts(PORT)
            .waitingFor(Wait.forHttp("/health").forPort(PORT));
    lakekeeper.start();

    String url =
        String.format("http://%s:%s", lakekeeper.getHost(), lakekeeper.getMappedPort(PORT));
    TestUtil.httpPostJson(
        url + "/management/v1/bootstrap", "{\"accept-terms-of-use\": true}", null);
    TestUtil.httpPostJson(
        url + "/management/v1/warehouse",
        """
        {
          "warehouse-name": "%s",
          "storage-profile": {
            "type": "s3",
            "bucket": "%s",
            "key-prefix": "lakekeeper",
            "endpoint": "%s",
            "region": "%s",
            "path-style-access": true,
            "flavor": "s3-compat",
            "sts-enabled": false
          },
          "storage-credential": {
            "type": "s3",
            "credential-type": "access-key",
            "access-key-id": "%s",
            "secret-access-key": "%s"
          }
        }
        """
            .formatted(
                WAREHOUSE,
                TestConfigSource.S3_BUCKET_NAME,
                s3Url,
                TestConfigSource.S3_REGION,
                TestConfigSource.S3_MINIO_ACCESS_KEY,
                TestConfigSource.S3_MINIO_SECRET_KEY),
        null);

    config.put("debezium.sink.iceberg.type", "rest");
    config.put("debezium.sink.iceberg.uri", url + "/catalog");
    config.put("debezium.sink.iceberg.warehouse", WAREHOUSE);
    return config;
  }

  @Override
  public void stop() {
    if (lakekeeper != null) {
      lakekeeper.stop();
    }
    db.stop();
    network.close();
    s3Minio.stop();
  }

  /**
   * Resolves {@code host.testcontainers.internal} to the loopback address in the test JVM,
   * delegating all other names to the built-in resolver. Lakekeeper returns its configured S3
   * endpoint back to the test JVM, so both container and host must resolve the same name.
   * Registered in {@code META-INF/services/java.net.spi.InetAddressResolverProvider}.
   */
  public static class HostResolverProvider extends InetAddressResolverProvider {

    // Kept separate from GenericContainer.INTERNAL_HOST_HOSTNAME so early JVM lookups do not
    // initialize Testcontainers classes.
    private static final String INTERNAL_HOST_HOSTNAME = "host.testcontainers.internal";

    @Override
    public InetAddressResolver get(Configuration configuration) {
      InetAddressResolver builtin = configuration.builtinResolver();
      return new InetAddressResolver() {
        @Override
        public Stream<InetAddress> lookupByName(String host, LookupPolicy lookupPolicy)
            throws UnknownHostException {
          if (INTERNAL_HOST_HOSTNAME.equalsIgnoreCase(host)) {
            return Stream.of(InetAddress.getByAddress(host, new byte[] {127, 0, 0, 1}));
          }
          return builtin.lookupByName(host, lookupPolicy);
        }

        @Override
        public String lookupByAddress(byte[] addr) throws UnknownHostException {
          return builtin.lookupByAddress(addr);
        }
      };
    }

    @Override
    public String name() {
      return "testcontainers-host-resolver";
    }
  }
}
