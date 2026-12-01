package com.solacecoe.connectors.spark.containers;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.shaded.org.awaitility.Awaitility;
import org.testcontainers.utility.MountableFile;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.regex.Pattern;

public class SparkWorkerContainer extends GenericContainer<SparkWorkerContainer> {
    /**
     * Master's REST status endpoint is fixed-port-mapped to the host by {@link SparkContainer}, so it's
     * reachable from the test JVM without going through the container network.
     */
    private static final String MASTER_STATUS_URL = "http://localhost:8080/json/";
    private static final Pattern ALIVE_WORKER_PATTERN = Pattern.compile("\"state\"\\s*:\\s*\"ALIVE\"");

    public SparkWorkerContainer(boolean copyKeyCloakCerts, boolean copySolaceCerts) {
        super("apache/spark:4.0.0");
        addFixedExposedPort(8087, 8081);
        addEnv("SPARK_MASTER_URL", "spark://spark-master:7077");
        addEnv("SPARK_WORKER_MEMORY", "16G");
        addEnv("SPARK_WORKER_CORES", "4");
        addEnv("SPARK_WORKER_JAVA_OPTS", "-Djava.net.preferIPv4Stack=true");

        withCommand(
                "/opt/spark/bin/spark-class",
                "org.apache.spark.deploy.worker.Worker",
                "spark://spark-master:7077"
        );

        if(copyKeyCloakCerts) {
            withCopyFileToContainer(MountableFile.forClasspathResource("keycloak.crt"), "/opt/spark/work-dir/");
            withCopyFileToContainer(MountableFile.forClasspathResource("keycloak.key"), "/opt/spark/work-dir/");
        }
        if(copySolaceCerts) {
            Path solacejks = Paths.get(System.getProperty("java.io.tmpdir"), "solace.jks");
            String solaceJksAbsolutePath = solacejks.toFile().getAbsolutePath();

            Path solaceKeyStore = Paths.get(System.getProperty("java.io.tmpdir"), "solace_keystore.jks");
            String solaceKeyStoreAbsolutePath = solaceKeyStore.toFile().getAbsolutePath();

            withCopyFileToContainer(MountableFile.forHostPath(solaceJksAbsolutePath), "/opt/spark/work-dir/");
            withCopyFileToContainer(MountableFile.forHostPath(solaceKeyStoreAbsolutePath), "/opt/spark/work-dir/");
        }

        withNetwork(SparkContainer.network);
        waitingFor(Wait.forLogMessage(".*Successfully started service.*", 1).withStartupTimeout(Duration.ofSeconds(60)));
    }

    /**
     * The worker process logging "started" doesn't mean the master has accepted its registration yet —
     * that's a separate async handshake. Submitting a job before it completes still succeeds (the job
     * just waits for executors), silently eating into a test's own fixed-timeout budget. So on top of the
     * log-based wait strategy above, block here until the master actually reports a live worker.
     */
    @Override
    public void start() {
        super.start();
        Awaitility.await()
                .pollInterval(Duration.ofMillis(500))
                .atMost(Duration.ofSeconds(30))
                .until(this::isRegisteredWithMaster);
    }

    private boolean isRegisteredWithMaster() {
        try {
            HttpClient client = HttpClient.newHttpClient();
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(MASTER_STATUS_URL))
                    .timeout(Duration.ofSeconds(5))
                    .GET()
                    .build();
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            return response.statusCode() == 200 && ALIVE_WORKER_PATTERN.matcher(response.body()).find();
        } catch (IOException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}

