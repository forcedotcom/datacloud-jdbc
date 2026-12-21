/**
 * This file is part of https://github.com/forcedotcom/datacloud-jdbc which is released under the
 * Apache 2.0 license. See https://github.com/forcedotcom/datacloud-jdbc/blob/main/LICENSE.txt
 */
package com.salesforce.datacloud.jdbc.examples.txn;

import com.salesforce.datacloud.jdbc.core.ConnectionProperties;
import com.salesforce.datacloud.jdbc.core.DataCloudConnection;
import com.salesforce.datacloud.jdbc.core.JdbcDriverStubProvider;
import com.salesforce.datacloud.jdbc.interceptor.DatabaseAttachInterceptor;
import io.grpc.ClientInterceptor;
import io.grpc.ManagedChannelBuilder;
import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Environment for the multi-statement transaction demo: where Hyper lives, how to start/stop it,
 * and how to provision the tables. Everything environment-specific is a constant here so it can be
 * swapped in one place.
 *
 * <p>Gating: set {@code HYPER_TXN_ENDPOINT=host:port} to use an already running Hyper, or
 * {@code HYPER_TXN_IMAGE=<docker image>} to have this class start (and later stop) a container.
 */
public final class HyperTxnDemoEnv implements AutoCloseable {

    public static final String ENV_IMAGE = "HYPER_TXN_IMAGE";
    public static final String ENV_ENDPOINT = "HYPER_TXN_ENDPOINT";

    public static final String DEFAULT_HOST = "127.0.0.1";
    public static final int DEFAULT_PORT = 7483;
    public static final String CONTAINER_NAME = "hyper-txn-demo";

    /**
     * Docker args after "docker run"; the image is appended last. The PR image's default CMD has no gRPC
     * listener, so the entrypoint and every hyperd flag are spelled out. The role mapping mirrors
     * hyper_with_database.yaml (the plain hyper.yaml role cannot CREATE DATABASE). The image is linux/amd64 only.
     */
    public static final List<String> DOCKER_RUN_ARGS = Arrays.asList(
            "-d",
            "--rm",
            "--name",
            CONTAINER_NAME,
            "--platform",
            "linux/amd64",
            "-p",
            "127.0.0.1:" + DEFAULT_PORT + ":7483",
            "--entrypoint",
            "/opt/hyper/bin/hyperd");

    /** hyperd arguments, placed after the image name. */
    public static final List<String> HYPERD_ARGS = Arrays.asList(
            "--strict-settings-mode",
            "--no-password",
            "--init-user=hyper_test_admin",
            "--listen-connection",
            "tcp.grpc://0.0.0.0:7483",
            "--grpc_persist_results=true",
            "--experimental_data_type_persistence=true",
            "--grpc_transactions=1",
            "--grpc_service_roles={\"default\": {\"user\": \"hyper_test_admin\", \"authorizations\": "
                    + "[\"ERROR_DETAIL_INTERNAL\", \"DEBUG_ACCESS\", \"DATABASE_HYPER_EXTERNAL\"]}}",
            "run");

    public static final String DB_PATH = "/tmp/demo.hyper";
    public static final String DB_ALIAS = "demo";
    public static final String ORDERS = "demo.public.orders";
    public static final String EVENTS = "demo.public.order_events";

    /** Run first, with no database attached (attaching before creation gives NotFound). */
    public static final String CREATE_DATABASE = "CREATE DATABASE IF NOT EXISTS \"" + DB_PATH + "\"";

    /** Run second, on a connection that attaches {@link #DB_PATH} as {@link #DB_ALIAS}. */
    public static final List<String> SETUP_STATEMENTS = Arrays.asList(
            "CREATE TABLE IF NOT EXISTS " + ORDERS + " (order_id INTEGER, total_cents INTEGER)",
            "CREATE TABLE IF NOT EXISTS " + EVENTS + " (order_id INTEGER, event_type TEXT)");

    private final String endpoint;
    private final boolean startedContainer;

    private HyperTxnDemoEnv(String endpoint, boolean startedContainer) {
        this.endpoint = endpoint;
        this.startedContainer = startedContainer;
    }

    /** True when the env vars request a live Hyper. */
    public static boolean isConfigured() {
        return notBlank(System.getenv(ENV_IMAGE)) || notBlank(System.getenv(ENV_ENDPOINT));
    }

    /** Starts the container if needed, waits for the port, and provisions tables. */
    public static HyperTxnDemoEnv start() throws Exception {
        String ep = System.getenv(ENV_ENDPOINT);
        boolean started = false;
        if (!notBlank(ep)) {
            String image = System.getenv(ENV_IMAGE);
            if (!notBlank(image)) {
                throw new IllegalStateException("Set " + ENV_ENDPOINT + " or " + ENV_IMAGE);
            }
            List<String> cmd = new ArrayList<>(Arrays.asList("docker", "run"));
            cmd.addAll(DOCKER_RUN_ARGS);
            cmd.add(image);
            cmd.addAll(HYPERD_ARGS);
            run(cmd);
            started = true;
            ep = DEFAULT_HOST + ":" + DEFAULT_PORT;
        }
        HyperTxnDemoEnv env = new HyperTxnDemoEnv(ep, started);
        try {
            env.awaitReady();
            env.provision();
        } catch (Exception e) {
            env.close();
            throw e;
        }
        return env;
    }

    /** A connection with the demo database attached as {@link #DB_ALIAS}. The driver adds the txn opt-in itself. */
    public Connection connect() throws SQLException {
        return open(new DatabaseAttachInterceptor(DB_PATH, DB_ALIAS));
    }

    private Connection open(ClientInterceptor interceptor) throws SQLException {
        String[] hostPort = endpoint.split(":");
        ManagedChannelBuilder<?> channel = ManagedChannelBuilder.forAddress(hostPort[0], Integer.parseInt(hostPort[1]))
                .usePlaintext();
        if (interceptor != null) {
            channel = channel.intercept(interceptor);
        }
        return DataCloudConnection.of(
                JdbcDriverStubProvider.of(channel), ConnectionProperties.defaultProperties(), null);
    }

    private void awaitReady() throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        SQLException last = null;
        while (System.nanoTime() < deadline) {
            try (Connection c = open(null);
                    Statement s = c.createStatement()) {
                s.execute("SELECT 1");
                return;
            } catch (SQLException e) {
                last = e;
                Thread.sleep(1000);
            }
        }
        throw new IllegalStateException("Hyper not ready at " + endpoint, last);
    }

    private void provision() throws SQLException {
        try (Connection c = open(null);
                Statement s = c.createStatement()) {
            s.execute(CREATE_DATABASE);
        }
        try (Connection c = connect();
                Statement s = c.createStatement()) {
            for (String sql : SETUP_STATEMENTS) {
                s.execute(sql);
            }
        }
    }

    @Override
    public void close() {
        if (startedContainer) {
            try {
                run(Arrays.asList("docker", "stop", CONTAINER_NAME));
            } catch (Exception ignored) {
                // best effort
            }
        }
    }

    private static void run(List<String> cmd) throws IOException, InterruptedException {
        Process p = new ProcessBuilder(cmd).inheritIO().start();
        if (!p.waitFor(120, TimeUnit.SECONDS) || p.exitValue() != 0) {
            throw new IOException("Command failed: " + cmd);
        }
    }

    private static boolean notBlank(String s) {
        return s != null && !s.trim().isEmpty();
    }
}
