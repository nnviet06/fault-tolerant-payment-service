package com.nnviet.payment;

import com.nnviet.payment.config.AppConfig;
import io.vertx.mutiny.core.Vertx;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/** Entry point: starts Vert.x, deploys MainVerticle and stops it in order on SIGTERM or Ctrl+C. */
public final class Main {

    /** Time to close the connections, on top of the wait for running work. */
    private static final long CLOSE_WAIT_MS = 4_000;

    private static final Logger log = LoggerFactory.getLogger(Main.class);

    private Main() {
    }

    public static void main(String[] args) {
        AppConfig config = AppConfig.fromEnv();
        Vertx vertx = Vertx.vertx();
        vertx.deployVerticle(new MainVerticle(config))
                .subscribe().with(
                        deploymentId -> {
                            // only once started: a failed start exits from a Vert.x thread,
                            // and a hook waiting for Vert.x there would block itself
                            Runtime.getRuntime().addShutdownHook(
                                    new Thread(() -> stop(vertx, config), "shutdown"));
                            log.info("service started (deployment {})", deploymentId);
                        },
                        failure -> {
                            log.error("service failed to start", failure);
                            System.exit(1);
                        });
    }

    private static void stop(Vertx vertx, AppConfig config) {
        try {
            vertx.close().await().atMost(
                    Duration.ofMillis(config.shutdownTimeoutMs() + CLOSE_WAIT_MS));
            log.info("service stopped");
        } catch (RuntimeException e) {
            log.warn("service did not stop cleanly: {}", e.toString());
        }
    }
}
