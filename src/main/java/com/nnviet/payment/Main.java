package com.nnviet.payment;

import com.nnviet.payment.common.bench.PhaseTimings;
import com.nnviet.payment.config.AppConfig;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.webmvc.autoconfigure.error.ErrorMvcAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.util.Map;

/** Entry point. Spring stops the service in order on SIGTERM or Ctrl+C. */
// ErrorMapper answers every error, so Spring's own /error page is left out
@SpringBootApplication(exclude = ErrorMvcAutoConfiguration.class)
public class Main {

    public static void main(String[] args) {
        start(AppConfig.fromEnv());
    }

    /** AppConfig decides these settings; first in the list, so Spring's own env vars cannot. */
    static ConfigurableApplicationContext start(AppConfig config) {
        SpringApplication app = new SpringApplication(Main.class);
        app.addInitializers(context -> {
            context.getEnvironment().getPropertySources().addFirst(
                    new MapPropertySource("appConfig", Map.of(
                            "server.port", config.httpPort(),
                            "server.tomcat.threads.max", config.requestThreads(),
                            "spring.lifecycle.timeout-per-shutdown-phase",
                            config.shutdownTimeoutMs() + "ms",
                            "bench.timing", PhaseTimings.global().enabled())));
            context.getBeanFactory().registerSingleton("appConfig", config);
        });
        return app.run();
    }
}
