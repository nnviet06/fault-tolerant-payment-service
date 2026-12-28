package com.nnviet.payment.common.bench;

import com.nnviet.payment.common.Json;
import com.nnviet.payment.common.web.Web;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

/** Timing endpoints for benchmarks; exist only with BENCH_TIMING=true. */
@RestController
@ConditionalOnBooleanProperty("bench.timing")
public class TimingsController {

    private static final Logger log = LoggerFactory.getLogger(TimingsController.class);

    private final PhaseTimings timings = PhaseTimings.global();

    public TimingsController() {
        log.warn("BENCH_TIMING=true: phase timings enabled, /debug/timings exposed");
    }

    @GetMapping("/debug/timings")
    ResponseEntity<String> snapshot() {
        return Web.json(200, timings.snapshot());
    }

    @PostMapping("/debug/timings/reset")
    ResponseEntity<String> reset() {
        timings.reset();
        return Web.json(200, Json.object().put("reset", true));
    }
}
