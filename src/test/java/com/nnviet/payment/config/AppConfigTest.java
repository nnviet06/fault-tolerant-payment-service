package com.nnviet.payment.config;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class AppConfigTest {

    @Test
    void aSweepBatchThatCanSettleNothingIsRefused() {
        assertThrows(IllegalArgumentException.class,
                () -> AppConfig.from(Map.of("SWEEP_BATCH_SIZE", "0")));
        assertEquals(1, AppConfig.from(Map.of("SWEEP_BATCH_SIZE", "1")).sweepBatchSize());
    }
}
