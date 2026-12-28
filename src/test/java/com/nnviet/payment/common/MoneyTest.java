package com.nnviet.payment.common;

import com.nnviet.payment.common.errors.ValidationException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MoneyTest {

    /** Reads the amount the way a request does. */
    private static long amount(String json) {
        return Money.requireAmount(Json.parse("{\"amount\":" + json + "}").get("amount"));
    }

    @Test
    void acceptsIntegerAndLongMinorUnits() {
        assertEquals(100L, amount("100"));
        assertEquals(9_000_000_000L, amount("9000000000"));
    }

    @Test
    void rejectsMissingAmount() {
        assertThrows(ValidationException.class, () -> Money.requireAmount(null));
        assertThrows(ValidationException.class, () -> amount("null"));
    }

    @Test
    void rejectsFractionalAmounts() {
        assertThrows(ValidationException.class, () -> amount("10.5"));
        assertThrows(ValidationException.class, () -> amount("10.0"));
        assertThrows(ValidationException.class, () -> amount("1e3"));
    }

    @Test
    void rejectsNonNumericAmounts() {
        assertThrows(ValidationException.class, () -> amount("\"100\""));
    }

    @Test
    void rejectsAmountsAbove64Bits() {
        assertEquals(Long.MAX_VALUE, amount("9223372036854775807"));
        assertThrows(ValidationException.class, () -> amount("9223372036854775808"));
    }

    @Test
    void rejectsZeroAndNegative() {
        assertThrows(ValidationException.class, () -> amount("0"));
        assertThrows(ValidationException.class, () -> amount("-5"));
    }

    @Test
    void addIsOverflowSafe() {
        assertEquals(300L, Money.add(100L, 200L));
        assertThrows(ValidationException.class, () -> Money.add(Long.MAX_VALUE, 1L));
    }
}
