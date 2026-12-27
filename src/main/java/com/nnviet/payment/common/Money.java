package com.nnviet.payment.common;

import com.nnviet.payment.common.errors.ValidationException;
import tools.jackson.databind.JsonNode;

/**
 * Money is a long count of minor units. Every request amount enters through here:
 * only positive JSON integers pass. No double, float or BigDecimal anywhere near money.
 */
public final class Money {

    private Money() {
    }

    /** 10.0, 1e3, "100" and anything above 64 bits are refused, not converted. */
    public static long requireAmount(JsonNode jsonValue) {
        if (jsonValue == null || jsonValue.isNull()) {
            throw new ValidationException("amount is required");
        }
        if (!jsonValue.isInt() && !jsonValue.isLong()) {
            throw new ValidationException(
                    "amount must be an integer number of minor units (no decimals)");
        }
        long amount = jsonValue.longValue();
        if (amount <= 0) {
            throw new ValidationException("amount must be positive");
        }
        return amount;
    }

    /** Overflow-safe addition for balance arithmetic. */
    public static long add(long a, long b) {
        try {
            return Math.addExact(a, b);
        } catch (ArithmeticException e) {
            throw new ValidationException("amount overflows balance capacity");
        }
    }
}
