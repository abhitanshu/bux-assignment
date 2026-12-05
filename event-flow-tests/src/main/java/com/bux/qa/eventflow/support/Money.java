package com.bux.qa.eventflow.support;

import java.math.BigDecimal;
import java.math.RoundingMode;

/** Money as decimal strings with 2 places. BigDecimal only, never double. */
public final class Money {
    public static String subtract(String a, String b) {
        return format(new BigDecimal(a).subtract(new BigDecimal(b)));
    }

    public static String add(String a, String b) {
        return format(new BigDecimal(a).add(new BigDecimal(b)));
    }

    public static String format(BigDecimal value) {
        return value.setScale(2, RoundingMode.UNNECESSARY).toPlainString();
    }

    private Money() {}
}
