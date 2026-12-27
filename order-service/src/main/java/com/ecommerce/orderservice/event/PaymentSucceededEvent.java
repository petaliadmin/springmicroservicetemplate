package com.ecommerce.orderservice.event;

import java.math.BigDecimal;

public record PaymentSucceededEvent(
        Long orderId,
        BigDecimal amount
) {
}
