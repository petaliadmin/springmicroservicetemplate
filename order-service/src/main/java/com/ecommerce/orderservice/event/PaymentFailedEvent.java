package com.ecommerce.orderservice.event;

import java.math.BigDecimal;

public record PaymentFailedEvent(
        Long orderId,
        BigDecimal amount,
        String reason
) {
}
