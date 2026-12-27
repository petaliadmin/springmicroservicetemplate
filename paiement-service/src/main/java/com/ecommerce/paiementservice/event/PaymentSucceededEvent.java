package com.ecommerce.paiementservice.event;

import java.math.BigDecimal;

public record PaymentSucceededEvent(
        Long orderId,
        BigDecimal amount
) {
}
