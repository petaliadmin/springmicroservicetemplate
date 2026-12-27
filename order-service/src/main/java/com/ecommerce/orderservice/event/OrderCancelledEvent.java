package com.ecommerce.orderservice.event;

public record OrderCancelledEvent(
        Long orderId,
        String reason
) {
}
