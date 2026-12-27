package com.ecommerce.notificationservice.event;

public record OrderCancelledEvent(
        Long orderId,
        String reason
) {
}
