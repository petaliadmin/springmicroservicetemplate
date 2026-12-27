package com.ecommerce.notificationservice.event;

public record OrderCompletedEvent(
        Long orderId
) {
}
