package com.ecommerce.orderservice.event;

public record OrderCompletedEvent(
        Long orderId
) {
}
