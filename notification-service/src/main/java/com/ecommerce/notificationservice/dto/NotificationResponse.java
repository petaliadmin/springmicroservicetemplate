package com.ecommerce.notificationservice.dto;

import java.time.Instant;

public record NotificationResponse(
        Long id,
        Long orderId,
        String type,
        String message,
        Instant sentAt
) {
}
