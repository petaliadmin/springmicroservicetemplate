package com.ecommerce.notificationservice.service;

import com.ecommerce.notificationservice.dto.NotificationResponse;
import com.ecommerce.notificationservice.repository.NotificationRepository;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class NotificationService {

    private final NotificationRepository notificationRepository;

    NotificationService(NotificationRepository notificationRepository) {
        this.notificationRepository = notificationRepository;
    }

    public List<NotificationResponse> findAll() {
        return notificationRepository.findAll().stream()
                .map(n -> new NotificationResponse(n.getId(), n.getOrderId(), n.getType(), n.getMessage(), n.getSentAt()))
                .toList();
    }
}
