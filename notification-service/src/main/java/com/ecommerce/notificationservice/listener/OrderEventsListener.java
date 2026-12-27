package com.ecommerce.notificationservice.listener;

import com.ecommerce.notificationservice.entity.Notification;
import com.ecommerce.notificationservice.event.OrderCancelledEvent;
import com.ecommerce.notificationservice.event.OrderCompletedEvent;
import com.ecommerce.notificationservice.repository.NotificationRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

@Component
public class OrderEventsListener {

    private static final Logger log = LoggerFactory.getLogger(OrderEventsListener.class);

    private final NotificationRepository notificationRepository;
    private final ObjectMapper objectMapper;

    public OrderEventsListener(NotificationRepository notificationRepository, ObjectMapper objectMapper) {
        this.notificationRepository = notificationRepository;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = "order.completed", groupId = "notification-service-group")
    @Transactional
    public void onOrderCompleted(String payload) throws Exception {
        OrderCompletedEvent event = objectMapper.readValue(payload, OrderCompletedEvent.class);
        String message = "Votre commande #" + event.orderId() + " est confirmée, merci pour votre achat !";
        save(event.orderId(), "ORDER_COMPLETED", message);
        log.info("[EMAIL SIMULÉ] commande {} -> {}", event.orderId(), message);
    }

    @KafkaListener(topics = "order.cancelled", groupId = "notification-service-group")
    @Transactional
    public void onOrderCancelled(String payload) throws Exception {
        OrderCancelledEvent event = objectMapper.readValue(payload, OrderCancelledEvent.class);
        String message = "Votre commande #" + event.orderId() + " a été annulée : " + event.reason();
        save(event.orderId(), "ORDER_CANCELLED", message);
        log.info("[EMAIL SIMULÉ] commande {} -> {}", event.orderId(), message);
    }

    private void save(Long orderId, String type, String message) {
        notificationRepository.save(Notification.builder()
                .orderId(orderId)
                .type(type)
                .message(message)
                .sentAt(Instant.now())
                .build());
    }
}
