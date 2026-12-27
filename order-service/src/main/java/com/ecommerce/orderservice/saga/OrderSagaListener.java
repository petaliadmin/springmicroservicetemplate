package com.ecommerce.orderservice.saga;

import com.ecommerce.orderservice.entity.Order;
import com.ecommerce.orderservice.entity.OrderStatus;
import com.ecommerce.orderservice.event.OrderCancelledEvent;
import com.ecommerce.orderservice.event.OrderCompletedEvent;
import com.ecommerce.orderservice.event.PaymentFailedEvent;
import com.ecommerce.orderservice.event.PaymentSucceededEvent;
import com.ecommerce.orderservice.outbox.KafkaTopics;
import com.ecommerce.orderservice.outbox.OutboxWriter;
import com.ecommerce.orderservice.repository.OrderRepository;
import com.ecommerce.orderservice.service.OrderNotFoundException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

/**
 * Orchestrateur de la saga côté order-service : réagit à l'issue du paiement
 * et décide de l'état final de la commande. Toute publication d'événement
 * repasse par l'Outbox (jamais d'envoi Kafka direct ici).
 */
@Component
public class OrderSagaListener {

    private static final Logger log = LoggerFactory.getLogger(OrderSagaListener.class);

    private final OrderRepository orderRepository;
    private final OutboxWriter outboxWriter;
    private final ObjectMapper objectMapper;

    public OrderSagaListener(OrderRepository orderRepository, OutboxWriter outboxWriter, ObjectMapper objectMapper) {
        this.orderRepository = orderRepository;
        this.outboxWriter = outboxWriter;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaTopics.PAYMENT_SUCCEEDED, groupId = "order-service-saga")
    @Transactional
    public void onPaymentSucceeded(String payload) throws Exception {
        PaymentSucceededEvent event = objectMapper.readValue(payload, PaymentSucceededEvent.class);
        Order order = getOrder(event.orderId());
        order.setStatus(OrderStatus.CONFIRMED);
        order.setUpdatedAt(Instant.now());
        orderRepository.save(order);
        outboxWriter.append("ORDER", order.getId().toString(), "ORDER_COMPLETED",
                new OrderCompletedEvent(order.getId()));
        log.info("Commande {} confirmée après paiement réussi", order.getId());
    }

    @KafkaListener(topics = KafkaTopics.PAYMENT_FAILED, groupId = "order-service-saga")
    @Transactional
    public void onPaymentFailed(String payload) throws Exception {
        PaymentFailedEvent event = objectMapper.readValue(payload, PaymentFailedEvent.class);
        Order order = getOrder(event.orderId());
        order.setStatus(OrderStatus.CANCELLED);
        order.setUpdatedAt(Instant.now());
        orderRepository.save(order);
        outboxWriter.append("ORDER", order.getId().toString(), "ORDER_CANCELLED",
                new OrderCancelledEvent(order.getId(), event.reason()));
        log.info("Commande {} annulée : {}", order.getId(), event.reason());
    }

    private Order getOrder(Long orderId) {
        return orderRepository.findById(orderId).orElseThrow(() -> new OrderNotFoundException(orderId));
    }
}
