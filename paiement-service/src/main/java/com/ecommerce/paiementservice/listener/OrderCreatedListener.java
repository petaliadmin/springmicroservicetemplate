package com.ecommerce.paiementservice.listener;

import com.ecommerce.paiementservice.entity.Payment;
import com.ecommerce.paiementservice.entity.PaymentStatus;
import com.ecommerce.paiementservice.event.OrderCreatedEvent;
import com.ecommerce.paiementservice.event.PaymentFailedEvent;
import com.ecommerce.paiementservice.event.PaymentSucceededEvent;
import com.ecommerce.paiementservice.outbox.KafkaTopics;
import com.ecommerce.paiementservice.outbox.OutboxWriter;
import com.ecommerce.paiementservice.repository.PaymentRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;

@Component
public class OrderCreatedListener {

    private static final Logger log = LoggerFactory.getLogger(OrderCreatedListener.class);

    /** Montant au-delà duquel le paiement simulé échoue (démonstration du chemin d'erreur de la saga). */
    private static final BigDecimal FAILURE_THRESHOLD = BigDecimal.valueOf(10_000);

    private final PaymentRepository paymentRepository;
    private final OutboxWriter outboxWriter;
    private final ObjectMapper objectMapper;

    public OrderCreatedListener(PaymentRepository paymentRepository, OutboxWriter outboxWriter, ObjectMapper objectMapper) {
        this.paymentRepository = paymentRepository;
        this.outboxWriter = outboxWriter;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaTopics.ORDER_CREATED, groupId = "paiement-service-group")
    @Transactional
    public void onOrderCreated(String payload) throws Exception {
        OrderCreatedEvent event = objectMapper.readValue(payload, OrderCreatedEvent.class);

        if (paymentRepository.findByOrderId(event.orderId()).isPresent()) {
            log.info("Paiement déjà traité pour la commande {}, message ignoré (idempotence)", event.orderId());
            return;
        }

        boolean succeeded = event.totalAmount().compareTo(FAILURE_THRESHOLD) <= 0;

        Payment payment = Payment.builder()
                .orderId(event.orderId())
                .amount(event.totalAmount())
                .status(succeeded ? PaymentStatus.SUCCEEDED : PaymentStatus.FAILED)
                .createdAt(Instant.now())
                .build();
        payment = paymentRepository.save(payment);

        if (succeeded) {
            outboxWriter.append("PAYMENT", payment.getId().toString(), "PAYMENT_SUCCEEDED",
                    new PaymentSucceededEvent(event.orderId(), event.totalAmount()));
            log.info("Paiement réussi pour la commande {}", event.orderId());
        } else {
            outboxWriter.append("PAYMENT", payment.getId().toString(), "PAYMENT_FAILED",
                    new PaymentFailedEvent(event.orderId(), event.totalAmount(), "Montant supérieur au plafond autorisé"));
            log.info("Paiement refusé pour la commande {} (montant {})", event.orderId(), event.totalAmount());
        }
    }
}
