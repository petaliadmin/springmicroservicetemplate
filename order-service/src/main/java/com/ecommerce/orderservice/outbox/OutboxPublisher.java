package com.ecommerce.orderservice.outbox;

import com.ecommerce.orderservice.entity.OutboxEvent;
import com.ecommerce.orderservice.repository.OutboxEventRepository;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.Map;

@Component
public class OutboxPublisher {

    private static final Map<String, String> EVENT_TYPE_TO_TOPIC = Map.of(
            "ORDER_CREATED", KafkaTopics.ORDER_CREATED,
            "ORDER_COMPLETED", KafkaTopics.ORDER_COMPLETED,
            "ORDER_CANCELLED", KafkaTopics.ORDER_CANCELLED
    );

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    public OutboxPublisher(OutboxEventRepository outboxEventRepository, KafkaTemplate<String, String> kafkaTemplate) {
        this.outboxEventRepository = outboxEventRepository;
        this.kafkaTemplate = kafkaTemplate;
    }

    @Scheduled(fixedDelay = 500)
    @Transactional
    public void publishPendingEvents() {
        List<OutboxEvent> pending = outboxEventRepository.findTop100ByPublishedFalseOrderByCreatedAtAsc();
        for (OutboxEvent event : pending) {
            String topic = resolveTopic(event.getEventType());
            kafkaTemplate.send(topic, event.getAggregateId(), event.getPayload())
                    .whenComplete((result, ex) -> {
                        if (ex == null) {
                            event.setPublished(true);
                            event.setPublishedAt(Instant.now());
                            outboxEventRepository.save(event);
                        }
                    });
        }
    }

    private String resolveTopic(String eventType) {
        String topic = EVENT_TYPE_TO_TOPIC.get(eventType);
        if (topic == null) {
            throw new IllegalStateException("Topic inconnu pour le type d'événement " + eventType);
        }
        return topic;
    }
}
