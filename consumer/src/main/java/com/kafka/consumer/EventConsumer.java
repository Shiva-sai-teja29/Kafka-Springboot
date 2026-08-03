package com.kafka.consumer;

import com.kafka.consumer.event.KafkaCreatedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class EventConsumer {

    private final KafkaCreatedEventRepository kafkaCreatedEventRepository;

    @KafkaListener(topics = "practise.kafka", groupId = "practise-group")
    public void consume(KafkaCreatedEvent event, Acknowledgment ack) {
        if (event == null) {
            throw new IllegalArgumentException("Received event must not be null");
        }

        try {
            process(event);
            ack.acknowledge();
            log.info("Consumed event successfully: {}", event);
        } catch (Exception ex) {
            log.error("Failed to process Kafka event: {}", event, ex);
            throw new IllegalStateException("Failed to process Kafka event", ex);
        }
    }

    private void process(KafkaCreatedEvent event) {
        kafkaCreatedEventRepository.save(event);
    }
}