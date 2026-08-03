package com.shiva.kafka;

import com.shiva.kafka.event.KafkaCreatedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import org.springframework.util.Assert;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service
@RequiredArgsConstructor
@Slf4j
public class EventProducer {

    private static final String TOPIC = "practise.kafka";
    private final KafkaTemplate<String, KafkaCreatedEvent> kafkaTemplate;

    public CompletableFuture<SendResult<String, KafkaCreatedEvent>> publish(KafkaCreatedEvent event) {
        Assert.notNull(event, "event must not be null");
        String key = event.getWorkId() != null ? String.valueOf(event.getWorkId()) : UUID.randomUUID().toString();

        return kafkaTemplate.send(TOPIC, key, event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish event for workId={}", event.getWorkId(), ex);
                    } else if (result != null) {
                        RecordMetadata metadata = result.getRecordMetadata();
                        log.info("Published event to topic={} partition={} offset={}",
                                metadata.topic(),
                                metadata.partition(),
                                metadata.offset());
                    }
                });
    }
}