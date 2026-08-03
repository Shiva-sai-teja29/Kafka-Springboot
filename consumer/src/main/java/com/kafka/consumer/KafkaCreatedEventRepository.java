package com.kafka.consumer;

import com.kafka.consumer.event.KafkaCreatedEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface KafkaCreatedEventRepository extends JpaRepository<KafkaCreatedEvent, Long> {
}
