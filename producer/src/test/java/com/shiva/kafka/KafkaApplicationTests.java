package com.shiva.kafka;

import com.shiva.kafka.event.KafkaCreatedEvent;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = "practise.kafka")
class KafkaApplicationTests {

    @Autowired
    private EventProducer producer;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Test
    void publishesEventSuccessfully() throws Exception {
        var consumer = new DefaultKafkaConsumerFactory<String, KafkaCreatedEvent>(
                KafkaTestUtils.consumerProps(embeddedKafka, "test-group", true),
                new org.apache.kafka.common.serialization.StringDeserializer(),
                new org.springframework.kafka.support.serializer.JsonDeserializer<>(KafkaCreatedEvent.class))
                .createConsumer();
        embeddedKafka.consumeFromAnEmbeddedTopic(consumer, "practise.kafka");

        producer.publish(new KafkaCreatedEvent(1L, "Starry Night", "artist1", "2026-07-31T12:02:00Z"));

        var record = KafkaTestUtils.getSingleRecord(consumer, "practise.kafka");
        assertThat(record.value().getTitle()).isEqualTo("Starry Night");
    }
}
