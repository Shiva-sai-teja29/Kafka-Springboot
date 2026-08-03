package com.kafka.consumer.event;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Transient;
import lombok.*;
import org.springframework.data.domain.Persistable;

import java.time.LocalDateTime;

@Entity
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class KafkaCreatedEvent implements Persistable<Long> {

        @Id
        private Long workId;
        private String title;
        private String employeeId;
        private String createdAt;

        @Transient
        private boolean isNew = true;

        @Override
        public Long getId() {
                return workId;
        }

        @Override
        public boolean isNew() {
                return isNew;
        }
}