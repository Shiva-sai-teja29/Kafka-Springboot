package com.shiva.kafka.event;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class KafkaCreatedEvent {

    @NotNull(message = "workId is required")
    private Long workId;

    @NotBlank(message = "title is required")
    private String title;

    @NotBlank(message = "employeeId is required")
    private String employeeId;

    @NotBlank(message = "createdAt is required")
    private String createdAt;
}