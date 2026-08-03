package com.shiva.kafka.controller;

import com.shiva.kafka.EventProducer;
import com.shiva.kafka.event.KafkaCreatedEvent;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/kafka")
@RequiredArgsConstructor
public class EventController {

    private final EventProducer eventProducer;

    @PostMapping("/sendMessage")
    public ResponseEntity<String> sendMessage(@Valid @RequestBody KafkaCreatedEvent event) {
        eventProducer.publish(event);
        return ResponseEntity.accepted().body("Message accepted for publication");
    }

    @GetMapping("/")
    public String greeting() {
        return "Hello World";
    }
}
