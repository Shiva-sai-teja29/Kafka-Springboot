Kafka + Spring Boot — Event-Driven Practice Project

A hands-on Spring Boot application demonstrating Apache Kafka producer/consumer patterns, built while learning event-driven architecture from the ground up — local KRaft-mode Kafka, JSON serialization, dead-letter topics, manual offset commits, and JPA persistence of consumed events.

What this project covers
-> Producer — publishes domain events to Kafka using KafkaTemplate, keyed for partition ordering
-> Consumer — @KafkaListener with manual acknowledgment (at-least-once delivery)
-> Error handling — DefaultErrorHandler with retry + backoff, routing failed messages to a Dead Letter Topic (DLT) after exhausting retries
-> Serialization — JsonSerializer/JsonDeserializer wrapped in ErrorHandlingDeserializer to prevent poison-pill messages from crashing the consumer
-> Persistence — consumed events saved via Spring Data JPA (H2 in-memory for local dev)
-> Local infra — Docker Compose running Kafka in KRaft mode (no Zookeeper) + Kafka UI for visual topic/message inspection
----> Tech stack <---
Language -	Java 21
Framework -	Spring Boot
Messaging	- Apache Kafka (Confluent images, KRaft mode)
Persistence -	Spring Data JPA + H2 (in-memory)
Build	- Maven
Local tooling	- Docker Compose, Kafka UI (provectuslabs)
Architecture
[POST /sendMessage] → [EventProducer] → Kafka Topic → [EventConsumer] → [JPA Repository] → H2 DB
                                              │
                                    (on failure, after retries)
                                              ▼
                                     Dead Letter Topic (.dlt)
                                     
Prerequisites: Java 21+, Maven 3.9+, Docker & Docker Compose

---> Getting started <---
1. Start Kafka locally
-->docker compose up -d
            This spins up:
A single-node Kafka broker in KRaft mode on localhost:9092
Kafka UI at http://localhost:8090

2. Run the application
mvn clean install
mvn spring-boot:run

App runs on http://localhost:8081.

3. Publish a test event

curl -X POST http://localhost:8081/sendMessage \
  -H "Content-Type: application/json" \
  -d '{"workId": 1, "title": "Test Event", "employeeId": "emp-001", "createdAt": "2026-08-01T10:00:00Z"}'
  
4. Verify
Check Kafka UI (localhost:8090) → Topics → confirm the message landed
Check the H2 console at http://localhost:8081/h2-console (JDBC URL: jdbc:h2:mem:testdb, user sa, no password) → confirm the row was persisted
Configuration

Key properties (application.properties):

spring.kafka.consumer.group-id	--> Consumer group for load-balanced partition assignment
spring.kafka.consumer.properties.spring.json.value.default.type	--> Target class for JSON deserialization (since type headers are disabled)
spring.kafka.consumer.enable-auto-commit=false	--> Manual ack — offsets only commit after successful processing
spring.kafka.listener.ack-mode=manual_immediate	--> Pairs with manual Acknowledgment.acknowledge() calls
spring.kafka.producer.acks=all	--> Wait for all in-sync replicas before considering a send successful



ApacheKafka-UI
<img width="550" height="371" alt="image" src="https://github.com/user-attachments/assets/95a122b8-8f52-41f5-a5f7-ac3ae823b0b8" />

<img width="1068" height="641" alt="image" src="https://github.com/user-attachments/assets/e0767f0a-c2eb-43e4-a41b-21d368f49cc2" />


![Uploading image.png…]()



                          Lessons learned / gotchas hit along the way

A few real issues debugged while building this, kept here as notes for future-me:

A. JsonDeserializer needs an explicit target type if spring.json.use.type.headers=false is set — otherwise it throws IllegalStateException: No type information in headers.
B. Wrap JsonDeserializer in ErrorHandlingDeserializer — without it, a single malformed message crashes the poll loop instead of routing cleanly to the DLT.
C. @RequestBody is mandatory on controller methods accepting JSON — without it, Spring silently binds an empty object from query params instead of the request body.
C. Entities with manually-assigned @Id values need Persistable<T> — otherwise Spring Data JPA assumes a non-null ID means "update," calls merge() on a row that was never inserted, and throws a misleading ObjectOptimisticLockingFailureException on every save.
4. Kafka UI needs the exact env var name — KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS (a typo here fails silently, leaving Kafka UI showing zero clusters).

