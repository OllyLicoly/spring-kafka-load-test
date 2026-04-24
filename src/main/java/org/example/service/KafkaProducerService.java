package org.example.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Service
public class KafkaProducerService {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final String topic;
    private static final Logger log = LoggerFactory.getLogger(KafkaProducerService.class);

    public KafkaProducerService(
            KafkaTemplate<String, String> kafkaTemplate,
            @Value("${app.kafka.topic}") String topic
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    public void sendAndWait(String message) {
        try {
            log.info("PRODUCER: sending message to topic={}", topic);
            kafkaTemplate.send(topic, message).get();
            log.info("PRODUCER: message sent successfully");
        } catch (Exception e) {
            log.error("PRODUCER: failed to send message to Kafka", e);
            throw new RuntimeException("Failed to send message to Kafka", e);
        }
    }

}
