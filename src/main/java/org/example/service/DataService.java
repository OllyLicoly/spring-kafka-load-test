package org.example.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Service
public class DataService {
    private static final int BATCH_SIZE = 100;
    private final Queue<String> ids = new ConcurrentLinkedQueue<>();
    private final KafkaProducerService kafkaProducerService;
    private final ObjectMapper objectMapper;
    private static final Logger log = LoggerFactory.getLogger(DataService.class);

    public DataService(KafkaProducerService kafkaProducerService, ObjectMapper objectMapper) {
        this.kafkaProducerService = kafkaProducerService;
        this.objectMapper = objectMapper;
    }

    public synchronized void add(String id) {
        ids.add(id);
        if (ids.size() >= BATCH_SIZE) {
            sendBatchToKafka();
        }
    }

    private void sendBatchToKafka() {
        try {
            List<String> batch = new ArrayList<>(ids);
            log.info("POST: sending batch to Kafka, size={}", batch.size());
            String message = objectMapper.writeValueAsString(batch);

            kafkaProducerService.sendAndWait(message);

            ids.clear();
            log.info("POST: batch sent successfully, buffer size after clear={}", ids.size());
        } catch (Exception e) {
            log.error("POST: failed to send batch to Kafka", e);
            throw new RuntimeException("Failed to send batch to Kafka", e);
        }
    }

}
