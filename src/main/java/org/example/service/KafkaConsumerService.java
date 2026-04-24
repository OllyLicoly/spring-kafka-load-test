package org.example.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.springframework.stereotype.Service;

import javax.annotation.PreDestroy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Service
public class KafkaConsumerService {
    private final Consumer<String, String> consumer;
    private final ObjectMapper objectMapper;
    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerService.class);


    public KafkaConsumerService(Consumer<String, String> consumer, ObjectMapper objectMapper) {
        this.consumer = consumer;
        this.objectMapper = objectMapper;
    }

    public synchronized List<String> readNewIds() {
        try {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
            log.info("GET: polled records count={}", records.count());
            List<String> result = new ArrayList<>();
            for (ConsumerRecord<String, String> record : records) {
                List<String> batch = objectMapper.readValue(
                        record.value(),
                        new TypeReference<List<String>>() {}
                );
                result.addAll(batch);
            }
            if (!records.isEmpty()) {
                log.info("GET: committing offsets");
                consumer.commitSync();
                log.info("GET: commit done, returned ids count={}", result.size());
            }
            return result;
        } catch (Exception e) {
            log.error("GET: failed to read messages from Kafka", e);
            throw new RuntimeException("Failed to read messages from Kafka", e);
        }
    }

    @PreDestroy
    public void close() {
        log.info("Closing Kafka consumer");
        consumer.close();
    }
}
