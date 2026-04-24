package org.example.controller;

import org.example.model.DataRequest;
import org.example.service.DataService;
import org.example.service.KafkaConsumerService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@RestController
@RequestMapping("/api/data")
public class DataController {

    private final DataService dataService;
    private final KafkaConsumerService kafkaConsumerService;
    private static final Logger log = LoggerFactory.getLogger(DataController.class);

    public DataController(DataService dataService, KafkaConsumerService kafkaConsumerService) {
        this.dataService = dataService;
        this.kafkaConsumerService = kafkaConsumerService;
    }

    @PostMapping
    public ResponseEntity<Void> save(@RequestBody DataRequest request) {
        dataService.add(request.getId());
        return ResponseEntity.ok().build();
    }

    @GetMapping
    public ResponseEntity<List<String>> getAll() {
        log.debug("GET /api/data called");
        List<String> ids = kafkaConsumerService.readNewIds();
        log.debug("GET /api/data response size = {}", ids.size());
        return ResponseEntity.ok(ids);
    }
}
