package org.example.controller;

import org.example.kafka.ProducerKafka;
import org.example.records.User;
import org.springframework.web.bind.annotation.*;

import java.util.HashSet;

@RestController
@RequestMapping("/api/kafka")
public class ControllerKafka {

    private final ProducerKafka producerKafka;
    private final HashSet<User> db;

    public ControllerKafka(ProducerKafka producerKafka,
                           HashSet<User> db) {
        this.producerKafka = producerKafka;
        this.db = db;
    }

    @PostMapping("/save")
    public String send(@RequestBody User message) {
        producerKafka.send("topic", message);
        return String.format("Successfully send: %s", message);
    }

    @GetMapping("/search_all")
    public HashSet<User> getDb() {
        return db;
    }

}
