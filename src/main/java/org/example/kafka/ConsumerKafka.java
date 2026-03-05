package org.example.kafka;


import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.example.records.User;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.HashSet;

@Service
public class ConsumerKafka {

    private final HashSet<User> db;

    public ConsumerKafka(HashSet<User> db) {
        this.db = db;
    }

    @KafkaListener(topics = "topic", groupId = "my-application-group")
    public void listener(ConsumerRecord<String, User> user) {

            db.add(user.value());

    }
}