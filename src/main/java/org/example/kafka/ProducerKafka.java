package org.example.kafka;


import org.example.records.User;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class ProducerKafka {


    private final KafkaTemplate<String, Object> kafkaTemplate;

    public ProducerKafka(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void send(String topic, User message) {
        kafkaTemplate.send(topic, message);
    }

}
