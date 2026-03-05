package org.example.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.example.records.User;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;

@Configuration
public class KafkaConfig {

    @Value("${server.kafka.bootstrap-servers}")
    private String bootstrapServers;
    @Value("${server.kafka.producer.key-serializer}")
    private String keySerializer;
    @Value("${server.kafka.producer.value-serializer}")
    private String valueSerializer;
    @Value("${server.kafka.producer.backs}")
    private String backs;
    @Value("${server.kafka.producer.retries}")
    private int retries;
    @Value("${server.kafka.producer.retriesBackoffMs}")
    private int retriesBackoffMs;
    @Value("${server.kafka.producer.batchSize}")
    private int batchSize;
    @Value("${server.kafka.producer.lingerMs}")
    private int lingerMs;
    @Value("${server.kafka.producer.compressionType}")
    private String compressionType;

    @Bean
    public ProducerFactory<String, Object> stringKafkaProperties(){
        Map<String, Object> kafkaProperties = new HashMap<>();
        kafkaProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        kafkaProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, keySerializer);
        kafkaProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, valueSerializer);

        kafkaProperties.put(ProducerConfig.ACKS_CONFIG, backs);
        kafkaProperties.put(ProducerConfig.RETRIES_CONFIG, retries);
        kafkaProperties.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, retriesBackoffMs);
        kafkaProperties.put(ProducerConfig.BATCH_SIZE_CONFIG, batchSize);
        kafkaProperties.put(ProducerConfig.LINGER_MS_CONFIG, lingerMs);
        kafkaProperties.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, compressionType);

        return new DefaultKafkaProducerFactory<>(kafkaProperties);
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(){
        return new KafkaTemplate<>(stringKafkaProperties());
    }



    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        configProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configProps.put(ConsumerConfig.GROUP_ID_CONFIG, "my-application-group");
        configProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        configProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        configProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        configProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);

        // Настройки JSON десериализации
        configProps.put(JsonDeserializer.TRUSTED_PACKAGES, "*");
        configProps.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);
        configProps.put(JsonDeserializer.VALUE_DEFAULT_TYPE, "org.example.records.User");

        return new DefaultKafkaConsumerFactory<>(configProps);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        factory.setConcurrency(3);
        return factory;
    }

    @Bean
    public HashSet<User> db(){
        return new HashSet<>();
    }
}
