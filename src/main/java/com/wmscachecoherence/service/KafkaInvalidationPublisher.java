package com.wmscachecoherence.service;

import com.wmscachecoherence.event.InvalidationEvent;
import com.wmscachecoherence.event.InvalidationPublisher;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true")
public class KafkaInvalidationPublisher implements InvalidationPublisher {
    private final KafkaTemplate<String, InvalidationEvent> template;
    private final String topic;

    public KafkaInvalidationPublisher(KafkaTemplate<String, InvalidationEvent> template,
                                      @Value("${app.kafka.topic:cache_invalidation}") String topic) {
        this.template = template;
        this.topic = topic;
    }

    @Override
    public void publish(InvalidationEvent event) {
        template.send(topic, event.key(), event);
    }
}
