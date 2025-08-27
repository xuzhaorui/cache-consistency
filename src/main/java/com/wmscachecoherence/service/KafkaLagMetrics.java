package com.wmscachecoherence.service;

import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true")
public class KafkaLagMetrics {
    private final AdminClient adminClient;
    private final String topic;
    private final String groupId;

    public KafkaLagMetrics(AdminClient adminClient,
                           MeterRegistry registry,
                           @Value("${app.kafka.topic:cache_invalidation}") String topic,
                           @Value("${spring.kafka.consumer.group-id:cache_invalidator}") String groupId) {
        this.adminClient = adminClient;
        this.topic = topic;
        this.groupId = groupId;
        registry.gauge("consumer.lag", this, KafkaLagMetrics::lag);
    }

    public long lag() {
        try {
            var desc = adminClient.describeTopics(List.of(topic)).all().get().get(topic);
            Map<TopicPartition, OffsetSpec> req = new HashMap<>();
            for (TopicPartitionInfo p : desc.partitions()) {
                req.put(new TopicPartition(topic, p.partition()), OffsetSpec.latest());
            }
            var end = adminClient.listOffsets(req).all().get();
            var group = adminClient.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get();
            long sum = 0L;
            for (TopicPartition tp : req.keySet()) {
                long latest = end.get(tp).offset();
                long committed = group.getOrDefault(tp, new org.apache.kafka.clients.consumer.OffsetAndMetadata(0L)).offset();
                sum += (latest - committed);
            }
            return sum;
        } catch (InterruptedException | ExecutionException e) {
            return 0L;
        }
    }
}
