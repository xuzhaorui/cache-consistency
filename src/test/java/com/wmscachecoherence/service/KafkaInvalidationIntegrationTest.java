package com.wmscachecoherence.service;

import com.wmscachecoherence.event.InvalidationEvent;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;

import static org.awaitility.Awaitility.await;

@SpringBootTest
@Testcontainers
public class KafkaInvalidationIntegrationTest {
    @Container
    static final KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.5.1"));

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        kafka.start();
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("app.kafka.enabled", () -> "true");
    }

    @Autowired
    private KafkaInvalidationPublisher publisher;
    @Autowired
    private com.github.benmanes.caffeine.cache.Cache<Object,Object> l1;
    @Autowired
    private KafkaLagMetrics lagMetrics;
    @Autowired
    private io.micrometer.core.instrument.MeterRegistry meterRegistry;

    @Test
    void testConsumeAndLag() {
        l1.put("k1", new com.wmscachecoherence.domain.CacheEntry<>("v", 0));
        publisher.publish(new InvalidationEvent("k1",1,System.currentTimeMillis(),"t"));
        await().atMost(Duration.ofSeconds(10)).until(() -> l1.getIfPresent("k1") == null);
        await().atMost(Duration.ofSeconds(10)).until(() -> lagMetrics.lag() == 0L);
    }

    @Test
    void testDeadLetterMetric() {
        double before = meterRegistry.counter("deadletter.count").count();
        publisher.publish(new InvalidationEvent("bad", -1, System.currentTimeMillis(), "t"));
        await().atMost(Duration.ofSeconds(10)).until(() ->
            meterRegistry.counter("deadletter.count").count() > before);
    }
}
