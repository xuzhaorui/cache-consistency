package com.wmscachecoherence.service;

import com.github.benmanes.caffeine.cache.Cache;
import com.wmscachecoherence.domain.CacheEntry;
import com.wmscachecoherence.event.InvalidationEvent;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true")
public class KafkaInvalidationListener {
    private final Cache<Object, Object> l1;
    private final MeterRegistry registry;
    private final FaultSwitches fault;
    private final Timer delayTimer;

    public KafkaInvalidationListener(Cache<Object, Object> l1,
                                     MeterRegistry registry,
                                     FaultSwitches fault) {
        this.l1 = l1;
        this.registry = registry;
        this.fault = fault;
        this.delayTimer = Timer.builder("cache.invalidation.delay.ms")
                .publishPercentileHistogram().register(registry);
    }

    @KafkaListener(topics = "${app.kafka.topic:cache_invalidation}", containerFactory = "kafkaListenerContainerFactory")
    public void onMessage(InvalidationEvent e, Acknowledgment ack) {
        if (fault.isConsumerPaused()) return;
        if (e.ver() < 0) throw new IllegalArgumentException("bad version");
        delayTimer.record(Math.max(0, System.currentTimeMillis() - e.ts()), TimeUnit.MILLISECONDS);
        Object obj = l1.getIfPresent(e.key());
        if (obj instanceof CacheEntry<?> ce) {
            if (ce.version < e.ver()) {
                l1.invalidate(e.key());
            } else {
                registry.counter("version.rollback.detected").increment();
            }
        } else {
            l1.invalidate(e.key());
        }
        ack.acknowledge();
    }

    @KafkaListener(topics = "${app.kafka.topic:cache_invalidation}.DLQ", containerFactory = "kafkaListenerContainerFactory")
    public void onDeadLetter(InvalidationEvent e, Acknowledgment ack) {
        registry.counter("deadletter.count").increment();
        ack.acknowledge();
    }
}
