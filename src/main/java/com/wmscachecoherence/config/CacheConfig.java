package com.wmscachecoherence.config;

import com.github.benmanes.caffeine.cache.Caffeine;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

@Configuration
public class CacheConfig {
  @Bean
  public com.github.benmanes.caffeine.cache.Cache<Object, Object> l1Cache(
      @Value("${app.cache.ttlSeconds:60}") long ttlSeconds,
      @Value("${app.cache.refreshSeconds:10}") long refreshSeconds,
      @Value("${app.cache.jitterPercent:10}") int jitterPercent,
      MeterRegistry registry) {
    var cache = Caffeine.newBuilder()
        .expireAfterWrite(Duration.ofSeconds(ttlSeconds))
        .maximumSize(100_000)
        .recordStats()
        .build();
    // Micrometer 绑定
    io.micrometer.core.instrument.binder.cache.CaffeineCacheMetrics.monitor(registry, cache, "l1");
    return cache;
  }
}
