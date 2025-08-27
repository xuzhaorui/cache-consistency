package com.wmscachecoherence.service;


import com.fasterxml.jackson.databind.ObjectMapper;
import com.wmscachecoherence.domain.CacheEntry;
import com.wmscachecoherence.repo.UniqueCodeRepo;
import com.wmscachecoherence.event.InvalidationEvent;
import com.wmscachecoherence.event.InvalidationPublisher;
import com.wmscachecoherence.util.RequestContext;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;
import java.util.Optional;

import static com.wmscachecoherence.service.CacheKeys.*;


@Service
public class UniqueCodeService {
  private final UniqueCodeRepo repo;
  private final com.github.benmanes.caffeine.cache.Cache<Object, Object> l1;
  private final StringRedisTemplate redis;
  private final ObjectMapper om;
  private final MeterRegistry registry;
  private final String channel;
  private final InvalidationPublisher kafkaPublisher;

  private record CodeDTO(String code, String status, long version, long ts) {}

  public UniqueCodeService(UniqueCodeRepo repo,
                           com.github.benmanes.caffeine.cache.Cache<Object, Object> l1,
                           StringRedisTemplate redis,
                           ObjectMapper om,
                           MeterRegistry registry,
                           @Value("${app.pubsub.channel:cache_inv}") String channel,
                           @org.springframework.beans.factory.annotation.Autowired(required = false) InvalidationPublisher kafkaPublisher) {
    this.repo=repo; this.l1=l1; this.redis=redis; this.om=om; this.registry=registry; this.channel=channel; this.kafkaPublisher = kafkaPublisher;
  }

  public Optional<CodeDTO> get(String code) {
    String key = codeKey(code);
    long ctxMin = RequestContext.minVersion(key);
    var obj = l1.getIfPresent(key);
    if (obj instanceof CacheEntry<?> ce && ce.version >= ctxMin) {
      registry.counter("l1.hit", "key", "code").increment();
      return Optional.of((CodeDTO) ce.value);
    } else { registry.counter(obj==null?"l1.miss":"l1.bypass", "key", "code").increment(); }

    var raw = redis.opsForValue().get(key);
    if (raw != null) try {
      var dto = om.readValue(raw, CodeDTO.class);
      l1.put(key, new CacheEntry<>(dto, dto.version));
      return Optional.of(dto);
    } catch (Exception ignored) {}

    return repo.findByCode(code).map(u -> {
      var dto = new CodeDTO(u.getCode(), u.getStatus(), currentVersion(codeVerKey(code)), System.currentTimeMillis());
      writeL2AndPublish(key, codeVerKey(code), dto, "code");
      return dto;
    });
  }

  @Transactional
  public CodeDTO occupy(String code) {
    var ent = repo.findByCode(code).orElseThrow();
    if (!"valid".equals(ent.getStatus())) throw new IllegalStateException("code already used");
    ent.setStatus("invalid");
    repo.save(ent);
    long ver = redis.opsForValue().increment(codeVerKey(code));
    var dto = new CodeDTO(ent.getCode(), ent.getStatus(), ver, System.currentTimeMillis());
    writeL2AndPublish(codeKey(code), codeVerKey(code), dto, "code");
    RequestContext.setMinVersion(codeKey(code), ver);
    return dto;
  }

  @Transactional
  public CodeDTO release(String code) {
    var ent = repo.findByCode(code).orElseThrow();
    ent.setStatus("valid");
    repo.save(ent);
    long ver = redis.opsForValue().increment(codeVerKey(code));
    var dto = new CodeDTO(ent.getCode(), ent.getStatus(), ver, System.currentTimeMillis());
    writeL2AndPublish(codeKey(code), codeVerKey(code), dto, "code");
    RequestContext.setMinVersion(codeKey(code), ver);
    return dto;
  }

  private long currentVersion(String verKey) {
    String v = redis.opsForValue().get(verKey);
    return v==null?0:Long.parseLong(v);
  }

  private void writeL2AndPublish(String key, String verKey, Object dto, String type) {
    try {
      String json = om.writeValueAsString(dto);
      redis.opsForValue().set(key, json);
      long ver = currentVersion(verKey);
      var msg = Map.of("type", type, "key", key, "ver", String.valueOf(ver), "ts", String.valueOf(System.currentTimeMillis()));
      if (kafkaPublisher != null) {
        kafkaPublisher.publish(new InvalidationEvent(key, ver, System.currentTimeMillis(), type));
      }
      redis.convertAndSend(this.channel, om.writeValueAsString(msg));
    } catch (Exception e) { e.printStackTrace(); }
  }
}
