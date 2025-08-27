package com.wmscachecoherence.service;


import com.fasterxml.jackson.databind.ObjectMapper;
import com.wmscachecoherence.domain.CacheEntry;
import com.wmscachecoherence.domain.InventoryItem;
import com.wmscachecoherence.event.InvalidationEvent;
import com.wmscachecoherence.event.InvalidationPublisher;
import com.wmscachecoherence.repo.InventoryItemRepo;
import com.wmscachecoherence.util.RequestContext;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;
import java.util.Optional;

import static com.wmscachecoherence.service.CacheKeys.*;


@Service
public class InventoryService {
  private final InventoryItemRepo repo;
  private final com.github.benmanes.caffeine.cache.Cache<Object, Object> l1;
  private final StringRedisTemplate redis;
  private final ObjectMapper om;
  private final MeterRegistry registry;
  private final FaultSwitches fault;
  private final String channel;
  private final Timer invDelayTimer;
  private final InvalidationPublisher kafkaPublisher;
  public InventoryService(InventoryItemRepo repo,
                          com.github.benmanes.caffeine.cache.Cache<Object, Object> l1,
                          StringRedisTemplate redis,
                          ObjectMapper om,
                          MeterRegistry registry,
                          FaultSwitches fault,
                          RedisMessageListenerContainer listenerContainer,
                          @Value("${app.pubsub.channel:cache_inv}") String channel,
                          @org.springframework.beans.factory.annotation.Autowired(required = false) InvalidationPublisher kafkaPublisher) {
    this.repo = repo; this.l1 = l1; this.redis = redis; this.om = om; this.registry = registry; this.fault = fault; this.channel = channel; this.kafkaPublisher = kafkaPublisher;
    this.invDelayTimer = io.micrometer.core.instrument.Timer
            .builder("cache.invalidation.delay.ms").publishPercentileHistogram().register(registry);
    // 在构造器中完成订阅注册
    subscribeInvalidation(listenerContainer);
  }

  private void subscribeInvalidation(RedisMessageListenerContainer c) {
    // 直接使用 MessageListener（lambda），避免误用 MessageListenerAdapter 构造器
    org.springframework.data.redis.connection.MessageListener listener = (message, pattern) -> {
      if (fault.isConsumerPaused()) return;
      try {
        String payload = (String) redis.getStringSerializer().deserialize(message.getBody());
        java.util.Map<?,?> m = om.readValue(payload, java.util.Map.class);
        String key = (String) m.get("key");
        long ver = Long.parseLong(String.valueOf(m.get("ver")));
        long ts = Long.parseLong(String.valueOf(m.get("ts")));
        invDelayTimer.record(Math.max(0, System.currentTimeMillis() - ts), java.util.concurrent.TimeUnit.MILLISECONDS);
        Object obj = l1.getIfPresent(key);
        if (obj instanceof CacheEntry<?> ce) {
          if (ce.version < ver) l1.invalidate(key);
        } else {
          l1.invalidate(key);
        }
      } catch (Exception e) { e.printStackTrace(); }
    };
    c.addMessageListener(listener, new org.springframework.data.redis.listener.PatternTopic(channel));
  }

  public record StockDTO(String itemId, int quantity, long version, long ts) {}

  public Optional<StockDTO> getStock(String itemId) {
    String key = stockKey(itemId);
    var ctxMin = RequestContext.minVersion(key);
    Object obj = l1.getIfPresent(key);
    if (obj instanceof CacheEntry<?> ce) {
      if (ce.version >= ctxMin) {
        registry.counter("l1.hit", "key", "stock").increment();
        return Optional.of((StockDTO) ce.value);
      } else {
        // 读写屏障：版本不满足 → 绕过 L1
        registry.counter("l1.bypass", "key", "stock").increment();
      }
    } else {
      registry.counter("l1.miss", "key", "stock").increment();
    }

    // 读 L2
    var raw = redis.opsForValue().get(key);
    if (raw != null) {
      try {
        var dto = om.readValue(raw, StockDTO.class);
        l1.put(key, new CacheEntry<>(dto, dto.version));
        return Optional.of(dto);
      } catch (Exception e) { e.printStackTrace(); }
    }

    // 回源 DB
    return repo.findByItemId(itemId).map(ent -> {
      var dto = new StockDTO(ent.getItemId(), ent.getQuantity(), currentVersion(stockVerKey(itemId)), System.currentTimeMillis());
      writeL2AndPublish(key, stockVerKey(itemId), dto, "stock");
      return dto;
    });
  }

  @Transactional
  public StockDTO in(String itemId, int qty) {
    var ent = repo.findByItemId(itemId).orElseGet(() -> { var e = new InventoryItem(); e.setItemId(itemId); e.setQuantity(0); return repo.save(e); });
    ent.setQuantity(ent.getQuantity() + qty);
    repo.save(ent);
    return afterCommitWrite(itemId, ent.getQuantity());
  }

  @Transactional
  public StockDTO out(String itemId, int qty) {
    var ent = repo.findByItemId(itemId).orElseThrow();
    int newQ = ent.getQuantity() - qty;
    if (newQ < 0) throw new OptimisticLockingFailureException("not enough stock");
    ent.setQuantity(newQ);
    repo.save(ent);
    return afterCommitWrite(itemId, ent.getQuantity());
  }

  private StockDTO afterCommitWrite(String itemId, int quantity) {
    // 生成新版本并写入 L2 + 发布失效
    long ts = System.currentTimeMillis();
    long ver = redis.opsForValue().increment(stockVerKey(itemId));
    var dto = new StockDTO(itemId, quantity, ver, ts);
    writeL2AndPublish(stockKey(itemId), stockVerKey(itemId), dto, "stock");
    RequestContext.setMinVersion(stockKey(itemId), ver);
    return dto;
  }

  private long currentVersion(String verKey) {
    String v = redis.opsForValue().get(verKey);
    return v==null?0:Long.parseLong(v);
  }

  private void writeL2AndPublish(String key, String verKey, Object dto, String type) {
    try {
      long publishDelayMs = fault.getPublishDelayMs();
      if (publishDelayMs > 0) Thread.sleep(publishDelayMs); // 故障注入：发布延迟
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
