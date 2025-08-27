# Cache Invalidation Channel Migration

1. **Enable dual write**
   - Set `app.kafka.enabled=true` to publish invalidations to Kafka while keeping Redis Pub/Sub.
   - Verify consumers process from Kafka and metrics (`consumer.lag`, `deadletter.count`).
2. **Switch consumers**
   - Deploy with `Redis` listener disabled via `app.fault.consumerPaused=true` and rely on Kafka listeners.
3. **Decommission Redis Pub/Sub**
   - Remove `app.pubsub.channel` configuration or set `app.kafka.enabled` only.

## Rollback
- Set `app.kafka.enabled=false` to stop Kafka publishing and listening; Redis Pub/Sub continues to work.
- Clear L1 cache if inconsistent before switching back.
