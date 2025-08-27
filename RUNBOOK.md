# Cache Invalidation Channel Runbook

## Metrics
- `cache.invalidation.delay.ms` : should be < 5s
- `consumer.lag` : alert if > 1000 for 5m
- `deadletter.count` : any increase triggers investigation
- `version.rollback.detected` : indicates stale event; watch trend

## Operations
- Pause consumer: `app.fault.consumerPaused=true`
- Inject publish delay: `app.fault.publishDelayMs=XXX`
- Replay events: re-publish from persisted log (Kafka offsets)

## Troubleshooting
- High lag → scale consumers or investigate broker
- Dead letters → check consumer errors and replay from `.DLQ`
