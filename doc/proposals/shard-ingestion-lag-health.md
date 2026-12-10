# Proposal: Report Ingestion-Lagged Shards as Unhealthy in `statusV2`

## Summary

`GetShardMapV2` (the Akka ask behind `GET /api/v1/cluster/<dataset>/statusV2`) returns a `ShardMapperV2`. Its
`shardState` bitmap has one bit per shard, and the bit is `1` only if the shard is `ShardStatusActive`. The
query service reads this bitmap and switches to the alternate DC when shards are not healthy.

A shard that is `Active` but minutes behind on Kafka still reports `1`. Queries are routed to it and return
stale or missing recent data, even though the other DC may be fully caught up.

With this change, each node checks the ingestion lag of the shards it owns when it answers `GetShardMapV2`.
An Active shard whose lag is above a configured threshold is reported as `0` (unhealthy). The response format
does not change, so the query service needs no code change to fail over on lag.

## Goals

* Each shard measures its own ingestion lag.
* `GetShardMapV2` / `statusV2` report a lagged shard as unhealthy (bit = `0`).
* No change to the response format, and no new node-to-node messages.
* Off by default, with a node-level switch and a list of allowed datasets. With the feature disabled, behavior
  is identical to today.

## Non-Goals

* Changing `ShardStatus`, `ShardMapper`, or how queries are routed **inside** a cluster. A lagged shard still
  holds the best data this DC has, so the local planner keeps using it.
* Measuring lag in Kafka offsets. Offsets are not comparable across shards or DCs. Wall-clock lag is.
* Hysteresis, smoothing, or multi-level health (for example "degraded").
* Failover logic in the query service. It already acts on the bitmap.
* The V1 `/status` path. In production, 403 of 407 query service deployments use `GetShardMapV2`. The exceptions
  are tsdb58 in us-west-3w and the three us-east-1m deployments, which do not run ClusterV2.

## How the Query Service Consumes the Bitmap

This drives the design, so it is worth stating.

* Every `filodb.shard-status-refresh.interval` (10s in production), each query service instance sends
  `GetShardMapV2` to **every** FiloDB pod in parallel.
* It merges the answers with `ShardMappingV2Util.mergeShardMapperV2Responses`, which is pessimistic: a shard is
  active only if **every** pod that responded reports it active. One `0` from any pod marks the shard down.

So the owning pod alone can mark a shard unhealthy, and it is the only pod that can measure the shard's lag
directly. No cross-node propagation of lag is needed.

## Background: The Lag Signal Already Exists

`TimeSeriesShard.lastIngestionTime` holds the highest `RecordContainer` timestamp ingested. `RecordBuilder` sets
that timestamp (`currentTimeMillis`) when the gateway builds the container, before it is published to Kafka. So
`now - lastIngestionTime` is the end-to-end freshness of the shard: gateway → Kafka → memstore. It grows when
Kafka is backlogged, and it also grows when ingestion stops entirely, because `now` keeps moving.

The existing `ingestion-clock-delay` gauge is only updated when a container arrives, so it freezes when ingestion
stalls. That is why the health check computes lag on demand instead of reading the gauge.

## Design

### 1. Shard: expose lag

`TimeSeriesShard`:

```scala
@volatile private[memstore] var lastIngestionTime = Long.MinValue
@volatile private[memstore] var ingestionStartTime = Long.MinValue   // set in startIngestion

def ingestionLagMillis: Option[Long] = {
  val last = lastIngestionTime
  val reference = if (last != Long.MinValue) last else ingestionStartTime
  if (reference == Long.MinValue) None else Some(Math.max(0, System.currentTimeMillis() - reference))
}
```

Both fields are `@volatile` because the health check reads them from the coordinator actor thread.

`lastIngestionTime` is only updated in `createFlushTasks`, which runs in the normal (live) ingestion path.
Recovery replays Kafka through `createDataRecoveryObservable`, which does not update it. Without a fallback, a
shard restarted while producers are down would become Active with `lastIngestionTime` unset and report healthy
indefinitely. So until the first live container arrives, the lag is measured from the start of normal ingestion
(`ingestionStartTime`, set in `TimeSeriesShard.startIngestion`). The start of normal ingestion is used instead of
shard creation, because recovery can take minutes and every restart would otherwise turn briefly unhealthy. Once
a container arrives, its timestamp is the only reference, even if it is older than the start time.

`None` means normal ingestion has not started. Such a shard is not Active, so it is never counted as lagged.

### 2. Node: clear the bit for its own lagged shards

In `NewNodeCoordinatorActor`, the `GetShardMapV2` handler passes the node's lagged shards to `ShardMapperV2`:

```scala
private def ingestionLaggedLocalShards(ref: DatasetRef): Set[Int] =
  (settings.ingestionLagUnhealthyThreshold, memStore) match {
    case (Some(threshold), ms: TimeSeriesMemStore) =>
      localShardMaps(ref).activeShards().filter { shard =>
        ms.getShard(ref, shard).flatMap(_.ingestionLagMillis).exists(_ > threshold.toMillis)
      }
    case _ => Set.empty
  }
```

`localShardMaps` contains only this node's shards. `DownsampledTimeSeriesStore` is not a `TimeSeriesMemStore`,
so downsample clusters, which have no Kafka ingestion, never report lag. The check reads 8 or so local values,
so it is cheap enough to run on every request.

The method also updates the `num-ingestion-lagged-shards{dataset}` gauge. When the lagged set changes it logs a
`WARN` that lists the shards. It logs only on changes because the query service polls several times a second.

### 3. Bitmap: report lagged Active shards as `0`

`ShardMapperV2.shardMapperBitMapRepresentation` and `ShardMapperV2.apply` take an optional
`unhealthyShards: Set[Int] = Set.empty`. A bit is `1` only if the shard is Active **and** not in that set. The
default keeps every existing caller unchanged.

The `GetShardMap`, `status` and `statusByAddress` APIs, and the `ShardMapper` used for query routing, are
**not** changed.

### Configuration

All settings are in the server config:

```hocon
filodb.cluster-discovery {
  ingestion-lag-health-enabled = false          # node-level switch; default off
  ingestion-lag-unhealthy-threshold = 1 minute
  ingestion-lag-health-datasets = []            # dataset names the check applies to, e.g. ["prometheus"]
}
```

The check runs for a dataset only if `ingestion-lag-health-enabled` is true **and** the dataset name is in
`ingestion-lag-health-datasets`. An empty list means no dataset. The result is resolved once when the dataset is
initialized and logged at `INFO`. `FilodbSettings.ingestionLagUnhealthyThresholdFor` does the resolution.

Pick a threshold well above normal lag (normally a few seconds) plus any clock skew between gateway and FiloDB
hosts. Use 1 minute: alerting needs up-to-date data, so a DC whose data is more than a minute old should
fail over.

## Behavior and Edge Cases

| Situation | Reported as |
|---|---|
| Active, lag below threshold | healthy (`1`) |
| Active, lag above threshold (Kafka backlog, slow ingestion) | unhealthy (`0`) |
| Active, ingestion stopped completely | unhealthy once `now - lastIngestionTime` exceeds the threshold |
| Restarted while producers are down (no live data since ingestion started) | unhealthy once `now - ingestionStartTime` exceeds the threshold |
| Recovering / Assigned / Down / Error | unhealthy, same as today |
| Downsample cluster | lag ignored |
| Feature disabled on the node, or dataset not in the allowed list | identical to today |

**Freshness.** Lag is computed at request time on the owning pod, so the query service sees it on its next poll,
about 10–17s in production. This does not depend on `failure-detection-interval`.

**Only the owning pod reports lag.** Other pods answer from their discovery cache, which does not carry lag. That
is enough for the query service's merge. But a single HTTP `statusV2` call shows lag only for the shards owned by
the pod that answered. This affects manual checks and the query service's last-resort fallback, which reads the
HTTP response only when no pod answers the Akka ask. Normal failover is not affected.

**Idle shards.** A shard that gets no data looks lagged. This is intended. In production the gateway emits
synthetic data to every shard, so a shard with no fresh data means the producers feeding this DC are down or
stuck. That is a real reason to fail over to the other DC. A Kafka-backlog check, which would treat an empty
partition as healthy, was considered and rejected because it would hide exactly this failure.

Clusters without synthetic data (dev, tests) can have idle shards. That is why the check is off by default:
`ingestion-lag-health-enabled` is false and `ingestion-lag-health-datasets` is empty in `filodb-defaults.conf`,
and no test or dev config enables it. List only datasets whose shards receive data continuously.

**Both DCs lagged.** If both DCs report a shard as unhealthy, the query service should keep querying the local DC,
because stale data is better than no data. Confirm that it does before enabling the feature.

**Degraded-refresh guard.** If a backlog hits more than half of a cluster's shards at once, the query service
keeps the previous mapping for up to 2 refresh cycles (`max-consecutive-degraded-skips`) before accepting the
change. That delays failover by about 20–30s, which is acceptable.

**Flapping.** A shard near the threshold could switch between healthy and unhealthy. Backlogs build and drain
over minutes, so this should be rare. If it shows up, add a separate "recovered" threshold later.

## Rollout

1. Ship the code with `ingestion-lag-health-enabled = false`. Nothing changes.
2. No new messages and no serialization changes, so mixed-version clusters during a rolling deploy are safe.
3. Confirm the query service's behavior when both DCs are unhealthy.
4. On one DC, set `ingestion-lag-health-enabled = true` and list the participating datasets in
   `ingestion-lag-health-datasets`. Watch `num-ingestion-lagged-shards` and the failover rate,
   then enable on the rest.

## Code Touched

| File | Change |
|---|---|
| `core/.../memstore/TimeSeriesShard.scala` | `@volatile` on `lastIngestionTime`, add `ingestionStartTime` and `ingestionLagMillis` |
| `coordinator/.../ShardStatus.scala` | optional `unhealthyShards` on the bitmap builder and `ShardMapperV2.apply` |
| `coordinator/.../v2/NewNodeCoordinatorActor.scala` | compute local lagged shards in `GetShardMapV2`, gauge, log |
| `coordinator/.../ShardHealthStats.scala` | `num-ingestion-lagged-shards` gauge |
| `coordinator/.../FilodbSettings.scala`, `core/.../filodb-defaults.conf` | node switch (off by default), threshold, allowed datasets |

## Tests

* `TimeSeriesMemStoreSpec`: `ingestionLagMillis` is `None` before ingestion, follows the container timestamp, and
  drops when fresh data arrives.
* `ShardMapperSpec`: Active shards in `unhealthyShards` get bit `0`, other Active shards keep `1`, and the default
  matches the existing Active-only output.
* `FiloDBSettingsSpec`: the check applies only when the node switch is on and the dataset is in the allowed
  list.
