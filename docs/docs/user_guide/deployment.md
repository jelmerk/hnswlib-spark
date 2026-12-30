---
title: Deployment
parent: User guide
nav_order: 4
---

# Deployment

## Choosing executors

The indices only exist in the memory of the executors, so an index whose executor is lost cannot be recovered.
Avoid ephemeral resources such as AWS spot instances for the executors that hold the index.

## Making room for the index servers

A model runs `numPartitions * (numReplicas + 1)` index servers at the same time, each holding `numThreads` cores until
the model is closed. Queries against the model need free cores on top of that.

When some of the index servers are waiting for free cores, fitting or loading the model fails once no index server has
started for the duration in the `spark.hnswlib.serving.startTimeout` setting, 15 minutes by default. An
autoscaling cluster that adds executors within that time does not fail, and neither does building a large index, since
that happens in index servers that have already started. Set it to `0` to wait indefinitely, for example:

```
spark.hnswlib.serving.startTimeout 30min
```

## Spark Connect

Hnswlib spark does not support Spark Connect, the client-server mode of Spark that `SparkSession.builder.remote()`
connects to. Databricks Connect, and Databricks clusters in standard access mode and serverless compute, also run on
Spark Connect. Use a classic Spark session instead, such as a Databricks cluster in dedicated access mode.

Fitting over Spark Connect fails with

```
[CONNECT_ML.UNSUPPORTED_EXCEPTION] Generic Spark Connect ML error. Unsupported ML operator, found com.github.jelmerk.spark.knn.hnsw.HnswSimilarity
```

A Spark Connect server only calls the methods of a fitted model that Spark allows for its own models and their base
classes, see [SPARK-51059](https://issues.apache.org/jira/browse/SPARK-51059). Methods such as `close()`,
`partitionSummaries()` and `partitionSizes()` cannot be called over it, and `close()` is what releases the cores that
the index servers of a model hold.

## Securing the traffic between index servers

The index servers and the clients that query them talk over gRPC. Every call carries a random token that is generated
for each model and passed to the executors along with the Spark tasks, so only the model's own components can use its
index servers.

The traffic can also be encrypted with TLS. This is controlled by the `spark.hnswlib.grpc.tls` setting:

- `auto` (default) encrypts the traffic when Spark encrypts its own RPC traffic, that is when
  `spark.network.crypto.enabled` or `spark.ssl.rpc.enabled` is `true`
- `true` always encrypts the traffic
- `false` never encrypts the traffic

A new certificate is generated for each model and passed to the executors along with the Spark tasks, just like the
token. Both are therefore only kept secret from the network when Spark encrypts its RPC traffic, which is why `auto`
follows that setting. To encrypt both, enable Spark's RPC encryption, for example:

```
spark.authenticate true
spark.network.crypto.enabled true
```

## Using Kryo serialization

When Spark serializes with Kryo, register the hnswlib classes with it by also setting `spark.kryo.registrator`:

```
spark.serializer org.apache.spark.serializer.KryoSerializer
spark.kryo.registrator com.github.jelmerk.spark.HnswLibKryoRegistrator
```

Without the registrator, Kryo cannot serialize the hnsw index that `BalancedPartitioner` builds over many clusters.
