---
title: Deployment
parent: User guide
nav_order: 4
---

# Deployment

## Choosing executors

The indices only exist in the memory of the executors, so an index whose executor is lost cannot be recovered.
Avoid ephemeral resources such as AWS spot instances for the executors that hold the index.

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
