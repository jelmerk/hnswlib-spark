---
title: Deployment
parent: User guide
nav_order: 4
---

# Deployment

## Replicating indices

More shards speed up indexing but often slow down querying since each shard must be searched. To improve query speed, 
use index replicas. Adding a single replica doubles the query capacity per shard

To add query replicas, set the numReplicas parameter on the model.

{% tabs example_4 %}

{% tab example_4 python %}
```python
from pyspark_hnsw.knn import HnswSimilarity

hnsw = HnswSimilarity(
    identifierCol='id',
    featuresCol='features',
    numPartitions=2,
    numReplicas=1, # configure 1 replica
    numThreads=2,
)

model = hnsw.fit(items)
```
{% endtab %}

{% tab example_4 scala %}
```scala
import com.github.jelmerk.spark.knn.hnsw.HnswSimilarity

val hnsw = new HnswSimilarity()
  .setIdentifierCol("id")
  .setFeaturesCol("features")
  .setNumPartitions(2)
  .setNumReplicas(2) // configure 1 replica
  .setNumThreads(2)
  

val model = hnsw.fit(items)
```
{% endtab %}

{% endtabs %}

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
