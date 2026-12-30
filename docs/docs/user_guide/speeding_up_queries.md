---
title: Speeding up queries
parent: Tuning
grand_parent: User guide
nav_order: 3
has_children: true
---

# Speeding up queries

Every query is searched in every partition it is sent to, by one replica of each, with `ef` as the length of the list of
nearest items. The query time therefore depends on how many partitions a query searches, how many replicas share the
load, `ef`, and how long it takes to compare a query with an item. To find out where the time goes, see
[Measuring memory and load]({{ site.baseurl }}{% link docs/user_guide/evaluating_accuracy.md %}#measuring-memory-and-load).

## Use few large partitions

Use as few partitions as the memory of the executors allows. `numThreads` lets a partition be built and searched
with all cores of an executor, so a few large partitions are usually better than many small ones: a search of a
large partition takes only a little longer than a search of a small one, and every partition a query searches adds
a search. Set `numThreads` to the number of cores of an executor.

## Searching fewer partitions

When the items need so much memory that they have to be spread over dozens of partitions, every query searches dozens of
partitions. `BalancedPartitioner` puts items that are close to each other in the same partition, and sends each query
to only the few partitions that hold its neighbors. On 100 million vectors in 64 partitions, this found 97.6 to 99% of
the true nearest neighbors with a quarter to half of the search work of searching every partition, which found 99.6%.

It costs some recall, because a query misses the neighbors in the partitions it does not search, and it makes building
the index take longer. With only a few partitions it does not pay off. See
[Partitioning by similarity]({{ site.baseurl }}{% link docs/user_guide/partitioning.md %}) for how it works, when to use
it and how to set it up.

## Lowering ef

A shorter list of nearest items compares the query with fewer items, which is faster but finds fewer of the true
nearest neighbors. `ef` is set when the index is built. A higher `m` or `efConstruction` builds a better graph that
reaches the same recall with a lower `ef`, at the cost of memory and build time.

## Comparing faster

Comparing a query with an item takes longer the more dimensions the vectors have. Quantized vectors are compared about
twice as fast as float vectors, and vectors with fewer dimensions faster still, see
[Reducing memory]({{ site.baseurl }}{% link docs/user_guide/reducing_memory.md %}).

## Using the JDK Vector API

On Java 17 and later, the distance functions for float arrays and quantized vectors use the JDK Vector API, which
compares several dimensions of two vectors in a single CPU instruction. The Vector API is an incubator module that Java
only loads when asked to, so add it to the JVM options of the executors:

```
spark.executor.extraJavaOptions --add-modules jdk.incubator.vector
```

In local mode, where the index runs in the driver, set `spark.driver.extraJavaOptions` as well. A JVM that loads the
module prints `WARNING: Using incubator modules: jdk.incubator.vector` when it starts, which shows up in the logs of
the executors. Without the module the distance functions fall back to plain loops, without a warning.

On the GloVe word vectors, 1.2 million float arrays of 100 dimensions, searched with `m` 16, `efConstruction` 200
and `ef` 320 on a laptop, the Vector API cut the search time per query and partition from 2,885 to 1,724 µs with
`cosine`, 1.7 times faster, and from 2,504 to 1,756 µs with `inner-product`. Building the index was faster as well.

Double arrays, MLlib vectors and the `correlation` distance function do not use the Vector API. Converting vectors to
float arrays, see [Storing floats]({{ site.baseurl }}{% link docs/user_guide/reducing_memory.md %}#storing-floats), lets
them use it.

## Searching by inner product instead of cosine

The cosine distance of two vectors equals the inner product distance of the same vectors scaled to unit length. The
`cosine` distance function computes the inner product of the two vectors and the length of each in every comparison,
while `inner-product` only computes the inner product. Normalizing the items and the queries once with `Normalizer`
and searching by `inner-product` therefore finds the same nearest items as `cosine`, with less work per comparison.

Whether that makes searches faster depends on the [JDK Vector API](#using-the-jdk-vector-api). On the GloVe word
vectors without the Vector API, `inner-product` searches took 2,504 µs per query and partition against 2,885 µs for
`cosine`, 13% less, with the same recall. With the Vector API both took about 1,750 µs. The Vector API makes the
arithmetic so cheap that each comparison mostly waits for the item's vector to be loaded from memory, so skipping the
lengths no longer shows. Normalizing pays off where the Vector API is not used, and is needed anyway for quantized
vectors, which cannot be searched by `cosine`.

In a pipeline the fitted pipeline model normalizes the queries with the same `Normalizer` as the items.

{% tabs example_inner_product %}

{% tab example_inner_product python %}
```python
from pyspark.ml import Pipeline
from pyspark_hnsw.knn import HnswSimilarity
from pyspark_hnsw.linalg import Normalizer

pipeline = Pipeline(
    stages=[
        Normalizer(inputCol='features', outputCol='normalized'),
        HnswSimilarity(
            identifierCol='id',
            featuresCol='normalized',
            distanceFunction='inner-product',
            numPartitions=2,
            numThreads=2,
        ),
    ]
)

model = pipeline.fit(items)
```
{% endtab %}

{% tab example_inner_product scala %}
```scala
import com.github.jelmerk.spark.knn.hnsw.HnswSimilarity
import com.github.jelmerk.spark.linalg.Normalizer
import org.apache.spark.ml.Pipeline

val pipeline = new Pipeline().setStages(
  Array(
    new Normalizer().setInputCol("features").setOutputCol("normalized"),
    new HnswSimilarity()
      .setIdentifierCol("id")
      .setFeaturesCol("normalized")
      .setDistanceFunction("inner-product")
      .setNumPartitions(2)
      .setNumThreads(2)
  )
)

val model = pipeline.fit(items)
```
{% endtab %}

{% endtabs %}

The distances in the results are inner product distances. For vectors of unit length they equal the cosine
distances.

## Adding replicas

Each partition is served by one task. `numReplicas` adds tasks that serve copies of each partition, and each batch
of queries goes to a random replica of every partition. With one replica, a partition can answer twice as many
queries at the same time. Every replica takes the memory and the `numThreads` cores of its partition.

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
  .setNumReplicas(1) // configure 1 replica
  .setNumThreads(2)
  

val model = hnsw.fit(items)
```
{% endtab %}

{% endtabs %}
