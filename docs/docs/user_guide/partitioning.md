---
title: Partitioning by similarity
parent: User guide
nav_order: 2
---

# Partitioning by similarity

By default items are spread over the index partitions by their identifier, so the neighbors of a query can be in any
partition and every query searches every partition. With many partitions that makes querying expensive.

`BalancedPartitioner` instead puts items that are close to each other in the same partition, and tells each query
which few partitions hold its neighbors. A query then searches only those partitions.

## When to use it

Use it when

- the index has many partitions, a few dozen or more
- you run many queries against the same index, so searching fewer partitions per query pays off
- the distance function is `euclidean`, `cosine` or `inner-product`. `inner-product` assumes vectors of unit length

It is not worth it with only a few partitions. In tests on
[Deep1B](https://research.yandex.com/blog/benchmarks-for-billion-scale-similarity-search) vectors with 16 partitions
and 10 million vectors, an index partitioned by identifier found more of the true neighbors for the same search effort
than one partitioned by similarity. With 64 partitions and 100 million vectors it was the other way around:
partitioning by similarity found nearly as many neighbors with a quarter to half of the search effort (see
[comparing the search effort](#comparing-the-search-effort)).

Searching fewer partitions misses the neighbors that lie in other partitions, so recall is lower than when every
partition is searched. How much lower depends on the data and on how many partitions a query searches. See
[measuring recall](#measuring-recall) to find out for your data.

Building the index also takes longer. On the 100 million Deep1B vectors, fitting the partitioner took 7 to 10 minutes,
and building the hnsw index on the partitioned vectors took 37% longer than on vectors partitioned by identifier with
16 partitions, and 67% longer with 64 partitions.

## How it works

The partitioner clusters a sample of the items into many small clusters with k-means, by default 64 per partition.
It then packs those clusters into `numPartitions` partitions of at most 5% more or fewer items than the average,
keeping clusters whose items lie on the boundary between them in the same partition. A query searches the partitions
that hold the clusters nearest to it.

## Usage

The partitioner model's `transform` adds two columns to each row: `partitions`, the partitions to search when the row is
a query, nearest first, and `partition`, the nearest of them, which is the partition of the row when it is an item. Put
the partitioner before the index in a pipeline and set `partitionCol` and `queryPartitionsCol` on the index. Fitting the
pipeline then partitions and indexes the items, and the fitted pipeline model routes each query to its partitions.

{% tabs example_3 %}

{% tab example_3 python %}
```python
from pyspark.ml import Pipeline
from pyspark_hnsw.knn import HnswSimilarity
from pyspark_hnsw.partitioning import BalancedPartitioner
from pyspark_hnsw.util import closing_stages

pipeline = Pipeline(
    stages=[
        BalancedPartitioner(
            featuresCol='features',
            distanceFunction='cosine',
            numPartitions=2,
        ),
        HnswSimilarity(
            identifierCol='id',
            featuresCol='features',
            distanceFunction='cosine',
            partitionCol='partition',
            queryPartitionsCol='partitions',
            numPartitions=2,
            numThreads=2,
        ),
    ]
)

model = pipeline.fit(items)

with closing_stages(model):
    model.transform(queries).show()
```
{% endtab %}

{% tab example_3 scala %}
```scala
import scala.util.Using

import com.github.jelmerk.spark.knn.hnsw.HnswSimilarity
import com.github.jelmerk.spark.partitioning.BalancedPartitioner
import com.github.jelmerk.spark.util.PipelineModels
import org.apache.spark.ml.Pipeline

val pipeline = new Pipeline().setStages(
  Array(
    new BalancedPartitioner()
      .setFeaturesCol("features")
      .setDistanceFunction("cosine")
      .setNumPartitions(2),
    new HnswSimilarity()
      .setIdentifierCol("id")
      .setFeaturesCol("features")
      .setDistanceFunction("cosine")
      .setPartitionCol("partition")
      .setQueryPartitionsCol("partitions")
      .setNumPartitions(2)
      .setNumThreads(2)
  )
)

val model = pipeline.fit(items)

Using.resource(PipelineModels.closeable(model)) { _ =>
  model.transform(queries).show()
}
```
{% endtab %}

{% endtabs %}

`closing_stages` and `PipelineModels.closeable` close the index model and release the broadcast of the partitioner
model.

The fitted partitioner model is the first stage of the pipeline model, `model.stages[0]` in Python and `model.stages(0)`
in Scala. The examples below call it `partitioner_model` and `partitionerModel`.

To combine partitioning with [quantization]({{ site.baseurl }}{% link docs/user_guide/vector_preprocessing.md %}#quantizing-vectors), put the partitioner before the quantizer, so it
clusters the original vectors: a `Normalizer`, then the `BalancedPartitioner` with `inner-product`, then the
`ScalarQuantizer`, then the index with `inner-product` on the quantized column.

## Choosing how many partitions a query searches

The number of partitions a query searches is set on the partitioner model:

- `probeStrategy='fixed'` searches the `numProbe` nearest partitions.
- `probeStrategy='adaptive'` (default) searches every partition whose nearest cluster is within `1 + probeEpsilon`
  times the distance to the query's nearest cluster, and at least `minProbe` and at most `maxProbe` partitions.
  Queries that lie between partitions search more of them, other queries fewer. A query that lies exactly on a
  cluster center searches only `minProbe` partitions.

These settings can be changed on a fitted model without fitting it again.

As an example, this is the share of the 10 nearest neighbors that the searched partitions held for the Deep1B vectors.
For `adaptive`, the average number of partitions searched is in parentheses. Searching every partition holds all of
them.

| setting                        | 16 partitions, 10 million vectors | 16 partitions, 100 million vectors | 64 partitions, 100 million vectors |
|--------------------------------|-----------------------------------|------------------------------------|------------------------------------|
| `fixed`, `numProbe=1`          | 76.8%                             | 78.3%                              | 70.3%                              |
| `fixed`, `numProbe=2`          | 91.1%                             | 91.9%                              | 86.3%                              |
| `fixed`, `numProbe=4`          |                                   |                                    | 95.2%                              |
| `fixed`, `numProbe=8`          | 99.8%                             | 99.9%                              | 98.7%                              |
| `fixed`, `numProbe=16`         |                                   |                                    | 99.8%                              |
| `adaptive`, `probeEpsilon=0.1` | 94.0% (2.0)                       | 95.5% (2.0)                        | 92.6% (2.5)                        |
| `adaptive`, `probeEpsilon=0.2` | 99.1% (3.4)                       | 99.5% (3.4)                        | 98.0% (4.4)                        |

The hnsw index finds fewer neighbors than the searched partitions hold, because a query's neighbors are concentrated in
few partitions and each search has to find most of them. A higher `ef` closes most of that gap. With 16 partitions
and 10 million vectors, the index found within half a point of what the searched partitions held at `ef=400`. With 64
partitions and 100 million vectors, `ef=800` still found a few tenths of a point more than `ef=400`. Use a higher `ef`
than you would for an index partitioned by identifier, for example 400 to 800.

## Comparing the search effort

The work of a search grows with the number of partitions it searches times `ef`. On the 100 million Deep1B vectors with
64 partitions:

| index                     | setting                                  | partitions × `ef` | neighbors found |
|---------------------------|------------------------------------------|-------------------|-----------------|
| partitioned by identifier | all partitions, `ef=200`                 | 12,800            | 99.6%           |
| partitioned by similarity | `fixed`, `numProbe=16`, `ef=400`         | 6,400             | 99.0%           |
| partitioned by similarity | `fixed`, `numProbe=8`, `ef=800`          | 6,400             | 98.3%           |
| partitioned by similarity | `adaptive`, `probeEpsilon=0.2`, `ef=800` | about 3,500       | 97.6%           |

With 16 partitions and 10 million vectors there was no such saving: for the same partitions × `ef`, the index
partitioned by identifier found more neighbors.

## Measuring recall

To measure how many of the true neighbors the searched partitions hold, build a `BruteForceSimilarity` index on the
partitioned items, and compare its results with and without `queryPartitionsCol`.

{% tabs example_partitioning_recall %}

{% tab example_partitioning_recall python %}
```python
from pyspark_hnsw.evaluation import KnnSimilarityEvaluator
from pyspark_hnsw.knn import BruteForceSimilarity

bruteforce = BruteForceSimilarity(
    identifierCol='id',
    featuresCol='features',
    distanceFunction='cosine',
    partitionCol='partition',
    numPartitions=2,
    numThreads=2,
    k=10,
)

with bruteforce.fit(partitioner_model.transform(items)) as model:
    exact = model.setPredictionCol('exact').transform(queries)

    routed = (
        model.copy()
        .setPredictionCol('routed')
        .setQueryPartitionsCol('partitions')
        .transform(partitioner_model.transform(exact))
    )

    evaluator = KnnSimilarityEvaluator(approximateNeighborsCol='routed', exactNeighborsCol='exact')

    print(evaluator.evaluate(routed))
```
{% endtab %}

{% tab example_partitioning_recall scala %}
```scala
import com.github.jelmerk.spark.knn.bruteforce.BruteForceSimilarity
import com.github.jelmerk.spark.knn.evaluation.KnnSimilarityEvaluator
import org.apache.spark.ml.param.ParamMap

val bruteforce = new BruteForceSimilarity()
  .setIdentifierCol("id")
  .setFeaturesCol("features")
  .setDistanceFunction("cosine")
  .setPartitionCol("partition")
  .setNumPartitions(2)
  .setNumThreads(2)
  .setK(10)

val model = bruteforce.fit(partitionerModel.transform(items))
try {
  val exact = model.setPredictionCol("exact").transform(queries)

  val routed = model
    .copy(ParamMap.empty)
    .setPredictionCol("routed")
    .setQueryPartitionsCol("partitions")
    .transform(partitionerModel.transform(exact))

  val evaluator = new KnnSimilarityEvaluator()
    .setApproximateNeighborsCol("routed")
    .setExactNeighborsCol("exact")

  println(evaluator.evaluate(routed))
} finally {
  model.close()
}
```
{% endtab %}

{% endtabs %}

Use a sample of the queries, because a brute force index compares each query with every item.

## Tuning

- `numPartitions` must be the same as the `numPartitions` of the index.
- `balanceTolerance` (default 0.05) sets how much larger or smaller than the average a partition may be.
- `numFineClusters` (default 64 times `numPartitions`) sets how many small clusters the partitions are built from.
  More clusters let partitions follow the shape of the data more closely, at the cost of a slower fit.
- `sampleFraction` sets the fraction of items the clusters are computed on. By default enough items are sampled for
  about 100 per cluster.
- `maxRefinementPasses` (default 10) sets how many passes improve the partitions after the clusters are packed.
  `0` disables them.

With many clusters the partitioner computes them in two levels and finds the nearest clusters with an hnsw index over
the cluster centers. `twoLevelThreshold` (default 1024) and `centroidIndexThreshold` (default 4096) set from how many
clusters on these are used. Above `centroidIndexThreshold` the `seed` no longer makes the assignment reproducible,
because it does not control how the hnsw index is built. When Spark serializes with Kryo, set the [registrator]({{ site.baseurl }}{% link docs/user_guide/deployment.md %}#using-kryo-serialization) so the
hnsw index over the cluster centers can be sent to the executors.

The partitioner model broadcasts its cluster centers to the executors. Call `close()` on it to release them when you
are done routing.

## Saving and loading the partitioner

The partitioner model is saved and loaded like other Spark ML models. Keep it with the index, because queries must be
routed with the partitioner the index was partitioned with.

{% tabs example_partitioning_save %}

{% tab example_partitioning_save python %}
```python
from pyspark_hnsw.partitioning import BalancedPartitionerModel

partitioner_model.write().overwrite().save(path)

partitioner_model = BalancedPartitionerModel.load(path)
```
{% endtab %}

{% tab example_partitioning_save scala %}
```scala
import com.github.jelmerk.spark.partitioning.BalancedPartitionerModel

partitionerModel.write.overwrite().save(path)

val partitionerModel = BalancedPartitionerModel.load(path)
```
{% endtab %}

{% endtabs %}

## Using your own partitions

You can also compute the partitions yourself: set `partitionCol` to an integer column with the partition of each item,
and `queryPartitionsCol` to an array column with the partitions to search for each query. Make sure the partitions
are balanced, with roughly equal sizes, because the largest partition determines how much memory an executor needs.
