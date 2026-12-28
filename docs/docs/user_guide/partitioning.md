---
title: Partitioning by similarity
parent: User guide
nav_order: 2
---

# Partitioning by similarity

An index is split into partitions, also called shards, and each partition is a separate hnsw index on its own
executor. By default items are spread over the partitions by their identifier, so the neighbors of a query can be in
any partition and every query searches every partition.

That makes querying more expensive the more partitions there are. The time an hnsw search takes grows only slowly with
the number of items in the index, so searching 64 partitions of a million items each is far more work than searching a
single index of 64 million items. Every partition also returns its own `k` best candidates, which are sent back and
merged. The work per query therefore grows almost in proportion to the number of partitions. Adding partitions lets an
index hold more items, but every query then keeps more executor cores busy, so the same cluster answers fewer queries
per second. [Replicas]({{ site.baseurl }}{% link docs/user_guide/deployment.md %}#replicating-indices) make up for that
by adding executors that hold a copy of the index, at the cost of the memory those copies take.

`BalancedPartitioner` instead puts items that are close to each other in the same partition, and tells each query
which few partitions hold its neighbors. A query then searches only those partitions.

<figure class="figure">
{% include figures/partitioning/identifier_vs_similarity.svg %}
<figcaption>The same items in three partitions. Spread by identifier, a query's five nearest neighbors (ringed) end up
in every partition, so every partition has to be searched. Grouped by similarity, they sit in one partition.</figcaption>
</figure>

The partitions have to meet two requirements that pull against each other. They must be balanced, because the largest
partition determines how much memory an executor needs. They must also be coherent, so that a query's neighbors sit in
as few partitions as possible. Spreading by identifier gives perfect balance and no coherence at all. A clustering
algorithm such as [k-means](https://en.wikipedia.org/wiki/K-means_clustering) gives the opposite: clusters of items that
are close together, but of very different sizes. `BalancedPartitioner` aims for both balance and coherence.

## When to use it

First use as few partitions as the memory of the executors allows.
[`numThreads`]({{ site.baseurl }}{% link docs/user_guide/indexing_and_querying.md %}#indexing) lets a partition be built
and searched with all cores of an executor, so a few large partitions are usually better than many small ones: a
search of a large partition takes only a little longer than a search of a small one, and a query that searches every
partition misses none of its neighbors.

Use `BalancedPartitioner` when

- the items need so much memory that they have to be spread over many partitions, a few dozen or more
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

Building the index also takes longer. Fitting the partitioner reads all items three times: to count them, to sample them
for clustering, and to build the cluster graph. Building the index then also assigns every item to its partition, which
takes a search for the cluster centers nearest to it.

{: .important }
Use a higher `ef` than you would for an index partitioned by identifier, for example 400 to 800. A query's neighbors
are concentrated in few partitions, so each search has to find more of them. See
[choosing how many partitions a query searches](#choosing-how-many-partitions-a-query-searches).

## How it works

Fitting the partitioner clusters the items into many small clusters, builds a graph of how those clusters border
each other, and packs the clusters into partitions. Routing then sends each query to the partitions that hold the
clusters nearest to it.

### Fine clusters

The partitioner first clusters a sample of the items with k-means into many small clusters, by default 64 per
partition (`numFineClusters`). Each partition is later built from dozens of these clusters, so a partition can follow
the shape of the data instead of being a single round blob. The sample holds about 100 items per cluster and at least
100,000 items (`sampleFraction`). For 100 million vectors in 64 partitions that is about 410,000 vectors.

k-means does not promise clusters of similar size, and on skewed data one cluster can take up a whole dense region.
Packing can only move whole clusters, so a cluster that is a large part of a partition leaves little room to balance
the partitions. Every cluster that holds more than an eighth of a partition (`splitFactor`) is therefore split in two
with k-means, and halves that are still too large are split again.

<figure class="figure">
{% include figures/partitioning/splitting.svg %}
<figcaption>Splitting one oversized cluster, with a limit of 130 items. k-means with k = 2 divides its 300 items into
halves of 115 and 185. The half of 115 fits and stays as it is. Only the half of 185 is split again, into 92 and 93.
Squares mark the cluster centers.</figcaption>
</figure>

Identical vectors cannot be split. A cluster of duplicates stays whole however large it is, so a dataset with many
duplicates can still end up with a partition over its limit. The partitioner logs a warning when that happens.

### The cluster graph

Next, one pass over all items finds each item's nearest and second-nearest cluster center. Every item adds one to the
weight of the edge between those two clusters. A query near such an item often has neighbors in both clusters, so the
weight of an edge says how much recall is lost when the two clusters end up in different partitions.

<figure class="figure">
{% include figures/partitioning/cluster_graph_edge.svg %}
<figcaption>The highlighted vector belongs to cluster P, and Q is its second-nearest cluster. Every vector counts this
way, so the edge P–Q ends up holding how many vectors of P have Q as their second choice, and the other way
round.</figcaption>
</figure>

Each cluster becomes a node of the graph, weighted by the number of items in it. From here on the partitioner works
with this graph only. For 100 million vectors in 64 partitions it has about 4,096 nodes, small enough to partition on
the driver in seconds.

<figure class="figure">
{% include figures/partitioning/cluster_graph.svg %}
<figcaption>Left, 18 vectors in four clusters, each marked with the letter of its second-nearest cluster. Right, the
graph. Node P weighs 6, its number of vectors. The edge P–R weighs 6: 3 vectors in P marked R plus 3 in R marked P.
P and S get no edge, because no vector is marked with the diagonal cluster.</figcaption>
</figure>

### Packing

Packing divides the graph into `numPartitions` partitions. It keeps heavy edges inside partitions, while keeping
every partition within `balanceTolerance`, by default 5%, of the average size.

It starts by splitting the clusters along the direction in which their centers spread the most, with large clusters
counting more. The clusters are sorted along that direction and cut where the running total of items reaches the
right share, and each side is split again the same way until there are `numPartitions` partitions.

<figure class="figure">
{% include figures/partitioning/principal_axis.svg %}
<figcaption>Circles are clusters sized by their items, lines are edges as thick as their weight. Cut 1 splits off
about a third of the 625 items, cut 2 halves the remaining 405. The partitions hold 220, 200 and 205 items, within 6%
of the average of 208.</figcaption>
</figure>

Cuts along a straight line can still cut through heavy edges, so up to `maxRefinementPasses` passes then reconsider
every cluster. Each pass places every cluster in the partition it has the most edge weight to, favoring partitions
that are less full and never placing it in a partition it would make too large. This is the restreaming LDG algorithm
by [Nishimura and Ugander](https://doi.org/10.1145/2487575.2487696). The best pass is kept, and a final step moves
clusters out of partitions that are too large or into partitions that are too small, cutting as little edge weight as
possible.

### Routing

To route a query, the partitioner finds the cluster centers nearest to it and returns the partitions that hold them,
nearest first. The `fixed` strategy returns the `numProbe` nearest partitions. The `adaptive` strategy, the default,
returns more partitions for queries that lie between partitions and fewer for queries deep inside one:

1. Find the cluster center nearest to the query, at distance _d_. Its partition is always searched.
2. Set a threshold of `(1 + probeEpsilon)` × _d_.
3. Walk through the other clusters from nearest to farthest. Each one closer than the threshold adds its partition,
   unless that partition is already included.
4. Stop at the first cluster beyond the threshold, but not before `minProbe` partitions are included, and stop as soon
   as `maxProbe` partitions are included.

For example, with `probeEpsilon=0.1` and the nearest center at distance 2.0, the threshold is 2.2:

| cluster | partition | distance | within 2.2? | result                 |
|---------|-----------|----------|-------------|------------------------|
| 1       | A         | 2.00     | yes         | search A               |
| 2       | A         | 2.10     | yes         | A is already included  |
| 3       | B         | 2.15     | yes         | search B               |
| 4       | C         | 2.40     | no          | stop                   |

<figure class="figure">
{% include figures/partitioning/routing.svg %}
<figcaption>Routing one query. Each dot is a cluster center, labeled with its partition. The nearest center is in
partition A, so <code>fixed</code> routing with one partition searches A. Adaptive routing with
<code>probeEpsilon=0.25</code> also takes every partition with a center inside the dashed circle, here B, whose nearest
center is only 11% farther away.</figcaption>
</figure>

The threshold is relative to _d_ because distances differ across the data: in a dense region everything is close
together, in a sparse region far apart. A query that lies exactly on a cluster center has _d_ = 0, and searches only
`minProbe` partitions.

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
in Scala. The examples below call it `partitioner_model` and `partitionerModel`. Its `partitionSizes()` method returns
a DataFrame with the number of items and fine clusters in each partition, as counted when the partitioner was fitted.

To combine partitioning with [quantization]({{ site.baseurl }}{% link docs/user_guide/vector_preprocessing.md %}#quantizing-vectors), put the partitioner before the quantizer, so it
clusters the original vectors: a `Normalizer`, then the `BalancedPartitioner` with `inner-product`, then the
`ScalarQuantizer`, then the index with `inner-product` on the quantized column.

### Parameters

`BalancedPartitioner` takes the following parameters

- `featuresCol` - a vector, float array or double array column. Sparse vectors are not supported. Defaults to
  `features`

- `distanceFunction` - one of `euclidean`, `cosine` or `inner-product`. Use the same distance function as the index.
  Defaults to `cosine`

- `numPartitions` - the number of partitions. Must be the same as the `numPartitions` of the index

- `numFineClusters` - the number of small clusters the partitions are built from. More clusters let partitions follow
  the shape of the data more closely, at the cost of a slower fit. Defaults to 64 times `numPartitions`

- `sampleFraction` - the fraction of items the clusters are computed on. Defaults to enough items for about 100 per
  cluster, and at least 100,000

- `balanceTolerance` - how much larger or smaller than the average a partition may be. Defaults to 0.05

- `splitFactor` - clusters that hold more than the number of items divided by `splitFactor` times `numPartitions`,
  that is more than 1 / `splitFactor` of a partition, are split. Defaults to 8

- `maxRefinementPasses` - the maximum number of passes that improve the partitions after the clusters are packed. `0`
  disables them. Defaults to 10

- `maxIter` - the maximum number of k-means iterations. Defaults to 20

- `tol` - k-means stops when no cluster center moves more than this. Defaults to 1e-4

- `seed` - the seed for sampling, k-means and packing. Defaults to 42

- `partitionCol` - the column the partition of an item is written to. Defaults to `partition`

- `queryPartitionsCol` - the column the partitions to search for a query are written to. Defaults to `partitions`

- `probeStrategy`, `numProbe`, `minProbe`, `maxProbe` and `probeEpsilon` - see below

The following parameters can also be changed on the fitted `BalancedPartitionerModel`, without fitting it again:

- `partitionCol` and `queryPartitionsCol`

- `probeStrategy` - `fixed` or `adaptive`, see [routing](#routing). Defaults to `adaptive`

- `numProbe` - the number of partitions a query searches with the `fixed` strategy. Defaults to 4

- `minProbe` - the minimum number of partitions a query searches with the `adaptive` strategy. Defaults to 1

- `maxProbe` - the maximum number of partitions a query searches with the `adaptive` strategy. Defaults to 8

- `probeEpsilon` - how much farther than the nearest cluster a cluster may be for its partition to be searched with
  the `adaptive` strategy, relative to the distance to the nearest cluster. Defaults to 0.1

#### Expert parameters

With many clusters the partitioner computes them in two levels, first about the square root of `numFineClusters`
coarse clusters and then the fine clusters within each, and finds the nearest clusters with an hnsw index over the
cluster centers.

- `twoLevelThreshold` - the number of fine clusters above which they are computed in two levels. Defaults to 1024

- `centroidIndexThreshold` - the number of fine clusters above which the nearest clusters are found with an hnsw index.
  Above it, `seed` no longer makes the assignment reproducible, because it does not control how the hnsw index is
  built. Defaults to 4096

When Spark serializes with Kryo, set the [registrator]({{ site.baseurl }}{% link docs/user_guide/deployment.md %}#using-kryo-serialization) so the
hnsw index over the cluster centers can be sent to the executors.

The partitioner model broadcasts its cluster centers to the executors. Call `close()` on it to release them when you
are done routing.

## Choosing how many partitions a query searches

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

At the same average number of partitions, `adaptive` holds more neighbors than `fixed`, because it spends the extra
searches on the queries near the borders between partitions.

The hnsw index finds fewer neighbors than the searched partitions hold, because a query's neighbors are concentrated in
few partitions and each search has to find most of them. A higher `ef` closes most of that gap. With 16 partitions
and 10 million vectors, the index found within half a point of what the searched partitions held at `ef=400`. With 64
partitions and 100 million vectors, `ef=800` still found a few tenths of a point more than `ef=400`.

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
partitioned by identifier found more neighbors. The work of an index partitioned by identifier grows with the number
of partitions, the work of an index partitioned by similarity much less so.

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
