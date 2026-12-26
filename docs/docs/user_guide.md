---
title: User guide
nav_order: 5
---

# User guide

## Introduction

Nearest neighbor search is the problem of finding the closest data points to a given query point in a multi-dimensional space,
commonly used in recommendation systems, image retrieval, and machine learning. A brute-force approach involves computing 
the distance between the query and every data point in the dataset, which guarantees exact results but becomes computationally 
infeasible as the dataset grows, especially in high-dimensional spaces where the cost is O(Nd) 
(with N being the number of points and d the dimensionality). 

To overcome this, approximate nearest neighbor (ANN) search techniques trade off some accuracy for significant speed 
improvements. One of the most efficient ANN methods is Hierarchical Navigable Small World (HNSW), which organizes data 
into a multi-layered small-world graph, enabling fast traversal with logarithmic search complexity. 
HNSW efficiently balances speed and accuracy, making it a popular choice for large-scale nearest neighbor search problems.

One of the main drawbacks of the HNSW algorithm is its high memory consumption. Unlike tree-based or hash-based methods,
HNSW stores a graph where each node (data point) maintains multiple bidirectional connections, leading to significant memory overhead,
especially for large datasets. Additionally, due to its graph-based nature, HNSW is inherently not designed for distributed execution,
as the graph structure requires global connectivity for efficient search traversal.
This makes it challenging to partition the graph across multiple machines without degrading performance.
However, sharding can be used to distribute HNSW by splitting the dataset into multiple independent indices,
each residing on a different machine. Queries can then be routed to relevant shards based on techniques like geometric partitioning or clustering, 
and the results can be merged to approximate a global nearest neighbor search.

While this approach introduces trade-offs, such as potential cross-shard communication and slightly lower recall,
it enables scaling HNSW to massive datasets that cannot fit into a single machine’s memory.

Hnswlib spark is an implementation of this idea built on top of Apache Spark.

## Indexing

Apache Spark operates in a master-worker model where the driver program orchestrates execution, 
manages the DAG (Directed Acyclic Graph) of tasks, and coordinates data shuffling between stages. 

The driver communicates with executors, which are distributed across a cluster and handle task execution.

Each executor is a JVM process running on a worker node, allocated multiple task slots, 
where each slot represents a unit of parallelism. Traditionally, a task in Spark runs within a single task slot,
utilizing one CPU core, meaning that if an executor has four cores, it can run up to four tasks in parallel,
assuming four slots are allocated.

However, with stage-level scheduling, Spark introduced the flexibility to assign multiple CPU cores to a single task,
changing the traditional execution model. 

This is particularly useful for building distributed HNSW indexes, as the indexing process is highly multithreaded,
and this allows us to create a small number of large indices rather than many fragmented ones.

Creating a distributed knn index with hnsw spark is easy and can be accomplished within a few lines.

{: .warning }
Avoid using ephemeral resources like AWS spot instances for executors. Since indices reside in memory, losing an executor means they cannot be recovered.


{% tabs example_1 %}

{% tab example_1 python %}
```python
from pyspark_hnsw.knn import HnswSimilarity

hnsw = HnswSimilarity(
    identifierCol='id',
    featuresCol='features',
    distanceFunction='cosine',
    numPartitions=2,
    numThreads=2,
    k=10,
    m=16,
    efConstruction=200,
    ef=200,
)

model = hnsw.fit(items)
```
{% endtab %}

{% tab example_1 scala %}
```scala
import com.github.jelmerk.spark.knn.hnsw.HnswSimilarity

val hnsw = new HnswSimilarity()
  .setIdentifierCol("id")
  .setFeaturesCol("features")
  .setDistanceFunction("cosine")
  .setNumPartitions(2)
  .setNumThreads(2)
  .setK(10)
  .setM(16)
  .setEfConstruction(200)
  .setEf(200)

val model = hnsw.fit(items)
```
{% endtab %}

{% endtabs %}

The input DataFrame (e.g., items) must contain two columns:

- `id` - can be a long, int or string

- `features` - can be a vector, sparse vector, float array, double array or quantized vector, see
  [Quantizing vectors](#quantizing-vectors)

- `distanceFunction` - one of bray-curtis, canberra, cosine, correlation, euclidean, inner-product, manhattan

- `numPartitions` Sets the number of shards to create. Fewer partitions are generally better, as more partitions speed up 
indexing but can significantly slow down queries unless the data is pre-partitioned.

- `numThreads` Controls the number of CPU cores used for indexing a shard and cannot exceed the cores available on 
an executor. It’s best to set this value equal to the executor’s core count for optimal performance.

- `k` Sets the number of similar matches to return

- `m` The maximum number of bi-directional connections (neighbors) per node. Higher values improve recall but increase memory usage and search time.

- `ef` The size of the dynamic candidate list during the search. A higher ef improves recall at the cost of search speed.

- `efConstruction` Similar to ef, but used during index construction. A higher efConstruction results in a more accurate graph with better recall but increases indexing time and memory usage

After fitting the model, the Spark UI will show running tasks even after the fit method returns.

![image]({{ site.baseurl }}/assets/images/job_group.png)

Each task reserves 2 cores (as set by numThreads) and retains cluster resources until the model is explicitly released 
by calling `close()` on the model. Models are `AutoCloseable`, so in Python you can use them in a `with` block and in
Scala 2.13 with `scala.util.Using`.

A model that is garbage collected without being closed stops its tasks and logs a warning. A DataFrame returned by
`transform` keeps the tasks of its model running for as long as the DataFrame itself is in use. Do not rely on garbage
collection to release the cores: it can take a long time before the model is collected, if ever.

Each task starts a gRPC service for querying the index and registers itself with the driver once the service is running. 
The fit method completes when all partitions are registered, but the tasks continue running in the background.

`partitionSummaries()` on the model returns a DataFrame with a row for each partition: the number of items in it
(`size`), the approximate heap memory its index uses in bytes (`ramBytesUsed`), the number of searches its replicas
answered since the model was created (`numSearches`), the time they spent on them in milliseconds (`searchMillis`),
and the hosts serving its replicas. `numSearches` and `searchMillis` add up all replicas of the partition.

Queries finish when the busiest replica has answered its searches. Each batch of queries goes to a random replica of
every partition, so `searchMillis` divided by the number of hosts is the load on each replica of a partition. The
partition with the highest load per replica compared to the average shows how much query throughput uneven load costs,
and which partitions are hot.

## Querying

To query the index you call transform on the produced model. 

{% tabs example_2 %}

{% tab example_2 python %}
```python
model.transform(queries)
```
{% endtab %}

{% tab example_2 scala %}
```scala
model.transform(queries)
```
{% endtab %}

{% endtabs %}

The query DataFrame (e.g., queries) must contain one column:

- `features` - must match the type and dimensionality of the features column in the input DataFrame

The output dataframe produced by transform will include an additional column, `prediction` by default. 
It contains an array of up to k structs, each with a neighbor and distance field. Neighbor is the identifier of the 
item matched, the distance indicates how far the item is removed from the query Smaller distances indicate that the 
index item is closer to the query. 

The prediction is obtained by querying all shards through their gRPC APIs for the top k items and selecting the closest 
k items from the combined result list.

When you query the items that are in the index, every item finds itself as its own nearest neighbor. Set
`queryIdentifierCol` to the column holding the identifier of each query to leave the query out of its neighbors. The
column must have the same type as the identifiers in the index.

## Classification and regression

`HnswClassifier` and `HnswRegressor` predict the label of a query from the labels of its k nearest neighbors.
`BruteForceClassifier` and `BruteForceRegressor` do the same with exact neighbors. They take the same params as
`HnswSimilarity` and `BruteForceSimilarity`, and the index servers keep the label of every item next to the index, so
predicting a label costs no more than finding the neighbors.

{% tabs example_classification %}

{% tab example_classification python %}
```python
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.feature import StringIndexer
from pyspark_hnsw.knn import HnswClassifier
from pyspark_hnsw.util import closing_stages

indexer = StringIndexer(inputCol="category", outputCol="label")

classifier = HnswClassifier(
    identifierCol="id",
    featuresCol="features",
    labelCol="label",
    k=10,
    weighting="distance",
    numPartitions=8,
)

with closing_stages(Pipeline(stages=[indexer, classifier]).fit(items)) as model:
    predictions = model.transform(queries)
    accuracy = MulticlassClassificationEvaluator(metricName="accuracy").evaluate(predictions)
```
{% endtab %}

{% tab example_classification scala %}
```scala
import com.github.jelmerk.spark.knn.hnsw.HnswClassifier
import com.github.jelmerk.spark.util.PipelineModels
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.evaluation.MulticlassClassificationEvaluator
import org.apache.spark.ml.feature.StringIndexer

val indexer = new StringIndexer()
  .setInputCol("category")
  .setOutputCol("label")

val classifier = new HnswClassifier()
  .setIdentifierCol("id")
  .setFeaturesCol("features")
  .setLabelCol("label")
  .setK(10)
  .setWeighting("distance")
  .setNumPartitions(8)

val model = new Pipeline().setStages(Array(indexer, classifier)).fit(items)

try {
  val predictions = model.transform(queries)
  val accuracy    = new MulticlassClassificationEvaluator().setMetricName("accuracy").evaluate(predictions)
} finally {
  PipelineModels.closeable(model).close()
}
```
{% endtab %}

{% endtabs %}

The labels of a classifier must be class indices: integers from 0 to the number of classes - 1. `StringIndexer`
creates them from any column. The number of classes comes from the metadata of the label column when it has any, and
from the largest label otherwise. The model adds three columns:

- `rawPrediction` - a vector with the votes for every class
- `probability` - the votes divided by their sum
- `prediction` - the class with the most votes. When classes tie, the class of the nearest neighbor among them wins

Set `rawPredictionCol` or `probabilityCol` to an empty string to leave that column out.

A regressor takes any numeric label and adds a `prediction` column with the mean label of the neighbors, weighted by
their votes.

The vote of a neighbor depends on `weighting`:

- `uniform`, the default - every neighbor has one vote
- `distance` - a neighbor votes with 1 divided by its distance to the query. When neighbors are at distance 0, only
  they vote. The `inner-product` distance can be negative, so it cannot be used with this weighting.

Set `weightCol` to a column of non-negative instance weights to multiply the vote of each item by its weight. The
prediction columns are null for a query whose neighbors cast no votes, for example because `queryPartitionsCol` sends
it only to empty partitions.

Set `neighborsCol` to also output the neighbors the prediction is based on, in the same format as the `prediction`
column of `HnswSimilarity`. To evaluate a model on the items it was fitted on, set `queryIdentifierCol` so that items do
not vote for themselves.

### Tuning

The index servers of a model hold executor cores until the model is closed. Spark's `CrossValidator` and
`TrainValidationSplit` fit a model for every param map, but never close them, so they keep piling up cores, and once a
fit cannot get cores for its index servers it waits forever. Use `ClosingCrossValidator` and
`ClosingTrainValidationSplit` instead. They close every model as soon as the next one is fitted, so only the best model
is left open. They fit one model at a time, so `parallelism` must be 1, and they cannot collect sub models.

{% tabs example_tuning %}

{% tab example_tuning python %}
```python
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.tuning import ParamGridBuilder
from pyspark_hnsw.knn import HnswClassifier
from pyspark_hnsw.tuning import ClosingCrossValidator

classifier = HnswClassifier(identifierCol="id", featuresCol="features", numPartitions=8)

grid = ParamGridBuilder() \
    .addGrid(classifier.k, [5, 10, 20]) \
    .addGrid(classifier.weighting, ["uniform", "distance"]) \
    .build()

validator = ClosingCrossValidator(
    estimator=classifier,
    estimatorParamMaps=grid,
    evaluator=MulticlassClassificationEvaluator(metricName="accuracy"),
    numFolds=3,
)

with validator.fit(items).bestModel as model:
    predictions = model.transform(queries)
```
{% endtab %}

{% tab example_tuning scala %}
```scala
import com.github.jelmerk.spark.knn.hnsw.{HnswClassificationModel, HnswClassifier}
import com.github.jelmerk.spark.tuning.ClosingCrossValidator
import org.apache.spark.ml.evaluation.MulticlassClassificationEvaluator
import org.apache.spark.ml.tuning.ParamGridBuilder

val classifier = new HnswClassifier()
  .setIdentifierCol("id")
  .setFeaturesCol("features")
  .setNumPartitions(8)

val grid = new ParamGridBuilder()
  .addGrid(classifier.k, Array(5, 10, 20))
  .addGrid(classifier.weighting, Array("uniform", "distance"))
  .build()

val validator = new ClosingCrossValidator()
  .setEstimator(classifier)
  .setEstimatorParamMaps(grid)
  .setEvaluator(new MulticlassClassificationEvaluator().setMetricName("accuracy"))
  .setNumFolds(3)

val model = validator.fit(items).bestModel.asInstanceOf[HnswClassificationModel]

try {
  val predictions = model.transform(queries)
} finally {
  model.close()
}
```
{% endtab %}

{% endtabs %}

The best model of a pipeline is a pipeline model, close it with `closing_stages` in Python and
`PipelineModels.closeable` in Scala. The validators are saved as a `CrossValidator` or `TrainValidationSplit`, and the
closing validators load those too.

## Partitioning by similarity

By default items are spread over the index partitions by their identifier, so the neighbors of a query can be in any
partition and every query searches every partition. With many partitions that makes querying expensive.

`BalancedPartitioner` instead puts items that are close to each other in the same partition, and tells each query
which few partitions hold its neighbors. A query then searches only those partitions.

### When to use it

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

### How it works

The partitioner clusters a sample of the items into many small clusters with k-means, by default 64 per partition.
It then packs those clusters into `numPartitions` partitions of at most 5% more or fewer items than the average,
keeping clusters whose items lie on the boundary between them in the same partition. A query searches the partitions
that hold the clusters nearest to it.

### Usage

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

To combine partitioning with [quantization](#quantizing-vectors), put the partitioner before the quantizer, so it
clusters the original vectors: a `Normalizer`, then the `BalancedPartitioner` with `inner-product`, then the
`ScalarQuantizer`, then the index with `inner-product` on the quantized column.

### Choosing how many partitions a query searches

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

### Comparing the search effort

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

### Measuring recall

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

### Tuning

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
because it does not control how the hnsw index is built. When Spark serializes with Kryo, set the [registrator](#using-kryo-serialization) so the
hnsw index over the cluster centers can be sent to the executors.

The partitioner model broadcasts its cluster centers to the executors. Call `close()` on it to release them when you
are done routing.

### Saving and loading the partitioner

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

### Using your own partitions

You can also compute the partitions yourself: set `partitionCol` to an integer column with the partition of each item,
and `queryPartitionsCol` to an array column with the partitions to search for each query. Make sure the partitions
are balanced, with roughly equal sizes, because the largest partition determines how much memory an executor needs.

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

## Saving and loading the model

It is possible to save and load an index.

{% tabs example_5 %}

{% tab example_5 python %}
```python
from pyspark_hnsw.knn import HnswSimilarityModel

model.write().overwrite().save(path)

loaded = HnswSimilarityModel.read().load(path)
```
{% endtab %}

{% tab example_5 scala %}
```scala
import com.github.jelmerk.spark.knn.hnsw.HnswSimilarityModel

model.write.overwrite().save(path)

val loaded = HnswSimilarityModel.read.load(path)

```
{% endtab %}

{% endtabs %}

## Appending to an existing index

To append to an index, first save it, then reference the output path when creating a new model. The types of the 
input dataframe must match that of the initial model. The number of partitions must match that of the initial model

To append to an index, save it first, then use the output path when creating a new model.
The input dataframe’s types must match the types used to construct the initial model.

It is not possible to change the partition count when appending to an existing index.

{: .warning }
Indices are limited by executor memory. 
When appending to an index, ensure ample memory headroom. You may want to over partition to avoid exceeding memory 
limits in the future.

{% tabs example_6 %}

{% tab example_6 python %}
```python
from pyspark_hnsw.knn import HnswSimilarity

items = spark.table("items") # Must match the data types of the initial model

hnsw = HnswSimilarity(
    identifierCol='id',
    featuresCol='features',
    numPartitions=2,
    numThreads=2, # Must match the number of partitions in the initial model
    initialModelPath=path, # Location where your model is saved.
)

model = hnsw.fit(items)
```
{% endtab %}

{% tab example_6 scala %}
```scala
import com.github.jelmerk.spark.knn.hnsw.HnswSimilarity

val items = spark.table("items") // Must match the data types of the initial model

val hnsw = new HnswSimilarity()
  .setIdentifierCol("id")
  .setFeaturesCol("features")
  .setNumPartitions(2) // Must match the number of partitions in the initial model
  .setNumThreads(2)
  .setInitialModelPath(path) // Location where your model is saved.
  

val model = hnsw.fit(items)
```
{% endtab %}

{% endtabs %}

## Evaluating index accuracy

Approximate nearest neighbor (ANN) search sacrifices some accuracy for much faster queries.

Hnswlib Spark includes a brute-force nearest neighbor search implementation, which is slow but always accurate. 
You can use it in conjunction with KnnSimilarityEvaluator to evaluate the quality of the results from the HNSW index.

Brute-force knn search is very slow, so use a small sample to assess accuracy.

{% tabs example_7 %}

{% tab example_7 python %}
```python
from pyspark.ml import Pipeline

from pyspark_hnsw.evaluation import KnnSimilarityEvaluator
from pyspark_hnsw.knn import BruteForceSimilarity, HnswSimilarity

hnsw = HnswSimilarity(
    identifierCol='id',
    featuresCol='features',
    numPartitions=1,
    numThreads=2,
    k=10,
    distanceFunction='cosine',
    predictionCol='approximate' # the approximate predictions will be stored in this column
)

bruteForce = BruteForceSimilarity(
    identifierCol=hnsw.getIdentifierCol(),
    featuresCol=hnsw.getFeaturesCol(),
    numPartitions=1,
    numThreads=2,
    k=hnsw.getK(),
    distanceFunction=hnsw.getDistanceFunction(),
    predictionCol='exact', # the exact predictions will be stored in this column
)

pipeline = Pipeline(stages=[hnsw, bruteForce])

model = pipeline.fit(items)

output = model.transform(queries)

evaluator = KnnSimilarityEvaluator(approximateNeighborsCol='approximate', exactNeighborsCol='exact')

accuracy = evaluator.evaluate(output)

print(f"Accuracy: {accuracy}")
```
{% endtab %}

{% tab example_7 scala %}
```scala
import org.apache.spark.ml.Pipeline

import com.github.jelmerk.spark.knn.bruteforce.BruteForceSimilarity
import com.github.jelmerk.spark.knn.evaluation.KnnSimilarityEvaluator
import com.github.jelmerk.spark.knn.hnsw.HnswSimilarity

val hnsw = new HnswSimilarity()
  .setIdentifierCol("id")
  .setFeaturesCol("features")
  .setNumPartitions(1)
  .setNumThreads(2)
  .setK(10)
  .setDistanceFunction("cosine")
  .setPredictionCol("approximate") // the approximate predictions will be stored in this column

val bruteForce = new BruteForceSimilarity()
  .setIdentifierCol(hnsw.getIdentifierCol)
  .setFeaturesCol(hnsw.getFeaturesCol)
  .setNumPartitions(1)
  .setNumThreads(2)
  .setK(hnsw.getK)
  .setDistanceFunction(hnsw.getDistanceFunction)
  .setPredictionCol("exact") // the exact predictions will be stored in this column

val pipeline = new Pipeline()
  .setStages(Array(hnsw, bruteForce))

val model = pipeline.fit(items)

val output = model.transform(queries)

val evaluator = new KnnSimilarityEvaluator()
  .setApproximateNeighborsCol("approximate")
  .setExactNeighborsCol("exact")

val accuracy = evaluator.evaluate(output)

println(s"Accuracy: $accuracy")
```
{% endtab %}

{% endtabs %}

## Converting vectors

Hnswlib Spark supports MLlib vectors, float arrays, and double arrays as features. MLlib vectors use the most memory, 
double arrays use less, and float arrays use the least but with lower precision, affecting accuracy.
`VectorConverter` allows conversion between these types.

{% tabs example_8 %}

{% tab example_8 python %}
```python
from pyspark_hnsw.conversion import VectorConverter

converter = VectorConverter(inputCol="featuresAsMlLibVector", outputCol="features", outputType="array<float>")

converter.transform(items)

```
{% endtab %}

{% tab example_8 scala %}
```scala
import com.github.jelmerk.spark.conversion.VectorConverter

val converter = new VectorConverter()
  .setInputCol("featuresAsMlLibVector")
  .setOutputCol("features")
  .setOutputType("array<float>")

converter.transform(items)
```
{% endtab %}

{% endtabs %}

`outputType` must be one of `array<float>`, `array<double>` or `vector`

## Normalizing vectors

By normalizing vectors to unit length, inner product search can be used to achieve the same results as cosine distance
since the cosine similarity between two normalized vectors is directly proportional to their inner product. 
This approach avoids the computational overhead of explicitly computing cosine distances, making queries faster and 
more efficient.

{% tabs example_9 %}

{% tab example_9 python %}
```python
from pyspark_hnsw.linalg import Normalizer

normalizer = Normalizer(inputCol="vector", outputCol="normalized_vector")

normalizer.transform(items)

```
{% endtab %}

{% tab example_9 scala %}
```scala
import com.github.jelmerk.spark.linalg.Normalizer

val normalizer = new Normalizer()
  .setInputCol("features")
  .setOutputCol("normalizedFeatures")

normalizer.transform(items)
```
{% endtab %}

{% endtabs %}
## Quantizing vectors

Vectors take most of the memory of an index. `ScalarQuantizer` stores them in one byte per dimension instead of four or
eight, which makes indices smaller and searches faster at the cost of a little accuracy. It fits a single range on a
sample of the values of all dimensions and maps each value to one of 256 steps within that range.

Quantize the items and the queries with the same fitted quantizer model. In a pipeline that happens automatically, because
the fitted pipeline model sends the queries through the same stages as the items.

{% tabs example_10 %}

{% tab example_10 python %}
```python
from pyspark.ml import Pipeline
from pyspark_hnsw.knn import HnswSimilarity
from pyspark_hnsw.linalg import Normalizer
from pyspark_hnsw.quantization import ScalarQuantizer
from pyspark_hnsw.util import closing_stages

pipeline = Pipeline(
    stages=[
        Normalizer(inputCol="features", outputCol="normalized"),
        ScalarQuantizer(inputCol="normalized", outputCol="quantized"),
        HnswSimilarity(identifierCol="id", featuresCol="quantized", distanceFunction="inner-product", k=10),
    ]
)

model = pipeline.fit(items)

with closing_stages(model):
    model.transform(queries).show()
```
{% endtab %}

{% tab example_10 scala %}
```scala
import scala.util.Using

import com.github.jelmerk.spark.knn.hnsw.HnswSimilarity
import com.github.jelmerk.spark.linalg.Normalizer
import com.github.jelmerk.spark.quantization.ScalarQuantizer
import com.github.jelmerk.spark.util.PipelineModels
import org.apache.spark.ml.Pipeline

val pipeline = new Pipeline().setStages(
  Array(
    new Normalizer().setInputCol("features").setOutputCol("normalized"),
    new ScalarQuantizer().setInputCol("normalized").setOutputCol("quantized"),
    new HnswSimilarity()
      .setIdentifierCol("id")
      .setFeaturesCol("quantized")
      .setDistanceFunction("inner-product")
      .setK(10)
  )
)

val model = pipeline.fit(items)

Using.resource(PipelineModels.closeable(model)) { _ =>
  model.transform(queries).show()
}
```
{% endtab %}

{% endtabs %}

`ScalarQuantizer` takes the following parameters

- `inputCol` - a vector, float array or double array column. Sparse vectors are not supported

- `outputCol` - the column the quantized vectors are written to

- `confidenceInterval` - the share of the values that falls within the range, centered on the median. The values outside
  it are clamped to the ends of the range. Defaults to 0.9999

- `sampleSize` - the number of vectors the range is computed from. Fitting on more vectors than this computes the range
  from a random sample. Defaults to 25000

- `seed` - the seed of the random sample

`HnswSimilarity` and `BruteForceSimilarity` search quantized vectors with the `euclidean` and `inner-product` distance
functions. Cosine distance cannot be used with quantized vectors, but normalizing the vectors with `Normalizer` before
quantizing them and searching by `inner-product` gives the same ranking. It is also more accurate than quantizing vectors
of different lengths, because all normalized vectors fit the range equally well.

The quantizer model marks its output column, and the index model rejects queries that were quantized by a quantizer
model that encodes differently from the one that quantized the items. Spark drops this mark in some operations, for
example in SQL expressions, UDFs and some table formats. The index model then logs a warning and searches the queries
without the check.

A pipeline model saves and loads the quantizer model together with the index. `closing_stages` in Python and
`PipelineModels.closeable` in Scala close every stage of a pipeline model that holds resources, such as the index model.

Measured on a laptop with indices that use `m` 16 and `efConstruction` 200, quantization made indices 1.6 to 3.1 times
smaller and searches about twice as fast, and lowered recall@10 at the same `ef` by 0.7 to 1.3 points. The saving grows
with the number of dimensions, because the links between items in the graph take the same memory either way.

| Dataset                      | Memory per item, float → quantized | Recall@10 at `ef` 320, float → quantized |
|------------------------------|------------------------------------|------------------------------------------|
| SIFT, 128 dimensions         | 805 → 445 bytes                    | 0.998 → 0.985                            |
| GloVe, 100 dimensions        | 705 → 433 bytes                    | 0.900 → 0.890                            |
| NYTimes, 256 dimensions      | 1,329 → 585 bytes                  | 0.916 → 0.905                            |
| arXiv titles, 768 dimensions | 3,365 → 1,085 bytes                | 0.993 → 0.985                            |

To measure the accuracy quantization costs on your own data, compare a `BruteForceSimilarity` on the quantized vectors
with one on the original vectors, as described in [Evaluating index accuracy](#evaluating-index-accuracy). The
`hnswlib-examples-pyspark-quantization` example compares a quantized and an unquantized index of word vectors on a
laptop.
