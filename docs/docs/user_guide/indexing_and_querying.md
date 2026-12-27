---
title: Indexing and querying
parent: User guide
nav_order: 1
---

# Indexing and querying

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
  [Quantizing vectors]({{ site.baseurl }}{% link docs/user_guide/vector_preprocessing.md %}#quantizing-vectors)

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
