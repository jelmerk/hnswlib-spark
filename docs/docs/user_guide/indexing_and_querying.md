---
title: Indexing and querying
parent: User guide
nav_order: 2
---

# Indexing and querying

This page shows how to build an index and query it. How the index works is explained in
[How it works]({{ site.baseurl }}{% link docs/user_guide/how_it_works.md %}).

## Indexing

Creating a distributed index takes a few lines.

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

The items DataFrame must contain two columns:

- `id` - the identifier of the item, a long, int or string. The column is set with `identifierCol`, which defaults to
  `id`

- `features` - the vector of the item, a vector, sparse vector, float array, double array or quantized vector, see
  [Quantizing vectors]({{ site.baseurl }}{% link docs/user_guide/reducing_memory.md %}#quantizing-vectors). The
  column is set with `featuresCol`, which defaults to `features`

`HnswSimilarity` takes the following parameters

- `distanceFunction` - one of `bray-curtis`, `canberra`, `cosine`, `correlation`, `euclidean`, `inner-product` or
  `manhattan`, or the fully qualified class name of your own distance function. Defaults to `cosine`

- `numPartitions` - the number of partitions the index is split into. Must be set

- `numThreads` - the number of cores each partition is built and searched with. Cannot exceed the number of cores of
  an executor, and is best set to it. Must be set

- `k` - the number of nearest neighbors to return. Defaults to 5

- `m` - the maximum number of links of an item, `2 × m` in the bottom layer. Defaults to 16

- `efConstruction` - the length of the list of nearest items while building. Defaults to 200

- `ef` - the length of the list of nearest items while searching. Defaults to 200

See [How hnsw works]({{ site.baseurl }}{% link docs/user_guide/how_it_works.md %}#how-hnsw-works) for what `m`,
`efConstruction` and `ef` do, and [Tuning]({{ site.baseurl }}{% link docs/user_guide/tuning.md %}) for how to choose
them

- `numReplicas` - the number of additional copies of each partition, see
  [Adding replicas]({{ site.baseurl }}{% link docs/user_guide/speeding_up_queries.md %}#adding-replicas). Defaults to 0

- `partitionCol` and `queryPartitionsCol` - the partition of each item and the partitions to search for each query,
  see [Partitioning by similarity]({{ site.baseurl }}{% link docs/user_guide/partitioning.md %})

- `predictionCol` - the column the nearest neighbors are written to. Defaults to `prediction`

- `queryIdentifierCol` - the column with the identifier of each query, to leave a query out of its own neighbors, see
  [Querying](#querying)

- `initialModelPath` - the path of a saved model to add the items to, see
  [Appending to an existing index](#appending-to-an-existing-index)

### Cosine distance and inner product

The cosine distance of two vectors equals the inner product distance of the same vectors scaled to unit length.
`Normalizer` scales vectors to unit length, so searching normalized vectors by `inner-product` finds the same nearest
items as `cosine`, and can be faster, see
[Searching by inner product instead of cosine]({{ site.baseurl }}{% link docs/user_guide/speeding_up_queries.md %}#searching-by-inner-product-instead-of-cosine).
Normalize the queries with the same `Normalizer`, which a pipeline does automatically. Quantized vectors cannot be searched by `cosine`, and the `inner-product` distance of
`BalancedPartitioner` assumes vectors of unit length, so both need normalized vectors to find the nearest items by
cosine distance.

{% tabs example_9 %}

{% tab example_9 python %}
```python
from pyspark_hnsw.linalg import Normalizer

normalizer = Normalizer(inputCol="features", outputCol="normalizedFeatures")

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

### Releasing the resources of a model

The tasks that serve the index keep running after `fit` returns, so the Spark UI shows running tasks.

![image]({{ site.baseurl }}/assets/images/job_group.png)

Each task keeps its `numThreads` cores and the memory of its index until the model is released by calling `close()`
on it. Models are `AutoCloseable`, so in Python you can use them in a `with` block and in Scala 2.13 with
`scala.util.Using`.

A model that is garbage collected without being closed stops its tasks and logs a warning. A DataFrame returned by
`transform` keeps the tasks of its model running for as long as the DataFrame itself is in use. Do not rely on garbage
collection to release the cores: it can take a long time before the model is collected, if ever.

`partitionSummaries()` on the model shows how many items, how much memory and how much query load each partition has,
see
[Measuring recall and speed]({{ site.baseurl }}{% link docs/user_guide/evaluating_accuracy.md %}#measuring-memory-and-load).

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

The output DataFrame produced by transform includes an additional column, `prediction` by default. It contains an array
of up to `k` structs, each with a `neighbor` and a `distance` field. `neighbor` is the identifier of the matched item,
and `distance` is its distance to the query. Smaller distances mean the item is closer to the query.

When you query the items that are in the index, every item finds itself as its own nearest neighbor. Set
`queryIdentifierCol` to the column holding the identifier of each query to leave the query out of its neighbors. The
column must have the same type as the identifiers in the index.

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

To add items to an index, save its model first, and set `initialModelPath` to the path it was saved to when fitting
a new model. The new model holds the items of the saved model and the new items. The new items must have the same
identifier and vector types as the saved model, and the new model must have the same `numPartitions`. It uses the
distance function of the saved model, and the same partitioning: if the saved model was partitioned by a
`partitionCol`, the new items need one too.

{: .warning }
Indices are limited by executor memory. Each partition grows with the items added to it, so leave enough memory
headroom, or use more partitions from the start.

{% tabs example_6 %}

{% tab example_6 python %}
```python
from pyspark_hnsw.knn import HnswSimilarity

items = spark.table("items")  # must have the same types as the items of the saved model

hnsw = HnswSimilarity(
    identifierCol='id',
    featuresCol='features',
    numPartitions=2,  # must match the number of partitions of the saved model
    numThreads=2,
    initialModelPath=path,  # where the model was saved
)

model = hnsw.fit(items)
```
{% endtab %}

{% tab example_6 scala %}
```scala
import com.github.jelmerk.spark.knn.hnsw.HnswSimilarity

val items = spark.table("items") // must have the same types as the items of the saved model

val hnsw = new HnswSimilarity()
  .setIdentifierCol("id")
  .setFeaturesCol("features")
  .setNumPartitions(2) // must match the number of partitions of the saved model
  .setNumThreads(2)
  .setInitialModelPath(path) // where the model was saved

val model = hnsw.fit(items)
```
{% endtab %}

{% endtabs %}
