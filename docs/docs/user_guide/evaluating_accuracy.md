---
title: Measuring recall and speed
parent: Tuning
grand_parent: User guide
nav_order: 1
---

# Measuring recall and speed

Measure recall, memory and query load before you tune an index, and again after every change.

## Measuring recall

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

## Measuring memory and load

`partitionSummaries()` on the model returns a DataFrame with a row for each partition: the number of items in it
(`size`), the approximate heap memory its index uses in bytes (`ramBytesUsed`), the number of searches its replicas
answered since the model was created (`numSearches`), the time they spent on them in milliseconds (`searchMillis`),
and the hosts serving its replicas. `numSearches` and `searchMillis` add up all replicas of the partition.

Queries finish when the busiest replica has answered its searches. Each batch of queries goes to a random replica of
every partition, so `searchMillis` divided by the number of hosts is the load on each replica of a partition. The
partition with the highest load per replica compared to the average shows how much query throughput uneven load costs,
and which partitions are hot.
