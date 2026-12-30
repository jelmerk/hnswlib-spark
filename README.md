[![Build Status](https://github.com/jelmerk/hnswlib-spark/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/jelmerk/hnswlib-spark/actions/workflows/ci.yml) [![Scala Steward badge](https://img.shields.io/badge/Scala_Steward-helping-blue.svg?style=flat&logo=data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAA4AAAAQCAMAAAARSr4IAAAAVFBMVEUAAACHjojlOy5NWlrKzcYRKjGFjIbp293YycuLa3pYY2LSqql4f3pCUFTgSjNodYRmcXUsPD/NTTbjRS+2jomhgnzNc223cGvZS0HaSD0XLjbaSjElhIr+AAAAAXRSTlMAQObYZgAAAHlJREFUCNdNyosOwyAIhWHAQS1Vt7a77/3fcxxdmv0xwmckutAR1nkm4ggbyEcg/wWmlGLDAA3oL50xi6fk5ffZ3E2E3QfZDCcCN2YtbEWZt+Drc6u6rlqv7Uk0LdKqqr5rk2UCRXOk0vmQKGfc94nOJyQjouF9H/wCc9gECEYfONoAAAAASUVORK5CYII=)](https://scala-steward.org)

Hnswlib spark
=============

**Find the nearest neighbors of millions of vectors on the Spark cluster you already have.**

Hnswlib Spark builds [HNSW](https://arxiv.org/abs/1603.09320) indices on your Spark executors and queries them from
ordinary Spark ML pipelines, in Python or Scala. Find similar items, deduplicate records, power recommendations or
classify by nearest neighbors over a whole table, without exporting embeddings to a separate vector database.

## Why Hnswlib Spark

- **No extra infrastructure.** The index lives in the memory of your executors and is queried with `transform`, so a
  nearest neighbor search is just another step in a batch job.
- **Scales past one machine.** An index is split into partitions, each built in parallel on its own executor. Add
  replicas to answer more queries at the same time.
- **Fast as well as large.** The [balanced partitioner](https://www.hnswlib-spark.org/docs/user_guide/partitioning.html)
  places similar items in the same partition, so a query searches only the few partitions that can hold its neighbors.
- **Fits in less memory.** [Scalar quantization and PCA](https://www.hnswlib-spark.org/docs/user_guide/reducing_memory.html)
  cut the memory per item of 1536-dimensional OpenAI embeddings from 6.4 KB to 1.1 KB, at 0.96 recall.
- **Measurable accuracy.** An exact brute-force search and `KnnSimilarityEvaluator` tell you the recall of your index
  before you tune it.
- **Familiar API.** Estimators, models and transformers that fit into `Pipeline`s, save and load like any Spark ML
  model, and accept `Array[Float]`, `Array[Double]` or Spark ML vectors with cosine, euclidean, inner product and more
  distance functions.

## Quick start

```bash
pip install hnswlib-spark
```

```python
from pyspark.sql import SparkSession
from pyspark_hnsw.knn import HnswSimilarity

spark = SparkSession.builder \
    .config("spark.jars.packages", "com.github.jelmerk:hnswlib-spark_3_5_2.12:2.2.0") \
    .getOrCreate()

items = spark.table("items")  # columns: id, features

hnsw = HnswSimilarity(
    identifierCol="id",
    featuresCol="features",
    distanceFunction="cosine",
    numPartitions=2,
    numThreads=4,
    k=10,
)

with hnsw.fit(items) as model:
    model.transform(items).write.saveAsTable("neighbors")
```

Hnswlib Spark supports Spark 3.4 to 4.3. For older Spark versions use the
[1.x.x](https://github.com/jelmerk/hnswlib-spark/tree/v1) release.

## 🚀 Learn more

📖 **[Documentation](https://www.hnswlib-spark.org/)** – Installation, a user guide and tuning advice.  
🛠️ **[Examples](https://github.com/jelmerk/hnswlib-spark/tree/master/hnswlib-spark-examples)** – Databricks, EMR,
Jupyter, quantization and classification examples.
