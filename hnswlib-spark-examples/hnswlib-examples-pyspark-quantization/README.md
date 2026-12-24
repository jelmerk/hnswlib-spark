hnswlib-examples-pyspark-quantization
=====================================

## Description

Demonstrates quantization with a Spark ML pipeline that runs on a laptop. It indexes the 400,000
[GloVe](https://nlp.stanford.edu/projects/glove/) word vectors of 100 dimensions twice, once with float vectors and once
quantized to one byte per dimension, and compares their memory and accuracy.

Word vectors are compared by cosine similarity. Cosine similarity of two vectors is the inner product of the same
vectors scaled to unit length, so both pipelines start with a `Normalizer` and search by inner product, which is
cheaper to compute. The quantized pipeline then adds a `ScalarQuantizer`:

```python
pipeline = Pipeline(
    stages=[
        Normalizer(inputCol="features", outputCol="normalized"),
        ScalarQuantizer(inputCol="normalized", outputCol="quantized"),
        HnswSimilarity(identifierCol="word", featuresCol="quantized", distanceFunction="inner-product"),
    ]
)
```

Fitting the pipeline normalizes the vectors, fits the quantizer on them and builds the index from the codes. The
fitted pipeline model sends queries through the same normalizer and quantizer before searching.

The script

1. downloads the GloVe vectors into the `data` folder
2. builds a float index and a quantized index
3. prints the nearest words of a few query words in the quantized index
4. prints the memory per word of both indices
5. compares both indices with exact cosine search by `BruteForceSimilarity` and prints their recall@10

## Setting up the project

Make sure you have the following

- Java 17
- [uv](https://docs.astral.sh/uv/)

Until quantization is released, build the hnswlib-spark jar for Spark 3.5 from the root of this repository

    sbt uberJar/assembly

## Running the example

    uv run quantization.py --jar ../../hnswlib-spark/target/scala-2.12/hnswlib-spark-uberjar_3_5-assembly-*.jar

| option         | default                 | description                                    |
|----------------|-------------------------|------------------------------------------------|
| `--jar`        |                         | hnswlib-spark assembly jar for Spark 3.5       |
| `--data-dir`   | `data`                  | folder the word vectors are downloaded to      |
| `--partitions` | `2`                     | number of index partitions                     |
| `--threads`    | half the cores minus 1  | threads per index partition                    |
| `--queries`    | `1000`                  | approximate number of words recall is measured |

On an Apple M3 Pro the output is

```
Read 400000 words
Built the float index in 74 s
Built the quantized index in 49 s
Nearest words in the quantized index
  king       prince, queen, son, brother, monarch, throne, kingdom, father, emperor
  computer   computers, software, technology, pc, hardware, internet, electronic, desktop, systems
  coffee     tea, drinks, beer, cocoa, wine, drink, corn, sugar, bread
  piano      violin, cello, guitar, flute, concerto, saxophone, clarinet, orchestral, harpsichord
Memory per word: 748 B float, 476 B quantized, 1.6 times smaller
Recall@10 against exact cosine search, 944 queries: 0.988 float, 0.964 quantized
```

The links between the words in the graph take the same memory in both indices, so the saving grows with the number of
dimensions. For embeddings of 768 dimensions the quantized index is about 3 times smaller.
