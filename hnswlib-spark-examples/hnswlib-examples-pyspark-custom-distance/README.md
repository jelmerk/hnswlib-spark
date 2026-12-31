hnswlib-examples-pyspark-custom-distance
========================================

## Description

Demonstrates a distance function written in Scala and used from PySpark. It finds similar movies in the
[MovieLens 32M](https://grouplens.org/datasets/movielens/) dataset of 32 million ratings by 200,000 users, by the users
who liked them.

Each movie is a sparse vector with a 1 for every user who rated it 4 stars or more. Two movies are similar when many of
the users who liked either of them liked both. That is the Jaccard distance, which is not one of the built-in distance
functions. The [jaccard-distance](jaccard-distance) folder holds it as a small Scala library:

```scala
class JaccardDistance extends ((Vector, Vector) => Double) with Serializable {
  override def apply(u: Vector, v: Vector): Double = ...
}
```

A distance function is a class with a public constructor without arguments that extends a function of two vectors to
their distance. The vectors are `Array[Float]`, `Array[Double]` or Spark ML `Vector`, the same type as the features
column, and the distance is a `Float` for `Array[Float]` and a `Double` otherwise.

The Python script adds the library to `spark.jars.packages` next to hnswlib-spark, which puts it on the classpath of the
driver and the executors, and passes the class name as the distance function:

```python
spark = (
    SparkSession.builder
    .config("spark.jars.packages", "com.github.jelmerk:hnswlib-spark_3_5_2.12:2.2.0,"
                                   "com.github.jelmerk:hnswlib-examples-jaccard-distance_2.12:0.1.0")
    .getOrCreate()
)

hnsw = HnswSimilarity(
    identifierCol="movieId",
    featuresCol="features",
    distanceFunction="com.github.jelmerk.examples.jaccard.JaccardDistance",
)
```

The script

1. downloads the ratings into the `data` folder
2. turns the movies liked by at least 20 users into vectors of the users who liked them
3. builds an index by the Jaccard distance
4. prints the most similar movies of a few movies
5. compares the index with exact search by `BruteForceSimilarity` and prints its recall@10

## Setting up the project

Make sure you have the following

- Java 17
- [sbt](https://www.scala-sbt.org/download/)
- [uv](https://docs.astral.sh/uv/)

## Publishing the distance function

Spark finds packages in the local Maven repository in `~/.m2/repository`. To publish the library there, for Scala 2.12
and 2.13, run

    cd jaccard-distance
    sbt +publishM2

PySpark 3.5 uses Scala 2.12 and PySpark 4 uses Scala 2.13. Pick the artifact with the matching suffix.

To publish it to Maven Central, set the `organization` in `build.sbt` to a namespace you own and run

    sbt +publishSigned sonatypeBundleRelease

with your Sonatype credentials and PGP key configured, see
[sbt-sonatype](https://github.com/xerial/sbt-sonatype). Any other Maven repository works too. Add it to
`spark.jars.repositories`.

## Running the example

    uv run similar_movies.py

| option         | default                | description                                        |
|----------------|------------------------|----------------------------------------------------|
| `--data-dir`   | `data`                 | folder the ratings are downloaded to               |
| `--dataset`    | `ml-32m`               | MovieLens dataset, for example `ml-latest-small`   |
| `--min-likes`  | `20`                   | number of users that must like a movie to index it |
| `--partitions` | `2`                    | number of index partitions                         |
| `--threads`    | half the cores minus 1 | threads per index partition                        |
| `--queries`    | `1000`                 | approximate number of movies recall is measured    |

On an Apple M3 Pro the output is

```
Read 14407 movies liked by at least 20 users
Built the index in 21 s
Most similar movies
  Toy Story (1995)     Toy Story 2 (1999), Star Wars: Episode IV - A New Hope (1977), Back to the Future (1985), Lion King, The (1994), Star Wars: Episode VI - Return of the Jedi (1983)
  Matrix, The (1999)   Fight Club (1999), Lord of the Rings: The Fellowship of the Ring, The (2001), Star Wars: Episode V - The Empire Strikes Back (1980), Lord of the Rings: The Return of the King, The (2003), Lord of the Rings: The Two Towers, The (2002)
  Notting Hill (1999)  You've Got Mail (1998), Bridget Jones's Diary (2001), My Best Friend's Wedding (1997), Pretty Woman (1990), Love Actually (2003)
  Shining, The (1980)  Clockwork Orange, A (1971), Full Metal Jacket (1987), Reservoir Dogs (1992), Alien (1979), Psycho (1960)
Recall@10 against exact search, 986 queries: 0.999
```

MovieLens may not be used for commercial purposes without permission from GroupLens, see its [license](https://files.grouplens.org/datasets/movielens/ml-32m-README.html).
