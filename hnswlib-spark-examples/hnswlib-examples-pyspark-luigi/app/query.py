import argparse

from pyspark_hnsw.knn import HnswSimilarityModel
from pyspark.sql import SparkSession


def main(spark: SparkSession):
    parser = argparse.ArgumentParser(description='Query index')
    parser.add_argument('--input', type=str)
    parser.add_argument('--model', type=str)
    parser.add_argument('--output', type=str)
    parser.add_argument('--k', type=int)

    args = parser.parse_args()

    with HnswSimilarityModel.read().load(args.model) as model:
        model.setK(args.k)

        query_items = spark.read.parquet(args.input)

        results = model.transform(query_items)

        results.write.mode('overwrite').json(args.output)


if __name__ == '__main__':
    main(SparkSession.builder.getOrCreate())
