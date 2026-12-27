import sys
import pyspark_hnsw.partitioning

sys.modules["com.github.jelmerk.spark.partitioning"] = pyspark_hnsw.partitioning
