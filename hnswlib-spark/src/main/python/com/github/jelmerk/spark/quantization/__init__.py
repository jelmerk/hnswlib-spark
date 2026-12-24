import sys
import pyspark_hnsw.quantization

sys.modules["com.github.jelmerk.spark.quantization"] = pyspark_hnsw.quantization
