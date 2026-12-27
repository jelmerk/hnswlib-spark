---
title: User guide
nav_order: 5
has_children: true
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
