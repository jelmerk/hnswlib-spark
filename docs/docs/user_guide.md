---
title: User guide
nav_order: 5
has_children: true
---

# User guide

## Introduction

Nearest neighbor search finds the items closest to a query, for example the products most similar to one a customer
looked at, or the documents closest to a question. Items and queries are represented as vectors, and closeness is
measured with a distance function. Finding the exact nearest neighbors means comparing a query with every item, which
becomes too slow as the number of items grows.

Approximate nearest neighbor search gives up a little accuracy for much faster queries. Hnswlib Spark uses hnsw, one of
the most accurate and fastest approximate methods. An hnsw index is a graph that has to be held in memory, so a large
index does not fit on a single machine. Hnswlib Spark splits the items into partitions, builds a separate index for
each partition on the executors of a Spark cluster, and merges the results of the partitions into the nearest
neighbors of each query.
