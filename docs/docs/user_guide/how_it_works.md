---
title: How it works
parent: User guide
nav_order: 1
---

# How it works

This page explains how hnsw finds nearest neighbors, and how Hnswlib Spark builds and queries an index that is
spread over a Spark cluster.

## How hnsw works

[hnsw](https://arxiv.org/abs/1603.09320), short for hierarchical navigable small world, links every item to items near
it in a graph, and finds the neighbors of a query by following links towards it. A search compares the query with only a
small part of the items, and usually, but not always, finds the true nearest neighbors.

### Layers

The graph has layers. The bottom layer holds every item, and each layer above holds about one in `m` of the items of
the layer below, chosen at random. The upper layers therefore hold few items that lie far apart, and their links span
long distances. The bottom layer links each item to items close to it.

A search starts at a fixed entry point in the top layer. In each layer it moves to whichever linked item is closest to
the query, until no linked item is closer, and then continues from that item in the layer below. The upper layers
quickly bring the search close to the query, and the bottom layer finds the nearest items there.

<figure class="figure">
{% include figures/indexing/layers.svg %}
<figcaption>A search in a graph of three layers. In each layer the search follows links to items closer to the query,
then drops to the layer below. It ends at the item nearest to the query.</figcaption>
</figure>

### Searching the bottom layer

Always moving to the closest linked item can end at an item that is closer to the query than all its links but is not
the nearest item. In the bottom layer the search therefore keeps a list of the `ef` nearest items it has found. It keeps
comparing the query with the links of the items on the list, until none of them is nearer than the farthest item on
the list, and then returns the `k` nearest items of the list. The list holds at least `k` items, even when `ef` is
smaller.

<figure class="figure">
{% include figures/indexing/bottom_layer_search.svg %}
<figcaption>The bottom layer searched with <code>ef</code> = 5 for the <code>k</code> = 3 nearest items. From where the
layers above left it, the search compares 20 of the 48 items with the query and finds the 3 nearest.</figcaption>
</figure>

### Building the graph

Items are added to the graph one at a time, and each gets a randomly chosen top layer. In each layer from there down,
a search with a list of `efConstruction` items instead of `ef` finds the items nearest to the new item, and the new
item is linked to at most `m` of them, `2 × m` in the bottom layer. Links go both ways. When an item gets more links
than it may have, it keeps those that point in different directions, so a search can leave it in every direction.

Three parameters control the trade-off between accuracy, speed and memory:

- `m` - more links per item find more of the true nearest neighbors, especially for vectors with many dimensions, but
  take more memory and make building and searching slower
- `efConstruction` - a longer list while building gives a better graph, but makes building slower
- `ef` - a longer list while searching finds more of the true nearest neighbors, but makes searching slower

How to choose them is explained in [Tuning]({{ site.baseurl }}{% link docs/user_guide/tuning.md %}).

## How the index is distributed

The items are split into `numPartitions` partitions, and each partition gets its own index, built and served on an
executor of the cluster.

### Building

`fit` shuffles the items into the partitions, by default by their identifier. Each partition is built by one Spark task.
A Spark task normally uses one core, but hnsw can add items to an index from several threads at once, so each task
reserves `numThreads` cores with
[stage-level scheduling](https://spark.apache.org/docs/latest/configuration.html#stage-level-scheduling-overview) and
builds its index with that many threads. A few large partitions, each built with many threads, are generally better than
many small ones, see
[Speeding up queries]({{ site.baseurl }}{% link docs/user_guide/speeding_up_queries.md %}#use-few-large-partitions).

When its index is built, each task starts an index server, a gRPC service on its executor, and registers the address of
the server with the driver. The task then keeps running to answer searches. `fit` returns once every partition has
registered.

<figure class="figure">
{% include figures/indexing/building.svg %}
<figcaption>Building an index of three partitions. The items are shuffled into one task per partition. Each task builds
the hnsw index of its partition on <code>numThreads</code> cores, starts an index server and registers its address
with the driver.</figcaption>
</figure>

### Querying

`transform` runs as an ordinary Spark job over the queries. Each of its tasks sends its queries in batches of 1,000 to
one replica of every partition, chosen at random for every batch. Each index server searches its partition with
`numThreads` threads and answers with the `k` nearest items of every query, and the task merges the answers into the
`k` nearest items overall.

<figure class="figure">
{% include figures/indexing/querying.svg %}
<figcaption>A query task sends a batch of queries to one replica of every partition, chosen at random, and merges the
<code>k</code> nearest items each partition returns into the <code>k</code> nearest overall.</figcaption>
</figure>

Every query is searched in every partition, so the work per query grows with the number of partitions.
[Replicas]({{ site.baseurl }}{% link docs/user_guide/speeding_up_queries.md %}#adding-replicas) add copies of each
partition to answer more queries at once, and
[partitioning by similarity]({{ site.baseurl }}{% link docs/user_guide/partitioning.md %}) sends each query to only the
few partitions that hold its neighbors.