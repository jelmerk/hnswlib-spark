# Design: Balanced locality-preserving partitioner

Status: draft
Date: 2026-12-19

## 1. Summary

hnswlib-spark shards a vector collection over `numPartitions` independent HNSW indices. Queries can be restricted to a
subset of shards, but the library ships no way to decide which items go into which shard or which shards a query
should visit. Without that, every query has to visit every shard, and query cost grows linearly with the number of
shards.

This document proposes a `BalancedPartitioner`. It is a Spark ML estimator that learns an assignment of items to
shards with two properties:

- **Balance.** Every shard holds at most `(1 + δ) · N / P` items, where N is the number of items, P the number of
  shards and δ a small tolerance.
- **Locality.** Items that are close to each other end up in the same shard, so a query finds most of its true
  nearest neighbours in a small number of shards.

The fitted model writes a shard id onto every item and a list of shards to search onto every query. It combines
fine-grained clustering, balanced graph partitioning of the cluster affinity graph, optional item-level refinement on a
kNN graph with restreaming LDG (ReLDG), boundary replication and adaptive query routing. Each step is based on recent work on partitioned approximate nearest neighbour search (section 11), and
the steps are chosen so they scale to billions of vectors on Spark.

## 2. Background: partitioning in hnswlib-spark today

### Indexing

`KnnAlgorithm.partitionIndexDataset` (`KnnAlgorithm.scala`) decides which shard each item goes to:

- If `partitionCol` is set, it must be an `int` column. Rows are routed by `PartitionIdPartitioner`, which sends a row
  with value `k` to shard `k`.
- Otherwise rows are distributed by a hash of the identifier, so shards are balanced but have no locality.

Each Spark partition then builds one HNSW index, and that index is served over gRPC.

### Querying

`IndexClient.search` (`IndexClientFactory.scala`) decides which shards a query visits:

- If `queryPartitionsCol` is set, it must be an `array<int>` column. Each query is sent only to the shards it lists.
- Otherwise every query is sent to every shard.

`ResultsIterator` collects one response per shard visited and merges them with `topK`.

### Constraints the design must respect

- **One index per shard, held in executor memory.** The largest shard determines the memory each executor needs and
  how long the slowest index build takes. Balance is therefore a hard requirement.
- **The number of shards is fixed when the index is fitted** and has to match any `initialModelPath`.
- **Merging does not remove duplicate identifiers.** If the same item were stored in two shards, `topK` could return
  it twice.

## 3. Goals and non-goals

### Goals

1. **High routing recall at a low probe fraction.** Routing recall is the fraction of a query's true k nearest
   neighbours that live in the shards the query visits. We want high routing recall while visiting a small fraction
   of the shards.
2. **Shard sizes within `(1 + δ) · N / P`.** The default δ is 0.05.
3. **Fitting scales to 10⁹ items of dimensionality ≤ 1024.** Fitting takes a small, constant number of passes over the
   data and never collects the full dataset on the driver.
4. **Routing a query costs much less than searching one shard.** The target is under 1 ms per query on a single core.
5. **First-class Scala and Python APIs** that follow the existing estimator/model pattern, with persistence.

### Non-goals

- Changing how individual HNSW indices are built or searched.
- Supporting every distance function. Version 1 supports `euclidean`, `cosine` and `inner-product` (section 5.8).
- Rebalancing live, serving indices online.

## 4. Metrics

| Metric | Definition |
|---|---|
| Routing recall@k(p) | Mean over queries of \|true kNN ∩ items in the probed shards\| / k, when probing p shards |
| End-to-end recall@k(p) | Recall@k of `HnswSimilarityModel` with routing, measured against `BruteForceSimilarity` |
| Probe fraction | Mean number of shards probed per query, divided by P |
| Imbalance | max shard size / (N / P), where replicated copies count towards shard size |
| Replication factor | (items stored across all shards) / N |
| Fit cost | Wall-clock time and passes over the data |
| Routing cost | Time to compute the shard list for one query |

The headline result is the curve of routing recall@10 against probe fraction, compared at equal imbalance.

## 5. Algorithm

The core idea is to separate **locality**, which comes from fine-grained clustering, from **balance**, which comes
from packing those fine clusters into shards. Packing is a balanced graph partitioning problem on a graph small enough
to solve on the driver.

```
          sample                 full pass               driver                driver
items ──► [5.1 fine k-means] ──► [5.2 assign + stats] ──► [5.3 split] ──► [5.4 balanced graph packing]
                                                                                  │
                                       [5.5 item-level ReLDG refinement, optional] ◄─┘
                                                          │
                                       [5.6 boundary replication, optional] ◄─┘
queries ─────────────────────────────────────────────► [5.7 routing]
```

### 5.1 Fine clustering

- Draw a uniform sample of `sampleFraction · N` items. The default sample size targets about 100 vectors per fine
  cluster, with a floor of 10⁵ items.
- Run k-means with `F = numFineClusters` centroids, default `64 · P`.
  - Up to `twoLevelThreshold` clusters (default 1,024), use Spark MLlib's k-means, with k-means|| initialisation
    (Bahmani et al.).
  - Above it, cluster in two levels. First, MLlib k-means computes about √F coarse clusters. Then each coarse cluster
    gets a share of the F fine clusters proportional to its size, and its members are clustered in memory, one task
    per coarse cluster, with k-means++ initialisation and Lloyd iterations. At most 200 members per fine cluster are
    kept.

Because the sample grows with F, flat k-means costs about `100 · F² · d` per iteration, which is quadratic in F. Two
levels cut that by about √F. On 200k points with 2,048 clusters, two levels took 3.1 s against 26.3 s for flat
k-means, with a k-means cost within 1%.

F is much larger than P. A fine cluster is therefore small and tight, and each shard is a union of many fine clusters.
This lets a shard follow non-convex dense regions of the data, which a single k-means centroid per shard cannot do.

The default of 64 clusters per shard is provisional. Pyramid (Deng et al. 2019) uses about 1,000 per shard. The
evaluation (section 9) varies clusters per shard from 16 to 1,024, and the default follows from the results.

### 5.2 Assignment and statistics

One pass over all N items, with the fine centroids broadcast to the executors:

- For each item, find its two nearest centroids, `c₁` and `c₂`.
  - Search an index over the centroids. Up to `centroidIndexThreshold` clusters (default 4,096) it is a brute force
    index, above it an HNSW index (m = 16, efConstruction = 200, ef = 128). Both have the same interface, so the rest
    of the code doesn't depend on which one is used.
  - The driver builds the index once and broadcasts it, and the model saves the same index. Every executor and every
    later use of the model therefore searches the same index, so items and queries are assigned consistently.
  - The index serializes itself with both Java serialization and Kryo, so broadcasting it doesn't depend on Spark's
    serializer settings or on `HnswLibKryoRegistrator`. Executors keep only the deserialized index, not its bytes.
- Aggregate the following back to the driver:
  - `count[c]`: the exact number of items whose nearest centroid is c.
  - `A[c₁][c₂]`: the number of items whose nearest centroid is c₁ and second nearest is c₂. This matrix is sparse, with
    at most N non-zero entries, and in practice far fewer.
  - `radius[c]`: a running quantile sketch of `d(x, c)`, used by adaptive routing.

`A` is the key signal. An item whose two nearest centroids are c₁ and c₂ lies near the boundary between those two
clusters, so its nearest neighbours are likely spread over both. If c₁ and c₂ end up in different shards, queries near
that item have to visit both shards. The symmetrised weight `w(c₁, c₂) = A[c₁][c₂] + A[c₂][c₁]` is therefore an
estimate of how much recall is lost by separating the two clusters.

### 5.3 Splitting oversized clusters

k-means produces skewed cluster sizes on real data. Packing can only be as balanced as its largest unit, so any fine
cluster whose estimated size exceeds `N / (γ · P)` is split. This happens on the sample, before the full pass in 5.2:

- The default γ is 8.
- Cluster sizes are estimated from the sample. The sample is uniform, so an oversized cluster has many sample members
  and its estimate is accurate.
- Up to 2,000 sample members of each oversized cluster are collected on the driver. Recursive 2-means on them splits
  the cluster until every part is estimated to be within the bound.
- Any cluster that still ends up too large in the full pass is handled by the rebalancing step of 5.4.

### 5.4 Balanced graph packing

The packing problem is defined on the following graph:

- **Nodes:** fine clusters, weighted by `count[c]`.
- **Edges:** pairs of clusters with weight `w(c₁, c₂)`.

The goal is to find a map `π: cluster → shard` that minimises the total weight of edges crossing between shards, the
edge cut, subject to:

```
Σ_{c : π(c) = p} count[c] ≤ (1 + δ) · N / P   for every shard p
```

This is the balanced graph partitioning problem, which is NP-hard. Standard multilevel heuristics solve it well at this
size: F is between 10⁴ and 10⁶ nodes, and the graph is sparse.

Gottesbüren et al. (2024) show that balanced partitioning of a kNN graph of the items gives clearly better routing
recall than balanced k-means at equal probe count. Building and partitioning such a graph over 10⁹ items is too
expensive here. The cluster-affinity graph is a much smaller graph that keeps the same objective: it approximates the
items' kNN graph with clusters collapsed into nodes.

Pyramid (Deng et al. 2019) packs clusters into shards in the same way, with these differences:

- **Edges.** Pyramid uses the bottom layer of an HNSW graph built over the centroids, so an edge means two centroids
  are close. Here an edge is weighted by how many items lie on the boundary between two clusters.
- **Balance.** Pyramid weights centroids by sample counts. Here the weights are exact counts from a full pass, and
  oversized clusters are split.
- **Partitioner.** Pyramid uses KaFFPa (Sanders & Schulz). Here the partitioner is pure Scala on the driver.

Pyramid's edges need no full pass over the data, so the evaluation compares both edge sources (section 9). In
Pyramid's experiments, partitioning took more than half of the total build time on 500M items. That is why packing is
kept on a small graph on the driver, and item-level refinement (5.5) is opt-in.

The partitioner runs on the driver, in pure Scala with no native dependencies:

1. **Initial partition by recursive weighted bisection,** followed by a rebalancing step that moves clusters out of
   shards above capacity, choosing the moves that add the least edge cut.
   - Project the cluster centroids onto their first principal component, weighting each centroid by its count.
   - Split the clusters at the weighted quantile `P_left / P`, where `P_left = ⌊P / 2⌋` and `P_right = P - P_left`.
     This way P does not need to be a power of two.
   - Recurse on each side.

   This gives a balanced, spatially coherent starting point, similar to a PCA tree. Splitting at cluster boundaries
   leaves small imbalances that accumulate over the levels, which the rebalancing step removes.
2. **Refinement with balance-constrained local moves.** Two refiners are implemented and compared in the evaluation
   (section 9), selected with `packingRefinement` (`none` skips refinement):
   - `fm`: Fiduccia–Mattheyses passes. Repeatedly move the boundary cluster with the largest gain (the reduction in
     edge cut) to an adjacent shard, but only if both shards stay within capacity.
   - `reldg`: restreaming LDG (Nishimura & Ugander 2013) on the cluster graph. Every pass streams over the clusters
     in the same random order into empty shards, placing each cluster c in the shard p that maximises

     ```
     w(c, p) · (1 − load(p) / C)
     ```

     where `w(c, p)` is the total edge weight from c to clusters in p, `load(p)` is the item count placed in p so far
     in this pass and `C = (1 + δ) · N / P` is the capacity. Clusters not yet streamed in the pass count in the shard
     the previous pass gave them. Clusters that would push a shard over C are not placed there. Starting every pass
     from empty shards matters: with full shards and a tight capacity, the shard a cluster was just taken out of is
     always the emptiest and wins.

   `fm` stops when a pass improves the cut by less than 0.1%. `reldg` stops when a pass changes no assignment, and
   keeps the assignment with the lowest cut within capacity.

   Shards also have a lower limit of `(1 − δ) · N / P`. FM never takes a shard below it, and the rebalancing step,
   which runs again after refinement, moves clusters into shards below it with the least added cut. Without the lower
   limit, FM filled some shards up to the capacity and let others shrink: on 10M Deep1B vectors with 16 shards the
   smallest shard held 0.64 times the average. ReLDG discounts placements by how full a shard is and spread the load
   more evenly (smallest 0.90 times the average on 200k Deep1B vectors, against 0.71 for FM) at the same recall, so
   it is the default.
3. Optionally, use a multilevel scheme for F > 10⁵:
   - coarsen by heavy-edge matching;
   - partition the coarsest graph;
   - project the partition back to the finer levels, refining at each one.

   This is added only if benchmarks show refinement alone falls short.

Because the counts are exact, the resulting imbalance is bounded by the size of the largest fine cluster, which is at
most `1 / γ` of a shard.

### 5.5 Item-level refinement with ReLDG (optional)

The cluster affinity graph only approximates the kNN graph of the items: every item in a fine cluster has to go to the
same shard, even when the cluster straddles a boundary. Item-level refinement removes that restriction by partitioning
a kNN graph of the items directly, which is the objective Gottesbüren et al. (2024) found to work best. ReLDG makes this
feasible on Spark, because each restreaming pass only needs the assignments from the previous pass and maps onto one
shuffle.

It is enabled with `itemRefinementPasses > 0` and is worth its cost when an index is queried far more often than it is
rebuilt.

**Building the graph.**

- Build a temporary `HnswSimilarity` index over the items, hash-partitioned, and run a self-join with `k = graphK`
  (default 10) and `excludeSelf`.
- Add reverse edges and drop duplicates, so the graph is undirected with at most `2 · graphK · N` edges.
- Exact neighbours aren't needed. A low `ef` is enough, because the graph only guides placement.

**Initial assignment.** Each item starts in the shard of its fine cluster from 5.4. Restreaming converges to a much
better cut from a good starting point than from a random or hash assignment.

**One pass.** Let `S_p` be the items in shard p after the previous pass and `C = (1 + δ) · N / P`.

1. Join the edges with the previous assignments to get, for each item v and shard p, the neighbour count
   `n(v, p) = |N(v) ∩ S_p|`.
2. For each item, compute the LDG score `n(v, p) · (1 − |S_p| / C)` for every shard its neighbours are in, and propose
   a move to the best shard if it beats the current one. Ties keep the current shard.
3. Apply moves subject to balance (below), then aggregate the new shard sizes on the driver and broadcast them for the
   next pass.

**Balance with stale sizes.** Within a pass every item decides in parallel against the previous pass's sizes, so many
items can choose the same shard at once and push it over capacity. Two mechanisms prevent this:

- **Move probability.** Each proposed move is applied only with probability `moveProbability` (default 0.3), which
  damps oscillation between passes.
- **Inbound quotas.** The driver gives each shard a quota of `C − |S_p|` incoming items for the pass. Proposed moves
  into a shard are ranked by gain and only the top quota are accepted. Outgoing moves only free space, so no shard
  exceeds C at the end of a pass.

**Stopping.** Stop after `itemRefinementPasses` passes (default 10), or earlier when fewer than 0.1% of items move in a
pass.

**Effect on the model.** After refinement a shard is no longer a union of whole fine clusters. The model stores, for
each fine cluster c, its split across shards `share[c][p]`: the fraction of c's items (including copies) stored in p.
This sparse matrix is used by routing (5.7) and to place items added later (section 8). Without item-level refinement,
`share[c]` puts all of its weight on one shard.

### 5.6 Boundary replication (optional)

Copying items near shard boundaries into a second shard raises routing recall, at the cost of more memory. SPANN (Chen
et al. 2021) does this with a closure rule. SOAR (Sun et al. 2023) improves the choice of where to put the copy.

**Rule for copying an item.** An item x is copied into a secondary shard `p₂ ≠ π(c₁)` when:

```
d(x, c₂) ≤ (1 + ε) · d(x, c₁)
```

**Choosing c₂ the SOAR way.** Let r = x − c₁ be the item's residual. c₂ is chosen to minimise:

```
‖x − c‖² + λ · ⟨r, x − c⟩² / ‖r‖²
```

The second term penalises a secondary centroid whose residual is parallel to the primary residual. Copies chosen this
way recover the neighbours that the primary assignment misses, rather than duplicating its errors. Setting λ = 0 gives
SPANN's rule.

**Respecting the budget.**

- ε is calibrated on the sample so the total number of copies meets `replicationFactor`.
- Copies count towards shard capacity. Packing (5.4) uses the expected per-cluster load including copies, which is
  estimated from the sample.
- A final capacity check drops the copies with the largest ratio `d(x, c₂) / d(x, c₁)` from any shard that would
  otherwise overflow.

**With item-level refinement.** When the kNN graph from 5.5 is available, it gives a more direct rule: copy x into the
shard, other than its own, that holds the largest share of x's neighbours, if that share is at least `copyThreshold`.
Copies are ranked by that share against the budget and capacity in the same way.

### 5.7 Query routing

Routing goes through the fine clusters, not one centroid per shard:

1. Find the query's nearest fine centroids, with the same exact search or centroid index as in 5.2. With the index,
   ask for the 64 nearest first and four times as many each time the nearest ones don't settle the selection, for
   example because `fixed` hasn't found `numProbe` shards yet. On clustered centroids, with 32,768 clusters, 512 shards
   and d = 128, the index gave the same shards as exact search for every query, at 0.21 ms instead of about 4 ms.
2. Score each shard:
   - Without item-level refinement, each cluster belongs to exactly one shard. A shard's score is the minimum distance
     from the query to any of its centroids in that set.
   - With item-level refinement, clusters are split over shards. Each cluster c in the set gets a weight that decays
     with its distance to the query, and a shard's mass is `Σ_c weight(c) · share[c][p]`. Shards are ranked by mass,
     and the `adaptive` threshold is applied to the mass relative to the best shard.
3. Select shards according to `probeStrategy`:
   - `fixed`: the `numProbe` best-scoring shards.
   - `adaptive` (SPANN-style query-aware pruning): every shard with `score ≤ (1 + probeEpsilon) · best score`, keeping
     at least `minProbe` and at most `maxProbe` shards. Easy queries, deep inside one shard, visit one shard. Queries
     on a boundary visit several.
   - `coverage`: estimate the share of the query's neighbourhood that falls in each shard from the per-cluster
     distance distributions (`radius[c]`) and counts. Add shards in score order until the estimated coverage reaches
     `targetCoverage`.

The shard list is written as `array<int>` to `queryPartitionsCol`, which `HnswSimilarityModel` already consumes.

### 5.8 Distance functions

| Distance function | Treatment |
|---|---|
| `euclidean` | Standard k-means |
| `cosine` | Spherical k-means: vectors and centroids are normalised to unit length |
| `inner-product` | If vectors are unit length, as for cosine. Otherwise apply the MIPS-to-Euclidean transform (append `√(M² − ‖x‖²)`, Bachrach et al. 2014) for clustering and routing only. The stored vectors are unchanged. |
| others | Rejected in version 1 with a clear error. Centroids have no meaningful interpretation for Canberra, Bray–Curtis and similar functions. |

Sparse vectors are supported for assignment. Centroids are always dense.

### 5.9 Complexity

Let N be the number of items, d the dimensionality, F the number of fine clusters, P the number of shards, s the
sample size and I the number of k-means iterations.

| Step | Cost |
|---|---|
| Fine k-means | O(I · s · F · d) flat. In two levels about O(I · s · √F · d), distributed. |
| Assignment | One pass. O(N · d · log F) with the centroid index. |
| Splitting | Usually 1–2 filtered passes over a small subset |
| Packing | O(E · passes) on the driver, where E is the number of non-zero entries in A. Seconds for F ≤ 10⁶. |
| Item output | One map pass plus the existing shuffle in `fit` |
| kNN graph (5.5, optional) | About one index build plus a self-join of all N items at `k = graphK` |
| ReLDG passes (5.5, optional) | One shuffle of up to `2 · graphK · N` edges per pass |

For example, with N = 10⁹, d = 768, P = 512, F = 32,768 and a sample of 3 · 10⁶ items, fitting without item-level
refinement takes about 3 passes over the data plus sample work. Item-level refinement adds the graph build, which costs
about as much as building the index itself, plus 5–10 shuffles of the edge list. The edges hold only identifiers, so
each shuffle is much smaller than a shuffle of the vectors.

## 6. API

### 6.1 Scala

The new package is `com.github.jelmerk.spark.partitioning`:

```scala
val partitioner = new BalancedPartitioner()
  .setFeaturesCol("features")
  .setDistanceFunction("cosine")
  .setNumPartitions(64)
  .setNumFineClusters(4096)
  .setSampleFraction(0.02)
  .setBalanceTolerance(0.05)
  .setReplicationFactor(1.0)
  .setPartitionCol("partition")
  .setQueryPartitionsCol("partitions")
  .setProbeStrategy("adaptive")
  .setNumProbe(4)
  .setProbeEpsilon(0.1)

val partitionerModel = partitioner.fit(items)

val hnswModel = new HnswSimilarity()
  .setIdentifierCol("id")
  .setFeaturesCol("features")
  .setNumPartitions(64)
  .setPartitionCol("partition")
  .fit(partitionerModel.assignItems(items))

val results = hnswModel
  .setQueryPartitionsCol("partitions")
  .transform(partitionerModel.transform(queries))
```

`BalancedPartitionerModel` provides:

- `assignItems(dataset)` adds `partitionCol` to each item. When replication is enabled, an item appears once per shard
  it is stored in.
- `transform(dataset)` adds `queryPartitionsCol` to each query. This is the standard `Transformer` method, so the
  model can be used in a `Pipeline` on the query side.
- `summary` returns shard sizes, imbalance, replication factor, edge cut and the number of fine clusters.
- Persistence through `MLWritable` and `MLReadable`:
  - parameters are stored as JSON, as with other models;
  - centroids, the cluster → shard map and the per-cluster statistics are stored as Parquet.

### 6.2 Parameters

| Parameter | Default | Description |
|---|---|---|
| `featuresCol` | `features` | Vector column |
| `distanceFunction` | `cosine` | One of `euclidean`, `cosine`, `inner-product` |
| `numPartitions` | required | Number of shards. Must match the index. |
| `numFineClusters` | `64 · numPartitions` | F. Provisional default, see 5.1. |
| `sampleFraction` | auto | Fraction of items sampled for fine clustering |
| `maxIter`, `tol`, `seed` | 20, 1e-4, random | k-means controls |
| `twoLevelThreshold` | 1024 | Number of fine clusters above which k-means runs in two levels |
| `centroidIndexThreshold` | 4096 | Number of fine clusters above which an HNSW index over the centroids is used |
| `balanceTolerance` | 0.05 | δ |
| `splitFactor` | 8 | γ: fine clusters larger than `N / (γ · P)` are split |
| `packingRefinement` | `reldg` | Refiner for the cluster graph: `fm` or `reldg` |
| `itemRefinementPasses` | 0 | Maximum ReLDG passes on the item kNN graph. 0 disables item-level refinement. |
| `graphK` | 10 | Neighbours per item in the kNN graph |
| `moveProbability` | 0.3 | Probability that a proposed ReLDG move is applied in a pass |
| `copyThreshold` | 0.3 | Minimum share of an item's neighbours in another shard for a graph-based copy |
| `replicationFactor` | 1.0 | Target items stored / N. A value of 1.0 disables replication. |
| `soarLambda` | 1.0 | λ in 5.6. 0 selects the SPANN rule. |
| `partitionCol` | `partition` | Item output column |
| `queryPartitionsCol` | `partitions` | Query output column |
| `probeStrategy` | `adaptive` | One of `fixed`, `adaptive`, `coverage` |
| `numProbe` | 4 | Shards per query for `fixed` |
| `minProbe`, `maxProbe` | 1, 8 | Bounds for `adaptive` and `coverage` |
| `probeEpsilon` | 0.1 | Score threshold for `adaptive` |
| `targetCoverage` | 0.95 | Target for `coverage` |

Routing parameters can be changed on a fitted model without refitting.

### 6.3 Python

`pyspark_hnsw/partitioning.py` contains `BalancedPartitioner` and `BalancedPartitionerModel`. They are wrappers that
mirror the parameters above, following the pattern in `pyspark_hnsw/knn.py`.

## 7. Changes to the existing library

1. **Remove duplicate identifiers when merging results.** In `IndexClient.topK`, keep the smallest distance per
   identifier. This is required for replication and harmless without it.
2. **Allow duplicate identifiers across shards** when `partitionCol` is set. Check that:
   - `excludeSelf` still excludes every copy of the query item;
   - `partitionSummaries` reports per-shard sizes including copies;
   - incremental indexing with `initialModelPath` adds copies correctly.
3. **Check compatibility.** Store the partitioner model's `uid` and `numPartitions` in the index's model metadata when
   they are provided. Fail fast when a query side and an index side were built with different partitioners.
4. **Measure routing recall without new code.** Fit a `BruteForceSimilarity` on the partitioned items and compare its
   results with and without `queryPartitionsCol` using `KnnSimilarityEvaluator`. The exact top k within the probed
   shards contains every true neighbour that lives in those shards, so this agreement is exactly the routing recall.
   It needs no HNSW index, so routing parameters can be tuned cheaply. The user guide documents this.

## 8. Incremental indexing and drift

When new items are added through `initialModelPath`, they are routed with the existing fitted model. New items have no
edges in the kNN graph, so they are placed by their nearest fine cluster: in the shard with the largest
`share[c₁][p]`. If the data distribution shifts, shards slowly become imbalanced.

`summary` on new data reports the projected imbalance. A future `refit` could:

- reuse the existing fine centroids;
- update the counts;
- re-pack, moving as few clusters between shards as possible.

The moved clusters would have to be reindexed. This is out of scope for version 1.

## 9. Evaluation plan

**Datasets:**

- SIFT1M (euclidean, d = 128)
- GloVe-100 (angular)
- Deep10M and Deep100M subsets (d = 96)
- one modern text-embedding set with d = 768 and cosine distance, for example MS MARCO passages embedded with an
  open-weights model

**Baselines:**

1. Hash partitioning, which probes every shard (the current default).
2. Spark MLlib `KMeans` with `k = P`, assigning each item to its nearest centroid. Locality, no balance.
3. MLlib `KMeans` with greedy capacity-aware assignment. Balanced, but no graph objective.
4. MLlib `BisectingKMeans`.
5. Pyramid-style partitioning: edges from an HNSW graph over the centroids, centroids weighted by sample counts, and
   routing to the shards of the query's K nearest centroids.

**Ablations of this design:**

1. Packing without refinement, i.e. principal-component bisection only.
2. Edge source for packing: edges of an HNSW graph over the centroids, against the affinity counts `A`.
3. Fine clusters per shard: 16, 64, 256 and 1,024.
4. Full packing with `fm` refinement, then with `reldg` refinement.
5. Item-level ReLDG refinement on top of packing, against the number of passes and `graphK`.
6. Full packing plus replication with SPANN's rule, then with SOAR's rule, then with the graph-based rule.
7. Routing with `fixed`, `adaptive` and `coverage`.

**Reported results:**

- Routing recall@10 against probe fraction, at P ∈ {16, 64, 256}.
- Imbalance.
- Fit time.
- End-to-end recall and throughput on the largest dataset that fits the test cluster.

**Acceptance criteria for version 1:**

- At P = 64, imbalance is at most 1.05.
- Routing recall@10 is at least 0.95 at a probe fraction of 10% or less on SIFT1M and GloVe-100.
- On the 768-dimensional set it beats baselines 3 and 5 by a clear margin at equal probe fraction.

## 10. Delivery phases

1. **Foundations.**
   - Remove duplicate identifiers in `topK`, and allow duplicates across shards (section 7).
   - Document how to measure routing recall (section 7).
   - Implement baseline 3 as a stepping stone. It exercises the full API with a simple algorithm.
2. **Core.**
   - Fine clustering, assignment statistics, splitting.
   - Driver-side balanced graph packing with both `fm` and `reldg` refinement.
   - Routing through fine clusters with `fixed` and `adaptive`.
   - Persistence and the Python wrapper.
3. **Replication.**
   - SOAR-style copies under a budget, with copies counted towards capacity.
   - `coverage` routing.
4. **Benchmarks and documentation.**
   - Run the evaluation plan.
   - Rewrite the pre-partitioning section of the user guide around the partitioner.
   - Add an example to `hnswlib-spark-examples`.
5. **Optional extensions.**
   - Learned routing: a small classifier from query to shard over fine-centroid distance features (Dong et al. 2020;
     Gupta et al. 2022).
   - Item-level ReLDG refinement (5.5): kNN graph built with `HnswSimilarity`, routing with each cluster's split
     across shards, and graph-based replication.
   - A multilevel packer.

## 11. References

- Bachrach, Y. et al. *Speeding up the Xbox recommender system using a Euclidean transformation for inner-product
  spaces.* RecSys 2014.
- Bahmani, B. et al. *Scalable k-means++.* VLDB 2012.
- Chen, Q. et al. *SPANN: Highly-efficient billion-scale approximate nearest neighbor search.* NeurIPS 2021.
- Deng, S., Yan, X., Ng, K. K. W., Jiang, C., Cheng, J. *Pyramid: A general framework for distributed similarity
  search.* arXiv:1906.10602, 2019.
- Dong, Y., Indyk, P., Razenshteyn, I., Wagner, T. *Learning space partitions for nearest neighbor search.* ICLR 2020.
- Fiduccia, C. M., Mattheyses, R. M. *A linear-time heuristic for improving network partitions.* DAC 1982.
- Gottesbüren, L., Dhulipala, L., Jayaram, R., Łącki, J. *Unleashing graph partitioning for large-scale nearest
  neighbor search.* 2024.
- Gupta, G. et al. *BLISS: A billion scale index using iterative re-partitioning.* KDD 2022.
- Nishimura, J., Ugander, J. *Restreaming graph partitioning: Simple versatile algorithms for advanced balancing.*
  KDD 2013.
- Sanders, P., Schulz, C. *Engineering multilevel graph partitioning algorithms.* ESA 2011.
- Sculley, D. *Web-scale k-means clustering.* WWW 2010.
- Stanton, I., Kliot, G. *Streaming graph partitioning for large distributed graphs.* KDD 2012.
- Sun, P. et al. *SOAR: Improved indexing for approximate nearest neighbor search.* NeurIPS 2023.

## 12. Open questions

1. Should inner-product data that isn't normalised be supported in version 1 through the MIPS transform, or deferred?
2. Both terms are needed: `numReplicas` already means whole-shard copies for throughput, so this document uses
   "boundary replication" for per-item copies. Should the public parameter be `replicationFactor` or something less
   likely to be confused, such as `boundaryCopyFactor`?
3. Should `assignItems` exist, or should `transform` detect items versus queries through a parameter? Separate methods
   are clearer, but `assignItems` can't be used in a `Pipeline`.
4. Is a driver-side packer acceptable for F up to 10⁶, or should packing be distributed?
5. Item-level refinement roughly doubles fit cost. If benchmarks show a large recall gain, should it move from phase 5
   into version 1?
