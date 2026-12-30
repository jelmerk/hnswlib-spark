---
title: Tuning
parent: User guide
nav_order: 3
has_children: true
---

# Tuning

An index trades off how many of the true nearest neighbors it finds, its recall, against how much memory it takes and
how fast it answers queries. Most settings affect more than one of these:

| setting                                                                                              | recall                | memory                     | query speed                    | build time |
|------------------------------------------------------------------------------------------------------|-----------------------|----------------------------|--------------------------------|------------|
| higher [`ef`]({{ site.baseurl }}{% link docs/user_guide/speeding_up_queries.md %}#lowering-ef)        | better                |                            | slower                         |            |
| higher [`m`]({{ site.baseurl }}{% link docs/user_guide/reducing_memory.md %}#using-fewer-links)       | better                | more                       | slower                         | slower     |
| higher `efConstruction`                                                                              | better                |                            |                                | slower     |
| [float arrays]({{ site.baseurl }}{% link docs/user_guide/reducing_memory.md %}#storing-floats)        | about the same        | less                       | faster with the Vector API     |            |
| [fewer dimensions]({{ site.baseurl }}{% link docs/user_guide/reducing_memory.md %}#reducing-dimensions) | lower, often much lower | less                     | faster                         |            |
| [JDK Vector API]({{ site.baseurl }}{% link docs/user_guide/speeding_up_queries.md %}#using-the-jdk-vector-api) | the same | | 1.4 to 1.7 times faster | faster |
| [`inner-product` on normalized vectors]({{ site.baseurl }}{% link docs/user_guide/speeding_up_queries.md %}#searching-by-inner-product-instead-of-cosine) instead of `cosine` | the same | | faster, but only when the Vector API is not used | |
| [quantization]({{ site.baseurl }}{% link docs/user_guide/reducing_memory.md %}#quantizing-vectors)    | about 1 point lower   | 1.6 to 3.1 times less      | about twice as fast            | faster     |
| [more partitions]({{ site.baseurl }}{% link docs/user_guide/speeding_up_queries.md %}#use-few-large-partitions) |              | less per executor          | more work per query            | faster     |
| higher [`numThreads`]({{ site.baseurl }}{% link docs/user_guide/speeding_up_queries.md %}#use-few-large-partitions) |          |                            | faster                         | faster     |
| [replicas]({{ site.baseurl }}{% link docs/user_guide/speeding_up_queries.md %}#adding-replicas)       |                       | more                       | more queries at the same time  |            |
| [partitioning by similarity]({{ site.baseurl }}{% link docs/user_guide/partitioning.md %})            | lower                 |                            | much less work per query       | slower     |

Measure before you tune, and change one setting at a time. Recall and speed depend on the data, so the numbers in this
guide are examples, not rules.
[Measuring recall and speed]({{ site.baseurl }}{% link docs/user_guide/evaluating_accuracy.md %}) shows how to measure
recall, memory and query load.
