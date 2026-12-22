hnswlib-examples-pyspark-databricks-partitioning
================================================

## Description

Measures how well the `BalancedPartitioner` keeps nearest neighbors in the same index partition, on a sizable part
of the [Deep1B](https://research.yandex.com/blog/benchmarks-for-billion-scale-similarity-search) dataset, with a
[Databricks Asset Bundle](https://docs.databricks.com/aws/en/dev-tools/bundles/) running on Databricks Runtime 18 LTS
(Spark 4.1, Scala 2.13).

Deep1B contains a billion 96 dimensional image descriptors and 10,000 queries. The bundle creates a Unity Catalog
schema with a volume and a job that

1. downloads the first `num_vectors` vectors and the queries into the `vectors` and `queries` tables. Every Spark task
   reads its own byte range of the dataset, so the download runs in parallel
2. fits a partitioner on the vectors and writes the number of items per partition to the `partition_sizes` table
3. builds a brute force index on the partitioned vectors
4. computes the exact neighbors of the first `num_queries` queries into the `ground_truth` table, and for every probe
   setting how many of them the selected partitions hold
5. builds an hnsw index on the partitioned vectors and measures its recall for every value of `ef` and probe setting
6. builds an hnsw index on vectors partitioned by identifier and measures its recall for every value of `ef` when it
   searches every partition

All indices use the euclidean distance and are built one after the other, so they don't compete for the cluster.

## Installing the partitioner

The partitioner is not released yet. Publish a snapshot of the branch with the publish snapshot workflow:

    gh workflow run publish-snapshot.yml --ref <branch>

The summary of the run lists the published version, for example `2.0.0-4-2dde483b-SNAPSHOT`. Pass it to the bundle with
`--var="hnswlib_version=<version>"`. The job installs it from the Maven Central snapshot repository.

## Setting up the project

Make sure you have the following

- the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) authenticated against your workspace
- a Unity Catalog catalog on which you have the `CREATE SCHEMA` privilege
- permission to create clusters in dedicated (single user) access mode, which is required to install Maven libraries
  and use the Spark ML API

Copy `databricks.local.yml.example` to `databricks.local.yml` and set the host of the workspace you want to deploy to.
That file is ignored by git.

Use `--var` to override the defaults. `node_type_id` must be an instance type of your workspace's cloud.

| variable          | default                    | description                                                                 |
|-------------------|----------------------------|-----------------------------------------------------------------------------|
| `hnswlib_version` |                            | version of the hnswlib-spark snapshot to install, required                  |
| `catalog`         | `main`                     | catalog in which the schema is created                                      |
| `node_type_id`    | `i3.2xlarge`               | instance type of the driver and workers                                     |
| `num_workers`     | `8`                        | number of workers                                                           |
| `num_partitions`  | `16`                       | number of index partitions                                                  |
| `num_threads`     | `3`                        | cores per index partition                                                   |
| `copy_factor`     | `1.0`                      | number of items stored, copies included, divided by the number of items     |
| `num_vectors`     | `10000000`                 | number of Deep1B vectors to index, at most 1,000,000,000                    |
| `num_queries`     | `1000`                     | number of queries to evaluate with, at most 10,000                          |
| `ef_values`       | `100,200,400,800`          | values of `ef` to evaluate the hnsw indices with                            |
| `probe_settings`  | `fixed:1,...,adaptive:0.2` | probe settings to evaluate, `fixed:<numProbe>` or `adaptive:<probeEpsilon>` |

The cluster uses on-demand instances, because indices live in executor memory and are lost when a spot instance is
reclaimed. The job cluster sets this with `aws_attributes`. On Azure use `azure_attributes` with
`availability: ON_DEMAND_AZURE`, and on GCP `gcp_attributes` with `availability: ON_DEMAND_GCP`.

Each index partition holds `num_threads` cores while the index is loaded, so `num_partitions` times `num_threads` must
fit on the workers, with some cores to spare for running the queries. With the defaults that is 48 of the 64 worker
cores.

An index needs roughly 600 bytes of executor memory per vector, so 10 million vectors need about 6 GB spread over the
workers and a billion about 600 GB. Increase `num_workers`, or pick a node type with more memory, before increasing
`num_vectors`.

## Running the pipeline

    databricks bundle deploy --var="hnswlib_version=<version>"
    databricks bundle run hnswlib_partitioning_example --var="hnswlib_version=<version>"

The bundle is deployed in development mode, so the schema and job are prefixed with your username.

## Reading the results

The `metrics` table has one row for every index, value of `ef` and probe setting:

- `name` is `bruteforce`, `hnsw_partitioned` or `hnsw_baseline`
- `ef` is the `ef` the hnsw index searched with. The index is loaded again for every value
- `strategy`, `num_probe` and `probe_epsilon` are the probe settings of the partitioner, or `all` for the baseline
- `partitions_probed` is the mean number of partitions a query was sent to
- `recall` is the fraction of the 10 exact neighbors that were found. For `bruteforce` this is the fraction the
  selected partitions hold, which is the most an index on these partitions can find
- `seconds` is how long searching all queries took

For example

    SELECT name, ef, strategy, num_probe, probe_epsilon, partitions_probed, recall, seconds
    FROM <catalog>.<schema>.metrics
    ORDER BY name, ef, partitions_probed

The `partition_sizes` table shows how balanced the partitions are, and how many copies each received, and the
`build_times` table how long fitting the partitioner and building each index took.

## Cleaning up

    databricks bundle destroy --var="hnswlib_version=<version>"
