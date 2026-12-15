hnswlib-examples-pyspark-databricks
===================================

## Description

Demonstrates how to build, query and evaluate a knn index on [Databricks](https://www.databricks.com/) with a
[Databricks Asset Bundle](https://docs.databricks.com/aws/en/dev-tools/bundles/) running on Databricks Runtime 18 LTS
(Spark 4.1, Scala 2.13).

The bundle creates a Unity Catalog schema with a volume and a job that

1. downloads the [GloVe](https://nlp.stanford.edu/projects/glove/) word vectors into the volume
2. converts and normalizes the vectors and writes them to the `vectors` table
3. builds an hnsw index and a brute force index
4. queries the hnsw index and writes the results to the `query_results` table
5. compares the hnsw index with the brute force index and writes the accuracy to the `metrics` table

## Setting up the project

Make sure you have the following

- the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) authenticated against your workspace
- a Unity Catalog catalog on which you have the `CREATE SCHEMA` privilege
- permission to create clusters in dedicated (single user) access mode, which is required to install Maven libraries
  and use the Spark ML API

The bundle does not set a workspace host, so the CLI deploys to the workspace of your default profile. To deploy to a
different workspace, select its profile from `~/.databrickscfg`

    export DATABRICKS_CONFIG_PROFILE=my-profile

Use `--var` to override the defaults. `node_type_id` must be an instance type of your workspace's cloud, for example

    # AWS
    databricks bundle deploy --var="catalog=my_catalog" --var="node_type_id=i3.xlarge"

    # Azure
    databricks bundle deploy --var="catalog=my_catalog" --var="node_type_id=Standard_D4ds_v5"

    # GCP
    databricks bundle deploy --var="catalog=my_catalog" --var="node_type_id=n2-highmem-4"

| variable       | default           | description                                                        |
|----------------|-------------------|--------------------------------------------------------------------|
| `catalog`      | `main`            | catalog in which the schema is created                             |
| `node_type_id` | `i3.xlarge`       | instance type of the driver and workers                            |
| `num_workers`  | `2`               | number of workers and index partitions                             |
| `num_threads`  | `3`               | cores per index partition, keep this below the cores of a worker   |

## Running the pipeline

    databricks bundle deploy
    databricks bundle run hnswlib_example

The bundle is deployed in development mode, so the schema and job are prefixed with your username.

## Cleaning up

    databricks bundle destroy
