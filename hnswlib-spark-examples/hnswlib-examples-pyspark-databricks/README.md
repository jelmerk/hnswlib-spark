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

Alternatively open this folder in [vscode](https://code.visualstudio.com/) with the
[devcontainer](https://marketplace.visualstudio.com/items?itemName=ms-vscode-remote.remote-containers) plugin and choose
reopen in container. The container comes with the Databricks CLI, the Databricks extension and a Python environment
with Databricks Connect. Run `databricks auth login` in its terminal to authenticate against your workspace.

Copy `databricks.local.yml.example` to `databricks.local.yml` and set the host of the workspace you want to deploy to.
That file is ignored by git.

Use `--var` to override the defaults. `node_type_id` must be an instance type of your workspace's cloud, for example

    # AWS
    databricks bundle deploy --var="catalog=my_catalog" --var="node_type_id=i3.xlarge"

    # Azure
    databricks bundle deploy --var="catalog=my_catalog" --var="node_type_id=Standard_D4ds_v5"

    # GCP
    databricks bundle deploy --var="catalog=my_catalog" --var="node_type_id=n2-highmem-4"

The cluster uses on-demand instances, because indices live in executor memory and are lost when a spot instance is
reclaimed. The job cluster sets this with `aws_attributes`. On Azure use `azure_attributes` with
`availability: ON_DEMAND_AZURE`, and on GCP `gcp_attributes` with `availability: ON_DEMAND_GCP`.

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

## Exploring the results

The [explorations/explore_results.ipynb](explorations/explore_results.ipynb) notebook queries the tables written by the
job. Open it in your workspace, or run it from the devcontainer with Databricks Connect.

## Cleaning up

    databricks bundle destroy
