hnswlib-examples-pyspark-emr
============================

## Description

Demonstrates how to build, query and evaluate a knn index on [Amazon EMR](https://aws.amazon.com/emr/) 8.2 (Spark 4.1,
Scala 2.13), with the infrastructure described in [Terraform](https://www.terraform.io/).

Terraform creates an S3 bucket, a Glue database, the IAM roles and an
[AWS Step Functions](https://aws.amazon.com/step-functions/) state machine that starts a transient EMR cluster and runs
these steps on it

1. downloads the [GloVe](https://nlp.stanford.edu/projects/glove/) word vectors into the bucket
2. converts and normalizes the vectors and writes them to the `vectors` table
3. builds an hnsw index and a brute force index
4. queries the hnsw index and writes the results to the `query_results` table
5. compares the hnsw index with the brute force index and writes the accuracy to the `metrics` table

The workflow is defined in [terraform/workflow.asl.json](terraform/workflow.asl.json), in which Terraform fills in the
bucket, roles and cluster settings. The tables are Iceberg tables in the Glue Data Catalog. When the steps finish, or
one of them fails, the state machine terminates the cluster. An [EventBridge Scheduler](https://docs.aws.amazon.com/scheduler/latest/UserGuide/) schedule
can start the state machine periodically. It is disabled by default.

## Setting up the project

Make sure you have the following

- [Terraform](https://developer.hashicorp.com/terraform/install) and the
  [AWS CLI](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html) authenticated against the
  account you want to deploy to
- a subnet with outbound internet access, which the cluster needs to download the dataset and the hnswlib-spark package
  from Maven Central

Alternatively open this folder in [vscode](https://code.visualstudio.com/) with the
[devcontainer](https://marketplace.visualstudio.com/items?itemName=ms-vscode-remote.remote-containers) plugin and choose
reopen in container. The container comes with Terraform, the AWS CLI, Java and a Python environment with PySpark and
mounts your `~/.aws` folder.

The cluster uses the `AmazonEMRServicePolicy_v2` service policy, which only uses a subnet and VPC tagged with
`for-use-with-amazon-emr-managed-policies=true`. Terraform adds this tag to the subnet and its VPC, unless you set
`tag_network_for_emr` to `false` because they are already tagged.

Copy `terraform/terraform.tfvars.example` to `terraform/terraform.tfvars` and set your region and subnet. That file is
ignored by git.

| variable                | default             | description                                                        |
|-------------------------|---------------------|--------------------------------------------------------------------|
| `region`                |                     | region to deploy to                                                |
| `subnet_id`             |                     | subnet in which the cluster runs                                   |
| `core_instance_type`    | `r5.xlarge`         | instance type of the core nodes, which run the executors           |
| `num_workers`           | `2`                 | number of core nodes, executors and index partitions               |
| `executor_cores`        | `4`                 | cores of each executor                                             |
| `num_threads`           | `3`                 | cores per index partition, keep this below `executor_cores`        |
| `schedule_enabled`      | `false`             | whether the schedule starts the workflow                           |
| `schedule_expression`   | `cron(0 3 * * ? *)` | when the schedule starts the workflow                              |

See `terraform/variables.tf` for the other variables.

## Running the pipeline

    cd terraform
    terraform init
    terraform apply
    aws stepfunctions start-execution --state-machine-arn "$(terraform output -raw state_machine_arn)"

Follow the execution in the Step Functions console. The steps run one after another, because each of them uses all
executors of the cluster. The cluster logs are written to the `logs/` folder of the bucket.

Stopping an execution does not terminate its cluster. Terminate it in the EMR console when you stop an execution.

## Exploring the results

The [explorations/explore_results.ipynb](explorations/explore_results.ipynb) notebook queries the tables with
[Amazon Athena](https://aws.amazon.com/athena/) in the `hnswlib-example` workgroup, which keeps its query results in
the bucket. It uses your AWS credentials, so set `AWS_PROFILE` and `AWS_REGION` if they are not your defaults. You can
run the same queries in the Athena console with that workgroup selected, for example

    SELECT rank, neighbor, distance
    FROM hnswlib_example.query_results
    WHERE id = 'king' AND neighbor != id
    ORDER BY rank

## Cleaning up

    terraform destroy

This also deletes the bucket with the data, the models and the tables.
