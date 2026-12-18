variable "region" {
  description = "AWS region to deploy to"
  type        = string
}

variable "subnet_id" {
  description = "Subnet with outbound internet access in which the EMR cluster runs"
  type        = string
}

variable "tag_network_for_emr" {
  description = "Tag the subnet and its VPC so the AmazonEMRServicePolicy_v2 service policy may use them"
  type        = bool
  default     = true
}

variable "database_name" {
  description = "Glue database in which the tables are created"
  type        = string
  default     = "hnswlib_scala_example"
}

variable "emr_release_label" {
  description = "EMR release of the cluster"
  type        = string
  default     = "emr-spark-8.2.0"
}

variable "hnswlib_spark_version" {
  description = "Version of hnswlib-spark installed on the cluster"
  type        = string
  default     = "2.0.0-beta.9"
}

variable "primary_instance_type" {
  description = "Instance type of the primary node, which runs the drivers"
  type        = string
  default     = "m5.xlarge"
}

variable "core_instance_type" {
  description = "Instance type of the core nodes, which run the executors"
  type        = string
  default     = "r5.xlarge"
}

variable "num_workers" {
  description = "Number of core nodes, also used as the number of executors and index partitions"
  type        = number
  default     = 2
}

variable "executor_cores" {
  description = "Cores of each executor, at most the vCPUs of a core node"
  type        = number
  default     = 4
}

variable "executor_memory" {
  description = "Memory of each executor, so that a single executor fits on a core node"
  type        = string
  default     = "16g"
}

variable "num_threads" {
  description = "Cores used by each index partition, keep this below executor_cores so queries can run next to the index"
  type        = number
  default     = 3
}

variable "dataset_url" {
  description = "Zip file with GloVe word vectors"
  type        = string
  default     = "https://huggingface.co/stanfordnlp/glove/resolve/main/glove.6B.zip"
}

variable "dataset_file" {
  description = "File inside the zip file to index"
  type        = string
  default     = "glove.6B.300d.txt"
}

variable "schedule_expression" {
  description = "When EventBridge Scheduler starts the workflow"
  type        = string
  default     = "cron(0 3 * * ? *)"
}

variable "schedule_enabled" {
  description = "Whether the schedule is enabled"
  type        = bool
  default     = false
}
