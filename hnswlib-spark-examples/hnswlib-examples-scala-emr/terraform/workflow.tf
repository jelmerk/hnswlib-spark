resource "aws_sfn_state_machine" "workflow" {
  name     = "hnswlib-scala-example"
  role_arn = aws_iam_role.workflow.arn

  definition = templatefile("${path.module}/workflow.asl.json", {
    jar                   = "s3://${aws_s3_bucket.example.bucket}/${aws_s3_object.jar.key}"
    partition             = data.aws_partition.current.partition
    bucket                = aws_s3_bucket.example.bucket
    database              = aws_glue_catalog_database.example.name
    service_role          = aws_iam_role.emr_service.name
    instance_profile      = aws_iam_instance_profile.emr_instance.name
    subnet_id             = var.subnet_id
    release_label         = var.emr_release_label
    hnswlib_spark_version = var.hnswlib_spark_version
    primary_instance_type = var.primary_instance_type
    core_instance_type    = var.core_instance_type
    num_workers           = var.num_workers
    executor_cores        = var.executor_cores
    executor_memory       = var.executor_memory
    num_threads           = var.num_threads
    dataset_url           = var.dataset_url
    dataset_file          = var.dataset_file
  })
}

resource "aws_scheduler_schedule" "workflow" {
  name                = "hnswlib-scala-example"
  schedule_expression = var.schedule_expression
  state               = var.schedule_enabled ? "ENABLED" : "DISABLED"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_sfn_state_machine.workflow.arn
    role_arn = aws_iam_role.scheduler.arn
  }
}
