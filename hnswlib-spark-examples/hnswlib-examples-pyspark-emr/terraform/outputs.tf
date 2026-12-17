output "bucket" {
  description = "Bucket that holds the scripts, data, models, tables and cluster logs"
  value       = aws_s3_bucket.example.bucket
}

output "database" {
  description = "Glue database that holds the tables"
  value       = aws_glue_catalog_database.example.name
}

output "state_machine_arn" {
  description = "State machine that runs the workflow"
  value       = aws_sfn_state_machine.workflow.arn
}

output "athena_workgroup" {
  description = "Athena workgroup for querying the tables"
  value       = aws_athena_workgroup.example.name
}
