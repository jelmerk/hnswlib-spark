resource "aws_s3_bucket" "example" {
  bucket_prefix = "hnswlib-scala-example-"
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "example" {
  bucket = aws_s3_bucket.example.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_object" "jar" {
  bucket = aws_s3_bucket.example.id
  key    = "jars/hnswlib-examples-scala-emr.jar"
  source = "${path.module}/../target/hnswlib-examples-scala-emr.jar"
  etag   = filemd5("${path.module}/../target/hnswlib-examples-scala-emr.jar")
}

resource "aws_glue_catalog_database" "example" {
  name         = var.database_name
  location_uri = "s3://${aws_s3_bucket.example.bucket}/warehouse/${var.database_name}.db"
}

data "aws_subnet" "emr" {
  id = var.subnet_id
}

resource "aws_ec2_tag" "emr_subnet" {
  count = var.tag_network_for_emr ? 1 : 0

  resource_id = data.aws_subnet.emr.id
  key         = "for-use-with-amazon-emr-managed-policies"
  value       = "true"
}

resource "aws_ec2_tag" "emr_vpc" {
  count = var.tag_network_for_emr ? 1 : 0

  resource_id = data.aws_subnet.emr.vpc_id
  key         = "for-use-with-amazon-emr-managed-policies"
  value       = "true"
}

resource "aws_athena_workgroup" "example" {
  name          = "hnswlib-scala-example"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration = true

    result_configuration {
      output_location = "s3://${aws_s3_bucket.example.bucket}/athena-results/"
    }
  }
}
