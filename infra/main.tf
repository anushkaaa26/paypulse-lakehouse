provider "aws" {
  region = "ap-south-1"
}

resource "aws_s3_bucket" "lakehouse" {
  bucket_prefix = "paypulse-lakehouse-"
  force_destroy = true
}

resource "aws_sns_topic" "alerts" {
  name = "paypulse-pipeline-alerts"
}

resource "aws_sqs_queue" "dlq" {
  name = "paypulse-events-dlq"
}

resource "aws_sqs_queue" "ingest_queue" {
  name = "paypulse-events-queue"
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dlq.arn
    maxReceiveCount     = 3
  })
}
