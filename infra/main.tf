# FreshCast infrastructure on GCP.
# Pub/Sub topics + dead-letter, BigQuery datasets, and a Cloud Run service for
# the FastAPI/MCP serving layer. Minimal but representative of the real stack.

terraform {
  required_providers {
    google = { source = "hashicorp/google", version = "~> 5.0" }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

variable "project_id" { type = string }
variable "region"     { type = string, default = "us-central1" }

locals {
  feeds = ["transactions", "inventory", "deliveries", "shrink"]
}

# --- Pub/Sub: one topic + subscription + dead-letter per feed ---------------
resource "google_pubsub_topic" "feed" {
  for_each = toset(local.feeds)
  name     = "feed-${each.key}"
}

resource "google_pubsub_topic" "deadletter" {
  for_each = toset(local.feeds)
  name     = "feed-${each.key}-dlq"
}

resource "google_pubsub_subscription" "feed" {
  for_each = toset(local.feeds)
  name     = "feed-${each.key}-sub"
  topic    = google_pubsub_topic.feed[each.key].id

  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.deadletter[each.key].id
    max_delivery_attempts = 5
  }
  ack_deadline_seconds = 30
}

# --- BigQuery: medallion datasets -------------------------------------------
resource "google_bigquery_dataset" "layer" {
  for_each   = toset(["raw", "clean", "mart"])
  dataset_id = each.key
  location   = var.region
}

# --- Cloud Run: serving layer (FastAPI + MCP) -------------------------------
resource "google_cloud_run_v2_service" "serving" {
  name     = "freshcast-serving"
  location = var.region
  template {
    containers {
      image = "gcr.io/${var.project_id}/freshcast-serving:latest"
      ports { container_port = 8000 }
    }
    scaling { max_instance_count = 4 }
  }
}

output "pubsub_topics" { value = [for t in google_pubsub_topic.feed : t.name] }
output "serving_url"   { value = google_cloud_run_v2_service.serving.uri }