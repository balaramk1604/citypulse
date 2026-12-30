# terraform init && terraform apply -var project=YOUR_PROJECT -var bucket=UNIQUE_BUCKET -var email=you@example.com
variable "project" { type = string }
variable "bucket" { type = string }
variable "email" { type = string }
variable "region" {
  type    = string
  default = "asia-south1"
}

provider "google" {
  project = var.project
  region  = var.region
}

resource "google_project_service" "apis" {
  for_each = toset(["pubsub", "dataflow", "bigquery", "storage", "secretmanager", "monitoring", "iam"])
  service            = "${each.key}.googleapis.com"
  disable_on_destroy = false
}

resource "google_storage_bucket" "landing" {
  name                        = var.bucket
  location                    = var.region
  uniform_bucket_level_access = true
  versioning { enabled = true }
  lifecycle_rule {
    condition {
      age            = 30
      matches_prefix = ["raw/"]
    }
    action {
      type          = "SetStorageClass"
      storage_class = "NEARLINE"
    }
  }
  lifecycle_rule {
    condition {
      age            = 180
      matches_prefix = ["raw/", "quarantine/"]
    }
    action { type = "Delete" }
  }
}

resource "google_bigquery_dataset" "ds" {
  for_each   = toset(["raw", "refined", "mart", "audit"])
  dataset_id = each.key
  location   = var.region
}

resource "google_pubsub_topic" "topics" {
  for_each   = toset(["trip-events", "gps-events", "payment-events", "dead-letter"])
  name       = each.key
  depends_on = [google_project_service.apis]
}

data "google_project" "this" {}

resource "google_pubsub_subscription" "subs" {
  for_each             = { trip = "trip-events", gps = "gps-events", payment = "payment-events" }
  name                 = "${each.key}-events-dataflow"
  topic                = google_pubsub_topic.topics[each.value].id
  ack_deadline_seconds = 60
  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "600s"
  }
  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.topics["dead-letter"].id
    max_delivery_attempts = 5
  }
}

resource "google_pubsub_subscription" "dlq" {
  name                       = "dead-letter-replay"
  topic                      = google_pubsub_topic.topics["dead-letter"].id
  message_retention_duration = "604800s"
}

# Pub/Sub's own service agent needs these for dead-lettering
resource "google_pubsub_topic_iam_member" "dlq_publisher" {
  topic  = google_pubsub_topic.topics["dead-letter"].name
  role   = "roles/pubsub.publisher"
  member = "serviceAccount:service-${data.google_project.this.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
}

resource "google_pubsub_subscription_iam_member" "dlq_subscriber" {
  for_each     = google_pubsub_subscription.subs
  subscription = each.value.name
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:service-${data.google_project.this.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
}

resource "google_service_account" "sa" {
  for_each   = toset(["ingestion", "processing", "analytics"])
  account_id = "sa-${each.key}"
}

resource "google_storage_bucket_iam_member" "ingest_write" {
  bucket = google_storage_bucket.landing.name
  role   = "roles/storage.objectCreator"
  member = "serviceAccount:${google_service_account.sa["ingestion"].email}"
}

resource "google_storage_bucket_iam_member" "process_storage" {
  bucket = google_storage_bucket.landing.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.sa["processing"].email}"
}

resource "google_project_iam_member" "ingest_publish" {
  project = var.project
  role    = "roles/pubsub.publisher"
  member  = "serviceAccount:${google_service_account.sa["ingestion"].email}"
}

resource "google_project_iam_member" "processing_roles" {
  for_each = toset(["roles/dataflow.worker", "roles/pubsub.subscriber", "roles/pubsub.publisher", "roles/bigquery.jobUser"])
  project  = var.project
  role     = each.key
  member   = "serviceAccount:${google_service_account.sa["processing"].email}"
}

resource "google_bigquery_dataset_iam_member" "processing_edit" {
  for_each   = google_bigquery_dataset.ds
  dataset_id = each.value.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.sa["processing"].email}"
}

# Analysts: read the mart only
resource "google_bigquery_dataset_iam_member" "analytics_view" {
  dataset_id = google_bigquery_dataset.ds["mart"].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.sa["analytics"].email}"
}

resource "google_project_iam_member" "analytics_jobs" {
  project = var.project
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.sa["analytics"].email}"
}

# Container only: add the value with `gcloud secrets versions add`, never in code
resource "google_secret_manager_secret" "salt" {
  secret_id = "citypulse-salt"
  replication {
    auto {}
  }
  depends_on = [google_project_service.apis]
}

resource "google_monitoring_notification_channel" "mail" {
  display_name = "CityPulse on-call"
  type         = "email"
  labels       = { email_address = var.email }
}

locals {
  alerts = {
    backlog = ["Pub/Sub oldest unacked message > 5 min",
    "metric.type=\"pubsub.googleapis.com/subscription/oldest_unacked_message_age\" AND resource.type=\"pubsub_subscription\"", 300]
    dead_letter = ["Messages waiting in dead-letter",
    "metric.type=\"pubsub.googleapis.com/subscription/num_undelivered_messages\" AND resource.type=\"pubsub_subscription\" AND resource.label.subscription_id=\"dead-letter-replay\"", 0]
    failed_job = ["Dataflow job failed",
    "metric.type=\"dataflow.googleapis.com/job/is_failed\" AND resource.type=\"dataflow_job\"", 0]
    stale = ["Dataflow data freshness > 10 min",
    "metric.type=\"dataflow.googleapis.com/job/data_watermark_age\" AND resource.type=\"dataflow_job\"", 600]
  }
}

resource "google_monitoring_alert_policy" "alerts" {
  for_each              = local.alerts
  display_name          = each.value[0]
  combiner              = "OR"
  notification_channels = [google_monitoring_notification_channel.mail.id]
  conditions {
    display_name = each.value[0]
    condition_threshold {
      filter          = each.value[1]
      comparison      = "COMPARISON_GT"
      threshold_value = each.value[2]
      duration        = "60s"
      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }
}
