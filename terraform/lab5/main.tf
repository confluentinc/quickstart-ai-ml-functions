data "terraform_remote_state" "core" {
  backend = "local"
  config  = { path = "../core/terraform.tfstate" }
}

locals {
  core = data.terraform_remote_state.core.outputs

  flink_properties = {
    "sql.current-catalog"  = local.core.confluent_environment_display_name
    "sql.current-database" = local.core.confluent_kafka_cluster_display_name
  }
}

# ─────────────────────────────────────────────────────────────────────────────
# Source table: zone_readings
#
# The electrical load (amperes) of three Laayoune feeder zones, one reading per
# zone every 10 seconds, timestamped with the current time. Each reading is one
# 10-minute interval of the real smart-meter data, so a day plays out in 24
# minutes. `uv run deploy lab5` loads about 6 hours of history right after this
# table is created; `uv run lab5-stream` fills any gap and then streams live.
#
# - Single bucket: three ordered series in one partition, so they share one
#   watermark and none of them can stall the others.
# - Event time comes from `reading_time` (the meter timestamp), not arrival time.
# - simulated_fault marks readings changed by the dashboard's "Simulate fault"
#   buttons, so injected readings can never be mistaken for real ones.
# - Infinite retention ('0'): keeps the history the AI functions need for as
#   long as the lab is deployed.
# ─────────────────────────────────────────────────────────────────────────────

resource "confluent_flink_statement" "zone_readings_table" {
  organization { id = local.core.confluent_organization_id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }

  statement_name = "lab5-zone-readings-table-${local.core.random_id}"

  statement = <<-SQL
    CREATE TABLE IF NOT EXISTS `zone_readings` (
      `zone`            STRING NOT NULL,
      `reading_time`    TIMESTAMP_LTZ(3) NOT NULL,
      `load_amps`       DOUBLE NOT NULL,
      `simulated_fault` BOOLEAN NOT NULL,
      WATERMARK FOR `reading_time` AS `reading_time` - INTERVAL '1' SECOND
    )
    DISTRIBUTED INTO 1 BUCKETS
    WITH (
      'value.format'         = 'avro-registry',
      'kafka.retention.time' = '0',
      'scan.startup.mode'    = 'earliest-offset'
    );
  SQL

  properties    = local.flink_properties
  rest_endpoint = local.core.confluent_flink_rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }
}

# The AI_FORECAST / AI_DETECT_ANOMALIES_ADVANCED_PTF pipelines are intentionally
# not here: you run them yourself in the Flink SQL workspace (Lab5-Walkthrough.md,
# "Forecast tomorrow" and "Watch every feeder"), or with `uv run lab5-demo` /
# `uv run lab5-flink`.
