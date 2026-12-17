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
# Source table: product_reviews
#
# Reviews of NimbusCart's four launch products, from four platforms. Filled by
# the Faker statement below, plus any review an attendee sends from
# `uv run lab7-dashboard`.
#
# - simulated marks dashboard-sent reviews. AI_SENTIMENT never sees it.
# - Single bucket and no key: one ordered stream.
# - read-uncommitted: the Faker INSERT commits about once a minute; reading
#   committed data only would hold a dashboard-sent review back until then.
# ─────────────────────────────────────────────────────────────────────────────

resource "confluent_flink_statement" "product_reviews_table" {
  organization { id = local.core.confluent_organization_id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }

  statement_name = "lab7-product-reviews-table-${local.core.random_id}"

  statement = <<-SQL
    CREATE TABLE IF NOT EXISTS `product_reviews` (
      `review_id` STRING NOT NULL,
      `product`   STRING NOT NULL,
      `platform`  STRING NOT NULL,
      `posted_at` TIMESTAMP_LTZ(3) NOT NULL,
      `review`    STRING NOT NULL,
      `simulated` BOOLEAN NOT NULL
    )
    DISTRIBUTED INTO 1 BUCKETS
    WITH (
      'value.format'                   = 'avro-registry',
      'kafka.retention.time'           = '0',
      'kafka.consumer.isolation-level' = 'read-uncommitted',
      'scan.startup.mode'              = 'earliest-offset'
    );
  SQL

  properties    = local.flink_properties
  rest_endpoint = local.core.confluent_flink_rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }
}

# ─────────────────────────────────────────────────────────────────────────────
# Data generator: review_faker (Flink's built-in Faker connector, no topic)
#
# Faker only picks the wording. What each review is about follows a fixed
# 10-minute schedule of 60 reviews, one every 10 seconds (Faker makes a row a
# second; the INSERT keeps the one on each 10-second mark). Every deployment,
# every 10 minutes, tells the same launch story:
#   Nimbus Watch:   8 of its 11 battery reviews are bad  -> alert
#   Nimbus Pad:     7 of its 10 price reviews are bad    -> alert
#   Nimbus Buds:    1 bad delivery review, the rest good -> no alert
#   Nimbus Speaker: 1 bad delivery review, the rest good -> no alert
# Each review is a neutral opener plus one sentence about one aspect: the model
# scores single-aspect reviews reliably.
# ─────────────────────────────────────────────────────────────────────────────

resource "confluent_flink_statement" "review_faker_table" {
  organization { id = local.core.confluent_organization_id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }

  statement_name = "lab7-review-faker-table-${local.core.random_id}"

  statement = <<-SQL
    CREATE TABLE IF NOT EXISTS `review_faker` (
      `review_id`     STRING,
      `opener`        STRING,
      `battery_good`  STRING,
      `battery_bad`   STRING,
      `sound_good`    STRING,
      `sound_bad`     STRING,
      `price_good`    STRING,
      `price_bad`     STRING,
      `delivery_good` STRING,
      `delivery_bad`  STRING
    ) WITH (
      'connector'                       = 'faker',
      'rows-per-second'                 = '1',
      'fields.review_id.expression'     = '#{Internet.uuid}',
      'fields.opener.expression'        = '#{Options.option ''Bought it last week.'',''Second week of using it.'',''Got this as a gift.'',''Upgraded from my old one.''}',
      'fields.battery_good.expression'  = '#{Options.option ''The battery is amazing, it easily lasts all day.'',''Battery life is excellent, I charge it twice a week.'',''Great battery, it survived a long-haul flight.''}',
      'fields.battery_bad.expression'   = '#{Options.option ''The battery is dead by lunchtime.'',''Battery drains in a few hours, very disappointing.'',''The battery barely holds a charge overnight.''}',
      'fields.sound_good.expression'    = '#{Options.option ''The sound is crisp and clear.'',''The sound quality is fantastic.'',''Love the sound, rich bass and clear highs.''}',
      'fields.sound_bad.expression'     = '#{Options.option ''The sound is tinny and muffled.'',''The sound keeps crackling and cutting out.'',''Terrible sound, it distorts at any volume.''}',
      'fields.price_good.expression'    = '#{Options.option ''Great price for what you get.'',''The price is great for this quality.'',''Excellent price, cheaper than the big brands.''}',
      'fields.price_bad.expression'     = '#{Options.option ''The price is way too high for what it is.'',''Overpriced, the price is not worth it.'',''The price is ridiculous.''}',
      'fields.delivery_good.expression' = '#{Options.option ''Delivery was fast, it arrived a day early.'',''Quick delivery and well packed.'',''Delivery was next day, very impressed.''}',
      'fields.delivery_bad.expression'  = '#{Options.option ''Delivery was two weeks late, really frustrating.'',''Delivery was late and the box was crushed.'',''Slow delivery and nobody updated me.''}'
    );
  SQL

  properties    = local.flink_properties
  rest_endpoint = local.core.confluent_flink_rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }
}

# slot = position in the 10-minute schedule (0-59): product = slot mod 4, k = slot / 4 (0-14)
# picks the aspect and whether the review is bad; platform = slot mod 6.
resource "confluent_flink_statement" "review_generator" {
  organization { id = local.core.confluent_organization_id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }

  statement_name = "lab7-review-generator-${local.core.random_id}"

  statement = <<-SQL
    INSERT INTO `product_reviews`
    SELECT
      review_id,
      product,
      platform,
      posted_at,
      CONCAT(opener, ' ', CASE aspect
        WHEN 'battery' THEN IF(bad, battery_bad, battery_good)
        WHEN 'sound'   THEN IF(bad, sound_bad, sound_good)
        WHEN 'price'   THEN IF(bad, price_bad, price_good)
        ELSE                IF(bad, delivery_bad, delivery_good)
      END) AS review,
      FALSE AS simulated
    FROM (
      SELECT *,
        CASE
          WHEN product = 'Nimbus Watch' AND k < 10 THEN 'battery'
          WHEN product = 'Nimbus Pad'   AND k < 7  THEN 'price'
          WHEN MOD(k, 4) = 0 THEN 'battery'
          WHEN MOD(k, 4) = 1 THEN 'sound'
          WHEN MOD(k, 4) = 2 THEN 'price'
          ELSE 'delivery'
        END AS aspect,
        CASE
          WHEN product = 'Nimbus Watch' THEN k < 8
          WHEN product = 'Nimbus Pad'   THEN k < 7
          ELSE k = 7
        END AS bad
      FROM (
        SELECT *,
          CASE MOD(slot, 4) WHEN 0 THEN 'Nimbus Buds' WHEN 1 THEN 'Nimbus Watch' WHEN 2 THEN 'Nimbus Speaker' ELSE 'Nimbus Pad' END AS product,
          CAST(FLOOR(slot / 4) AS INT) AS k,
          CASE MOD(slot, 6) WHEN 0 THEN 'web store' WHEN 1 THEN 'mobile app' WHEN 2 THEN 'web store' WHEN 3 THEN 'mobile app' WHEN 4 THEN 'marketplace' ELSE 'social' END AS platform
        FROM (
          SELECT *, MOD(minute_no, 10) * 6 + CAST(FLOOR(second_no / 10) AS INT) AS slot
          FROM (
            SELECT *,
              CAST(CURRENT_TIMESTAMP AS TIMESTAMP_LTZ(3)) AS posted_at,
              CAST(EXTRACT(MINUTE FROM CURRENT_TIMESTAMP) AS INT) AS minute_no,
              CAST(EXTRACT(SECOND FROM CURRENT_TIMESTAMP) AS INT) AS second_no
            FROM `review_faker`
          )
          WHERE MOD(second_no, 10) = 0
        )
      )
    );
  SQL

  properties    = local.flink_properties
  rest_endpoint = local.core.confluent_flink_rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  depends_on = [
    confluent_flink_statement.product_reviews_table,
    confluent_flink_statement.review_faker_table,
  ]
}

# The AI_SENTIMENT pipeline is intentionally not here: you run it yourself in
# the Flink SQL workspace (Lab7-Walkthrough.md), or with `uv run lab7-demo`.
