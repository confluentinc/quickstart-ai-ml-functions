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
# Each review talks about one of four aspects (battery, sound, price,
# delivery), good or bad. How often an aspect is bad depends on the product, so
# every deployment tells the same launch story:
#   Nimbus Watch:   battery mostly bad (the launch problem)
#   Nimbus Pad:     price mostly bad (too expensive)
#   Nimbus Buds:    mostly happy
#   Nimbus Speaker: mostly happy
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
      `product`       STRING,
      `platform`      STRING,
      `opener`        STRING,
      `aspect_roll`   INT,
      `mood_roll`     INT,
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
      'fields.product.expression'       = '#{Options.option ''Nimbus Buds'',''Nimbus Watch'',''Nimbus Speaker'',''Nimbus Pad''}',
      'fields.platform.expression'      = '#{Options.option ''web store'',''web store'',''mobile app'',''mobile app'',''marketplace'',''social''}',
      'fields.opener.expression'        = '#{Options.option ''Bought it last week.'',''Second week of using it.'',''Got this as a gift.'',''Upgraded from my old one.''}',
      'fields.aspect_roll.expression'   = '#{Number.numberBetween ''1'',''101''}',
      'fields.mood_roll.expression'     = '#{Number.numberBetween ''1'',''101''}',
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

# Each review is a neutral opener plus one sentence about one aspect: the model
# scores single-aspect reviews reliably. Half of Nimbus Watch reviews are about
# the battery and half of Nimbus Pad reviews about the price (customers write
# about what bothers them); 75% of those are bad. Everything else is 10% bad.
# Social posts are 15 points more negative: people complain in public.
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
      CAST(CURRENT_TIMESTAMP AS TIMESTAMP_LTZ(3)) AS posted_at,
      CONCAT(opener, ' ', CASE aspect
        WHEN 'battery' THEN IF(bad, battery_bad, battery_good)
        WHEN 'sound'   THEN IF(bad, sound_bad, sound_good)
        WHEN 'price'   THEN IF(bad, price_bad, price_good)
        ELSE                IF(bad, delivery_bad, delivery_good)
      END) AS review,
      FALSE AS simulated
    FROM (
      SELECT *, mood_roll <= IF(aspect = issue, 75, 10) + IF(platform = 'social', 15, 0) AS bad
      FROM (
        SELECT *,
          CASE
            WHEN issue <> 'none' AND aspect_roll <= 50 THEN issue
            WHEN MOD(aspect_roll, 4) = 0 THEN 'battery'
            WHEN MOD(aspect_roll, 4) = 1 THEN 'sound'
            WHEN MOD(aspect_roll, 4) = 2 THEN 'price'
            ELSE 'delivery'
          END AS aspect
        FROM (
          SELECT *, CASE product WHEN 'Nimbus Watch' THEN 'battery' WHEN 'Nimbus Pad' THEN 'price' ELSE 'none' END AS issue
          FROM `review_faker`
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
