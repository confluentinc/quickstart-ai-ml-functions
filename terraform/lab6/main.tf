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
# Source table: chat_messages
#
# NimbusCart's live support chat, one message per row. Filled by the Faker
# statement below, plus any message an attendee sends from `uv run lab6-dashboard`.
#
# - simulated marks dashboard-sent messages, so they can be told apart from
#   Faker's. AI_DETECT_PII never sees it.
# - Single bucket and no key: one ordered stream, like a chat transcript log.
# - Infinite retention ('0') for as long as the lab is deployed.
# - read-uncommitted: the Faker INSERT writes in transactions that Flink commits
#   about once a minute. Reading committed data only would hold every message,
#   including one sent from the dashboard, until that commit: up to a minute
#   instead of a couple of seconds.
# ─────────────────────────────────────────────────────────────────────────────

resource "confluent_flink_statement" "chat_messages_table" {
  organization { id = local.core.confluent_organization_id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }

  statement_name = "lab6-chat-messages-table-${local.core.random_id}"

  statement = <<-SQL
    CREATE TABLE IF NOT EXISTS `chat_messages` (
      `message_id` STRING NOT NULL,
      `chat_id`    STRING NOT NULL,
      `sent_at`    TIMESTAMP_LTZ(3) NOT NULL,
      `message`    STRING NOT NULL,
      `simulated`  BOOLEAN NOT NULL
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
# Data generator: chat_faker (Flink's built-in Faker connector, no topic)
#
# A Faker table only generates rows while a statement reads it, so the INSERT
# below keeps running for as long as the lab is deployed. Each row picks one of
# 20 message templates; templates 15-20 (30% of messages) contain PII.
# ─────────────────────────────────────────────────────────────────────────────

resource "confluent_flink_statement" "chat_faker_table" {
  organization { id = local.core.confluent_organization_id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }

  statement_name = "lab6-chat-faker-table-${local.core.random_id}"

  statement = <<-SQL
    CREATE TABLE IF NOT EXISTS `chat_faker` (
      `message_id` STRING,
      `chat_id`    STRING,
      `template`   INT,
      `first_name` STRING,
      `full_name`  STRING,
      `email`      STRING,
      `phone`      STRING,
      `street`     STRING,
      `city`       STRING,
      `card`       STRING,
      `ssn`        STRING,
      `order_no`   STRING,
      `product`    STRING
    ) WITH (
      'connector'                    = 'faker',
      'rows-per-second'              = '1',
      'fields.message_id.expression' = '#{Internet.uuid}',
      'fields.chat_id.expression'    = '#{regexify ''CH-[0-9]{5}''}',
      'fields.template.expression'   = '#{Number.numberBetween ''1'',''21''}',
      'fields.first_name.expression' = '#{Name.firstName}',
      'fields.full_name.expression'  = '#{Name.firstName} #{Name.lastName}',
      'fields.email.expression'      = '#{Name.firstName}.#{Name.lastName}@#{Options.option ''gmail.com'',''outlook.com'',''yahoo.com''}',
      'fields.phone.expression'      = '#{regexify ''[(]555[)] [0-9]{3}-[0-9]{4}''}',
      'fields.street.expression'     = '#{Address.streetAddress}',
      'fields.city.expression'       = '#{Address.city}',
      'fields.card.expression'       = '#{regexify ''4[0-9]{3} [0-9]{4} [0-9]{4} [0-9]{4}''}',
      'fields.ssn.expression'        = '#{regexify ''[1-6][0-9]{2}-[1-9][0-9]-[0-9]{4}''}',
      'fields.order_no.expression'   = '#{regexify ''NC-[0-9]{6}''}',
      'fields.product.expression'    = '#{Options.option ''running shoes'',''rain jacket'',''coffee grinder'',''desk lamp'',''yoga mat''}'
    );
  SQL

  properties    = local.flink_properties
  rest_endpoint = local.core.confluent_flink_rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }
}

resource "confluent_flink_statement" "chat_generator" {
  organization { id = local.core.confluent_organization_id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }

  statement_name = "lab6-chat-generator-${local.core.random_id}"

  statement = <<-SQL
    INSERT INTO `chat_messages`
    SELECT
      message_id,
      chat_id,
      CAST(CURRENT_TIMESTAMP AS TIMESTAMP_LTZ(3)) AS sent_at,
      CASE template
        WHEN 1  THEN CONCAT('Hi, where is my order ', order_no, '? It was due yesterday.')
        WHEN 2  THEN CONCAT('Can I change the size on order ', order_no, ' to a medium?')
        WHEN 3  THEN CONCAT('The ', product, ' arrived damaged. How do I return it?')
        WHEN 4  THEN 'Do you ship to Canada?'
        WHEN 5  THEN 'My discount code is not working at checkout.'
        WHEN 6  THEN CONCAT('Will the ', product, ' be back in stock this week?')
        WHEN 7  THEN 'Thanks, that fixed it!'
        WHEN 8  THEN 'How long do refunds take to reach my bank?'
        WHEN 9  THEN CONCAT('I was charged twice for order ', order_no, '.')
        WHEN 10 THEN CONCAT('Can I pick up order ', order_no, ' in store instead?')
        WHEN 11 THEN CONCAT('The tracking link for ', order_no, ' shows no updates.')
        WHEN 12 THEN 'What is your return policy for sale items?'
        WHEN 13 THEN CONCAT('I need an invoice for order ', order_no, ' for my company.')
        WHEN 14 THEN CONCAT('Can you cancel order ', order_no, ' please?')
        WHEN 15 THEN CONCAT('Hi, this is ', full_name, '. My card ', card, ' was charged twice for ', order_no, '.')
        WHEN 16 THEN CONCAT('Please send the receipt to ', email, ' instead.')
        WHEN 17 THEN CONCAT('You can call me back on ', phone, ', ask for ', first_name, '.')
        WHEN 18 THEN CONCAT('New delivery address: ', street, ', ', city, '. The name on the door is ', full_name, '.')
        WHEN 19 THEN CONCAT('For the credit check you asked for, my SSN is ', ssn, '.')
        ELSE         CONCAT('I am ', full_name, ', email ', email, ', and the order is ', order_no, '.')
      END AS message,
      FALSE AS simulated
    FROM `chat_faker`;
  SQL

  properties    = local.flink_properties
  rest_endpoint = local.core.confluent_flink_rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  depends_on = [
    confluent_flink_statement.chat_messages_table,
    confluent_flink_statement.chat_faker_table,
  ]
}

# The AI_DETECT_PII pipeline is intentionally not here: you run it yourself in
# the Flink SQL workspace (Lab6-Walkthrough.md), or with `uv run lab6-demo`.
