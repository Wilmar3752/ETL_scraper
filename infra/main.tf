terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

locals {
  parquet_serde         = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
  parquet_input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
  parquet_output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

  athena_columns = [
    { name = "product",          type = "string" },
    { name = "price",            type = "bigint" },
    { name = "link",             type = "string" },
    { name = "years",            type = "bigint" },
    { name = "_created",         type = "date" },
    { name = "description",      type = "string" },
    { name = "color",            type = "string" },
    { name = "body_type",        type = "string" },
    { name = "fuel_type",        type = "string" },
    { name = "num_doors",        type = "bigint" },
    { name = "engine",           type = "string" },
    { name = "transmission",     type = "string" },
    { name = "image_url",        type = "string" },
    { name = "sku",              type = "string" },
    { name = "item_condition",   type = "string" },
    { name = "year",             type = "bigint" },
    { name = "version",          type = "string" },
    { name = "horsepower",       type = "string" },
    { name = "seating_capacity", type = "bigint" },
    { name = "traction_control", type = "string" },
    { name = "steering",         type = "string" },
    { name = "last_plate_digit", type = "bigint" },
    { name = "plate_parity",     type = "string" },
    { name = "single_owner",     type = "string" },
    { name = "negotiable_price", type = "string" },
    { name = "vehicle_brand",    type = "string" },
    { name = "vehicle_line",     type = "string" },
    { name = "id",               type = "bigint" },
    { name = "mileage",          type = "bigint" },
    { name = "location_city2",   type = "string" },
    { name = "location_city",    type = "string" },
    { name = "json_ld_extra",    type = "string" },
    { name = "specs_extra",      type = "string" },
    { name = "source",           type = "string" },
  ]
}

provider "aws" {
  region = var.aws_region
}

# ECR Repository
resource "aws_ecr_repository" "this" {
  name                 = var.project_name
  image_tag_mutability = "MUTABLE"
  force_delete         = true

  image_scanning_configuration {
    scan_on_push = true
  }
}

# IAM Role for Lambda
resource "aws_iam_role" "lambda" {
  name = "${var.project_name}-lambda-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "lambda.amazonaws.com"
        }
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "lambda_basic" {
  role       = aws_iam_role.lambda.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_iam_role_policy" "s3_put" {
  name = "${var.project_name}-s3-put"
  role = aws_iam_role.lambda.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = "s3:PutObject"
        Resource = "arn:aws:s3:::scraper-meli/*"
      }
    ]
  })
}

# Facebook ETL reads the ids it already stored, to skip their detail pages (see get_stored_skus)
resource "aws_iam_role_policy" "s3_get_facebook" {
  name = "${var.project_name}-s3-get-facebook"
  role = aws_iam_role.lambda.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = "arn:aws:s3:::scraper-meli/carros/data_*_facebook.parquet"
      }
    ]
  })
}

# The per-model MeLi ETLs reuse the details they already stored (see get_stored_rows)
resource "aws_iam_role_policy" "s3_get_meli_targets" {
  name = "${var.project_name}-s3-get-meli-targets"
  role = aws_iam_role.lambda.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = "arn:aws:s3:::scraper-meli/carros/data_*_meli_*.parquet"
      }
    ]
  })
}

# The Fasecolda refresh compares each download with the current guide before replacing it (src/fasecolda.py)
resource "aws_iam_role_policy" "s3_get_fasecolda" {
  name = "${var.project_name}-s3-get-fasecolda"
  role = aws_iam_role.lambda.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = "arn:aws:s3:::scraper-meli/fasecolda/fasecolda_liviano_pasajeros.parquet"
      }
    ]
  })
}

# Lambda Function
resource "aws_lambda_function" "this" {
  function_name = var.project_name
  role          = aws_iam_role.lambda.arn
  package_type  = "Image"
  image_uri     = "${aws_ecr_repository.this.repository_url}:latest"
  memory_size   = var.memory_size
  timeout       = var.timeout

  environment {
    variables = {
      SCRAPER_API_URL = var.scraper_api_url
      API_KEY         = var.api_key
      FASECOLDA_USER  = var.fasecolda_user
      FASECOLDA_PASS  = var.fasecolda_pass
    }
  }

  lifecycle {
    ignore_changes = [image_uri]
  }
}

# CloudWatch Log Group
resource "aws_cloudwatch_log_group" "lambda" {
  name              = "/aws/lambda/${var.project_name}"
  retention_in_days = 7
}

# EventBridge Schedule Rule
resource "aws_cloudwatch_event_rule" "daily" {
  name                = "${var.project_name}-daily"
  description         = "Legacy single-run trigger (all sources). Superseded by the per-source rules in local.scraper_rules; kept DISABLED so it does not double-scrape."
  schedule_expression = var.schedule_expression
  state               = "DISABLED"
}

resource "aws_cloudwatch_event_target" "lambda" {
  rule = aws_cloudwatch_event_rule.daily.name
  arn  = aws_lambda_function.this.arn
}

# ─── Athena ───────────────────────────────────────────────────────────────────

resource "aws_athena_workgroup" "this" {
  name = var.project_name

  configuration {
    result_configuration {
      output_location = "s3://scraper-meli/athena-results/"
    }
  }
}

resource "aws_glue_catalog_database" "this" {
  name = "scraper_meli"
}

resource "aws_glue_catalog_table" "carros_daily" {
  name          = "carros_daily"
  database_name = aws_glue_catalog_database.this.name

  table_type = "EXTERNAL_TABLE"

  parameters = {
    "classification" = "parquet"
  }

  storage_descriptor {
    location      = "s3://scraper-meli/carros/"
    input_format  = local.parquet_input_format
    output_format = local.parquet_output_format

    ser_de_info {
      serialization_library = local.parquet_serde
    }

    dynamic "columns" {
      for_each = local.athena_columns
      content {
        name = columns.value.name
        type = columns.value.type
      }
    }
  }
}

resource "aws_glue_catalog_table" "carros_initial" {
  name          = "carros_initial"
  database_name = aws_glue_catalog_database.this.name

  table_type = "EXTERNAL_TABLE"

  parameters = {
    "classification" = "parquet"
  }

  storage_descriptor {
    location      = "s3://scraper-meli/initial_load/"
    input_format  = local.parquet_input_format
    output_format = local.parquet_output_format

    ser_de_info {
      serialization_library = local.parquet_serde
    }

    dynamic "columns" {
      for_each = local.athena_columns
      content {
        name = columns.value.name
        type = columns.value.type
      }
    }
  }
}

# Named query con el SQL de la vista carros (carros_daily + carros_initial)
resource "aws_athena_named_query" "create_carros_view" {
  name      = "create_carros_view"
  workgroup = aws_athena_workgroup.this.name
  database  = aws_glue_catalog_database.this.name
  query     = <<-SQL
    CREATE OR REPLACE VIEW carros AS
    SELECT * FROM carros_daily
    UNION ALL
    SELECT * FROM carros_initial
  SQL
}

# ──────────────────────────────────────────────────────────────────────────────

resource "aws_lambda_permission" "eventbridge" {
  statement_id  = "AllowEventBridgeInvoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.this.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.daily.arn
}

# ─── Revista Motor (each 15 days) ────────────────────────────────────────────

resource "aws_cloudwatch_event_rule" "motor" {
  name                = "${var.project_name}-motor"
  description         = "Trigger ${var.project_name} Lambda every 15 days for Revista Motor"
  schedule_expression = "rate(15 days)"
}

resource "aws_cloudwatch_event_target" "motor" {
  rule  = aws_cloudwatch_event_rule.motor.name
  arn   = aws_lambda_function.this.arn
  input = jsonencode({ source = "motor" })
}

resource "aws_lambda_permission" "eventbridge_motor" {
  statement_id  = "AllowEventBridgeInvokeMotor"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.this.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.motor.arn
}

# ─── Per-source & targeted EV/hybrid rules ──────────────────────────────────────
# One EventBridge rule per source, each invoking the Lambda with its own `source`
# (and `target` for the EV/hybrid per-model runs). These were first created out of
# band (AWS CLI); codified here so the IaC mirrors reality. `sid` matches the live
# Lambda permission statement so a `terraform import` + apply is a no-op.
# To adopt the existing resources into state before the first apply, import each:
#   terraform import 'aws_cloudwatch_event_rule.source["meli_tesla"]' etl-scraper-meli-tesla
#   terraform import 'aws_cloudwatch_event_target.source["meli_tesla"]' etl-scraper-meli-tesla/<target-id>
#   terraform import 'aws_lambda_permission.source["meli_tesla"]' etl-scraper/events-meli-tesla
# (repeat per key; target-id from `aws events list-targets-by-rule`).
locals {
  scraper_rules = {
    meli           = { name = "etl-scraper-daily-meli",           schedule = "cron(30 3 * * ? *)", sid = "eventbridge-meli",                 input = { source = "meli" } }
    carroya        = { name = "etl-scraper-daily-carroya",        schedule = "cron(40 3 * * ? *)", sid = "eventbridge-carroya",              input = { source = "carroya" } }
    vendetunave    = { name = "etl-scraper-daily-vendetunave",    schedule = "cron(10 4 * * ? *)", sid = "eventbridge-vendetunave",          input = { source = "vendetunave" } }
    usados_renting = { name = "etl-scraper-daily-usados-renting", schedule = "cron(0 17 * * ? *)", sid = "eventbridge-usados-renting",       input = { source = "usados_renting" } }
    autocosmos     = { name = "etl-scraper-autocosmos",           schedule = "cron(0 4 * * ? *)",  sid = "AllowEventBridgeInvokeAutocosmos", input = { source = "autocosmos" } }
    autonal        = { name = "etl-scraper-autonal",              schedule = "cron(30 4 * * ? *)", sid = "AllowEventBridgeInvokeAutonal",    input = { source = "autonal" } }
    elpais         = { name = "etl-scraper-elpais",               schedule = "cron(20 4 * * ? *)", sid = "AllowEventBridgeInvokeElpais",     input = { source = "elpais" } }
    facebook       = { name = "etl-scraper-facebook",             schedule = "cron(40 4 * * ? *)", sid = "AllowEventBridgeInvokeFacebook",   input = { source = "facebook" } }
    # Monthly, the 5th at 22:00 CO: the 01:00 CO training refresh picks the new guide up
    fasecolda      = { name = "etl-scraper-fasecolda",            schedule = "cron(0 3 6 * ? *)",  sid = "AllowEventBridgeInvokeFasecolda",  input = { source = "fasecolda" } }

    # EV/hybrid targeted per-model runs (00:00–00:36 CO, 4-min apart; before training at 01:00 CO)
    meli_tesla     = { name = "etl-scraper-meli-tesla",     schedule = "cron(0 5 * * ? *)",  sid = "events-meli-tesla",     input = { source = "meli_target", target = "tesla" } }
    meli_zeekr     = { name = "etl-scraper-meli-zeekr",     schedule = "cron(4 5 * * ? *)",  sid = "events-meli-zeekr",     input = { source = "meli_target", target = "zeekr" } }
    meli_geely     = { name = "etl-scraper-meli-geely",     schedule = "cron(8 5 * * ? *)",  sid = "events-meli-geely",     input = { source = "meli_target", target = "geely" } }
    meli_byd_shark = { name = "etl-scraper-meli-byd-shark", schedule = "cron(12 5 * * ? *)", sid = "events-meli-byd-shark", input = { source = "meli_target", target = "byd-shark" } }
    meli_mg_hs     = { name = "etl-scraper-meli-mg-hs",     schedule = "cron(16 5 * * ? *)", sid = "events-meli-mg-hs",     input = { source = "meli_target", target = "mg-hs" } }
    meli_mg_mg4    = { name = "etl-scraper-meli-mg-mg4",    schedule = "cron(20 5 * * ? *)", sid = "events-meli-mg-mg4",    input = { source = "meli_target", target = "mg-mg4" } }
    meli_haval_h6  = { name = "etl-scraper-meli-haval-h6",  schedule = "cron(24 5 * * ? *)", sid = "events-meli-haval-h6",  input = { source = "meli_target", target = "haval-h6" } }
    meli_tank_300  = { name = "etl-scraper-meli-tank-300",  schedule = "cron(28 5 * * ? *)", sid = "events-meli-tank-300",  input = { source = "meli_target", target = "tank-300" } }
    meli_ora_03    = { name = "etl-scraper-meli-ora-03",    schedule = "cron(32 5 * * ? *)", sid = "events-meli-ora-03",    input = { source = "meli_target", target = "ora-03" } }
    meli_poer      = { name = "etl-scraper-meli-poer",      schedule = "cron(36 5 * * ? *)", sid = "events-meli-poer",      input = { source = "meli_target", target = "poer" } }
  }
}

resource "aws_cloudwatch_event_rule" "source" {
  for_each            = local.scraper_rules
  name                = each.value.name
  schedule_expression = each.value.schedule
}

resource "aws_cloudwatch_event_target" "source" {
  for_each = local.scraper_rules
  rule     = aws_cloudwatch_event_rule.source[each.key].name
  arn      = aws_lambda_function.this.arn
  input    = jsonencode(each.value.input)
}

resource "aws_lambda_permission" "source" {
  for_each      = local.scraper_rules
  statement_id  = each.value.sid
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.this.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.source[each.key].arn
}
