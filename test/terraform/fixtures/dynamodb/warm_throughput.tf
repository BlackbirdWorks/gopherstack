resource "aws_dynamodb_table" "provisioned" {
  name           = "{{.TableName}}"
  billing_mode   = "PROVISIONED"
  read_capacity  = 5
  write_capacity = 5
  hash_key       = "pk"

  attribute {
    name = "pk"
    type = "S"
  }

  attribute {
    name = "gk"
    type = "S"
  }

  global_secondary_index {
    name            = "gsi"
    hash_key        = "gk"
    projection_type = "ALL"
    read_capacity   = 5
    write_capacity  = 5
  }
}
