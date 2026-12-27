name: Load items into DynamoDB
description: Load items into DynamoDB table from a CSV file by {{ github.actor }}

on:
  workflow_dispatch:
    inputs:
      csv_path:
        description: "Path to the CSV file in the repo (term,definition columns)"
        required: true
        default: "seed-data/coffee-inventory.csv"
      project_name:
        description: "Project name prefix of the table"
        required: true
        default: "proj-ztc"
      table_base_name:
        description: "Table base name (account ID, environment and region are appended)"
        required: true
        default: "coffee-inventory"
      environment:
        description: "The environment to deploy into"
        required: true
        type: environment
      aws_region:
        description: "AWS region of the table"
        required: true
        default: "us-east-1"

permissions:
  id-token: write    # required to request the GitHub OIDC token
  contents: read     # required to check out the repository

jobs:
  config:
    name: Read environment variables
    runs-on: ubuntu-26.04
    environment: ${{ inputs.environment }}
    outputs:
      python_version: ${{ steps.read.outputs.python_version }}
      role_to_assume: ${{ steps.role.outputs.role_to_assume }}
      role_session_name: ${{ steps.role.outputs.role_session_name }}
    steps:
      - name: Read variables from environment
        id: read
        run: |
          echo "python_version=${{ vars.PYTHON_VERSION }}" >> "$GITHUB_OUTPUT"

      - name: Generate role details
        id: role
        env:
          AWS_ACCOUNT_ID: ${{ vars.AWS_ACCOUNT_ID }}
          AWS_OIDC_ROLE_NAME: ${{ vars.AWS_OIDC_ROLE_NAME }}
          RUN_ID: ${{ github.run_id }}
        run: |
          ROLE_TO_ASSUME="arn:aws:iam::${AWS_ACCOUNT_ID}:role/${AWS_OIDC_ROLE_NAME}"
          ROLE_SESSION_NAME="gha-load-dynamodb-${RUN_ID}"
          echo "role_to_assume=${ROLE_TO_ASSUME}" >> "$GITHUB_OUTPUT"
          echo "role_session_name=${ROLE_SESSION_NAME}" >> "$GITHUB_OUTPUT"
          {
            echo "## AWS role details"
            echo ""
            echo "| Name | Value |"
            echo "| --- | --- |"
            echo "| role-to-assume | \`${ROLE_TO_ASSUME}\` |"
            echo "| role-session-name | \`${ROLE_SESSION_NAME}\` |"
          } >> "$GITHUB_STEP_SUMMARY"

  load:
    name: Batch-write CSV to DynamoDB
    needs: config
    runs-on: ubuntu-26.04
    environment: ${{ inputs.environment }}   # optional: gate with environment protection rules
    steps:
      - name: Configure AWS credentials via OIDC
        uses: aws-actions/configure-aws-credentials@v6
        with:
          role-to-assume: ${{ needs.config.outputs.role_to_assume }}
          role-session-name: ${{ needs.config.outputs.role_session_name }}
          aws-region: ${{ inputs.aws_region }}

      - name: Check out repository
        uses: actions/checkout@v7.0.1

      - name: Set up Python
        uses: actions/setup-python@v7
        with:
          python-version: ${{ needs.config.outputs.python_version }}
          cache: pip

      - name: Install dependencies
        run: pip install boto3

      - name: Generate DynamoDB table name
        id: table
        env:
          PROJECT_NAME: ${{ inputs.project_name }}
          TABLE_BASE_NAME: ${{ inputs.table_base_name }}
          ENVIRONMENT: ${{ inputs.environment }}
          AWS_REGION: ${{ inputs.aws_region }}
        run: |
          ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
          TABLE_NAME="${PROJECT_NAME}-${TABLE_BASE_NAME}-${ACCOUNT_ID}-${ENVIRONMENT}-${AWS_REGION}"
          TABLE_JSON=$(jq -cn --arg table_name "${TABLE_NAME}" --arg environment "${ENVIRONMENT}" \
            '{table_name: $table_name, environment: $environment}')
          echo "table_name=${TABLE_NAME}" >> "$GITHUB_OUTPUT"
          echo "table_json=${TABLE_JSON}" >> "$GITHUB_OUTPUT"
          echo "Target table: ${TABLE_NAME}"
          echo "Table JSON: ${TABLE_JSON}"
          {
            echo "## DynamoDB table"
            echo ""
            echo "| Name | Value |"
            echo "| --- | --- |"
            echo "| table-name | \`${TABLE_NAME}\` |"
          } >> "$GITHUB_STEP_SUMMARY"

      - name: Run CSV to DynamoDB loader
        env:
          CSV_PATH: ${{ inputs.csv_path }}
          TABLE_NAME: ${{ steps.table.outputs.table_name }}
          AWS_REGION: ${{ inputs.aws_region }}
        run: >
          python3 seed-data/csv-to-dynamodb-json.py
          "${CSV_PATH}"
          "${TABLE_NAME}"
          --region "${AWS_REGION}"
          --json items.json

      - name: Upload generated JSON
        if: always()
        uses: actions/upload-artifact@v7.0.2
        with:
          name: dynamodb-items
          path: items.json
          if-no-files-found: ignore
