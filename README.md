# VIQU AWS Data Processing Infrastructure POC

Demonstrates an AWS DevOps platform for data processing workloads, covering Terraform IaC resource validation, Python-based AWS pipeline automation, and Grafana/Prometheus monitoring simulation.

## What This POC Demonstrates

### Terraform Data Resource Validator (`TerraformDataResourceValidator`)
- Per-type resource validation for AWS data infrastructure:
  - Kinesis: shard count range, high-shard-count warning
  - RDS: storage minimum, approved instance classes, Multi-AZ recommendation
  - S3: public access block enforcement, storage class validation, versioning warning
- IAM policy drift detection (desired vs actual policy set comparison)
- Unknown resource types flagged as WARNING

### AWS Pipeline Automation Engine (`AwsPipelineAutomationEngine`)
- S3 partition health: schema file presence check + object count variance (±10% tolerance)
- RDS connection pool monitoring: CRITICAL ≥90%, WARNING ≥70% or waiting connections present
- Kinesis shard analysis: hot shard detection (>50% shards hot) + throughput-based shard recommendation (1000 rec/s/shard + 20% headroom)

### Grafana/Prometheus Monitoring Simulator (`GrafanaPrometheusMonitoringSimulator`)
- Metric evaluation against warning and critical thresholds (GREATER_THAN_OR_EQUAL and LESS_THAN comparisons)
- Dashboard health scoring: HEALTHY / DEGRADED / CRITICAL based on metric alert distribution
- Multi-service alert aggregation and severity counting

## Running Tests

```bash
pip install -r requirements.txt
pytest tests/ -v
```

44 tests — all passing.

## Tech Stack

- Python 3.11 · pytest · Azure Pipelines
- AWS (EC2 / RDS / Kinesis / S3 / Lambda) · Terraform · Python / boto3 · Grafana · Prometheus · Agile
