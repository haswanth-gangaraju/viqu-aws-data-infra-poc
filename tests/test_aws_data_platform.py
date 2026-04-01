"""
Tests for AWS Data Processing Infrastructure POC
VIQU AWS DevOps Engineer
"""

import pytest
from datainfra.aws_data_platform import (
    TerraformDataResourceValidator,
    AwsPipelineAutomationEngine,
    GrafanaPrometheusMonitoringSimulator,
    AwsDataResource,
    S3PartitionState,
    RdsConnectionState,
    KinesisShardState,
    PrometheusMetric,
    TerraformResourceStatus,
    PipelineOperationResult,
    AlertSeverity,
    MonitoringHealthScore,
    DriftDetectionResult,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def validator():
    return TerraformDataResourceValidator()

@pytest.fixture
def engine():
    return AwsPipelineAutomationEngine()

@pytest.fixture
def monitor():
    return GrafanaPrometheusMonitoringSimulator()


def _kinesis(rid="stream-events", shards=4):
    return AwsDataResource("aws_kinesis_stream", rid, {"shard_count": shards})

def _rds(rid="rds-data", storage=100, cls="db.r5.large", multi_az=True):
    return AwsDataResource("aws_rds_instance", rid, {
        "allocated_storage_gb": storage, "instance_class": cls, "multi_az": multi_az
    })

def _s3(rid="bucket-datalake", versioning=True, storage_class="STANDARD", public=True):
    return AwsDataResource("aws_s3_bucket", rid, {
        "versioning_enabled": versioning, "storage_class": storage_class,
        "block_public_access": public
    })

def _s3part(bucket="datalake", key="year=2026/month=04", expected=100, actual=100, schema=True):
    return S3PartitionState(bucket_name=bucket, partition_key=key,
                            expected_object_count=expected, actual_object_count=actual,
                            has_schema_file=schema)

def _rds_conn(iid="rds-main", max_c=100, active=30, waiting=0):
    return RdsConnectionState(instance_id=iid, max_connections=max_c,
                               active_connections=active, waiting_connections=waiting)

def _kinesis_state(name="events", shards=4, hot=0, rps=1000.0, target=1000.0):
    return KinesisShardState(stream_name=name, total_shards=shards, hot_shards=hot,
                             records_per_second=rps, target_records_per_second=target)

def _metric(name="pipeline_latency_ms", svc="data-processor", val=100.0, warn=500.0, crit=1000.0):
    return PrometheusMetric(metric_name=name, service_name=svc, value=val,
                            warning_threshold=warn, critical_threshold=crit)


# ---------------------------------------------------------------------------
# TerraformDataResourceValidator
# ---------------------------------------------------------------------------

class TestTerraformDataResourceValidator:
    def test_valid_kinesis(self, validator):
        report = validator.validate_resource(_kinesis(shards=4))
        assert report.status == TerraformResourceStatus.VALID

    def test_kinesis_zero_shards_invalid(self, validator):
        report = validator.validate_resource(_kinesis(shards=0))
        assert report.status == TerraformResourceStatus.INVALID

    def test_kinesis_excess_shards_invalid(self, validator):
        report = validator.validate_resource(_kinesis(shards=600))
        assert report.status == TerraformResourceStatus.INVALID

    def test_kinesis_high_shard_count_warning(self, validator):
        report = validator.validate_resource(_kinesis(shards=60))
        assert report.status == TerraformResourceStatus.WARNING

    def test_valid_rds(self, validator):
        report = validator.validate_resource(_rds())
        assert report.status == TerraformResourceStatus.VALID

    def test_rds_low_storage_invalid(self, validator):
        report = validator.validate_resource(_rds(storage=5))
        assert report.status == TerraformResourceStatus.INVALID

    def test_rds_unapproved_class_warning(self, validator):
        report = validator.validate_resource(_rds(cls="db.x2.ultralarge"))
        assert report.status == TerraformResourceStatus.WARNING

    def test_rds_no_multi_az_warning(self, validator):
        report = validator.validate_resource(_rds(multi_az=False))
        assert report.status == TerraformResourceStatus.WARNING
        assert any("multi_az" in w for w in report.warnings)

    def test_valid_s3(self, validator):
        report = validator.validate_resource(_s3())
        assert report.status == TerraformResourceStatus.VALID

    def test_s3_public_access_invalid(self, validator):
        report = validator.validate_resource(_s3(public=False))
        assert report.status == TerraformResourceStatus.INVALID
        assert any("public" in i for i in report.issues)

    def test_s3_invalid_storage_class(self, validator):
        report = validator.validate_resource(_s3(storage_class="MADE_UP"))
        assert report.status == TerraformResourceStatus.INVALID

    def test_s3_no_versioning_warning(self, validator):
        report = validator.validate_resource(_s3(versioning=False))
        assert report.status == TerraformResourceStatus.WARNING

    def test_unknown_resource_type_warning(self, validator):
        r = AwsDataResource("aws_lambda_function", "fn-processor", {})
        report = validator.validate_resource(r)
        assert report.status == TerraformResourceStatus.WARNING

    def test_iam_drift_detected(self, validator):
        result = validator.detect_iam_drift(
            ["arn:aws:iam::policy/DataReadOnly"],
            ["arn:aws:iam::policy/DataReadOnly", "arn:aws:iam::policy/AdminAccess"]
        )
        assert result == DriftDetectionResult.DRIFTED

    def test_iam_no_drift(self, validator):
        policies = ["arn:aws:iam::policy/DataReadOnly"]
        result = validator.detect_iam_drift(policies, policies)
        assert result == DriftDetectionResult.IN_SYNC

    def test_batch_validate_count(self, validator):
        resources = [_kinesis(), _rds(), _s3()]
        reports = validator.batch_validate(resources)
        assert len(reports) == 3

    def test_count_invalid(self, validator):
        resources = [_kinesis(shards=0), _rds(), _s3(public=False)]
        reports = validator.batch_validate(resources)
        assert validator.count_invalid(reports) == 2


# ---------------------------------------------------------------------------
# AwsPipelineAutomationEngine
# ---------------------------------------------------------------------------

class TestAwsPipelineAutomationEngine:
    def test_s3_partition_healthy(self, engine):
        report = engine.check_s3_partition(_s3part())
        assert report.result == PipelineOperationResult.SUCCESS

    def test_s3_missing_schema_failed(self, engine):
        report = engine.check_s3_partition(_s3part(schema=False))
        assert report.result == PipelineOperationResult.FAILED
        assert "schema" in report.reason.lower()

    def test_s3_zero_expected_warning(self, engine):
        report = engine.check_s3_partition(_s3part(expected=0, actual=0))
        assert report.result == PipelineOperationResult.WARNING

    def test_s3_high_variance_warning(self, engine):
        report = engine.check_s3_partition(_s3part(expected=100, actual=50))
        assert report.result == PipelineOperationResult.WARNING

    def test_s3_low_variance_success(self, engine):
        report = engine.check_s3_partition(_s3part(expected=100, actual=105))
        assert report.result == PipelineOperationResult.SUCCESS

    def test_rds_healthy(self, engine):
        report = engine.monitor_rds_connections(_rds_conn())
        assert report.result == PipelineOperationResult.SUCCESS

    def test_rds_critical_utilisation(self, engine):
        report = engine.monitor_rds_connections(_rds_conn(max_c=100, active=95))
        assert report.result == PipelineOperationResult.FAILED

    def test_rds_warning_utilisation(self, engine):
        report = engine.monitor_rds_connections(_rds_conn(max_c=100, active=75))
        assert report.result == PipelineOperationResult.WARNING

    def test_rds_waiting_connections_warning(self, engine):
        report = engine.monitor_rds_connections(_rds_conn(active=30, waiting=5))
        assert report.result == PipelineOperationResult.WARNING

    def test_kinesis_healthy(self, engine):
        report = engine.analyse_kinesis_shards(_kinesis_state())
        assert report.result == PipelineOperationResult.SUCCESS

    def test_kinesis_hot_shards_warning(self, engine):
        report = engine.analyse_kinesis_shards(_kinesis_state(shards=4, hot=3))
        assert report.result == PipelineOperationResult.WARNING

    def test_kinesis_insufficient_shards_warning(self, engine):
        # target 5000 rec/s but only 2 shards (need ~6)
        report = engine.analyse_kinesis_shards(_kinesis_state(shards=2, target=5000.0))
        assert report.result == PipelineOperationResult.WARNING
        assert report.recommended_shards > 2

    def test_batch_check_s3_count(self, engine):
        states = [_s3part(key=f"year=2026/month=0{i}") for i in range(1, 4)]
        reports = engine.batch_check_s3(states)
        assert len(reports) == 3

    def test_count_failed_operations(self, engine):
        reports = [
            engine.check_s3_partition(_s3part()),
            engine.check_s3_partition(_s3part(schema=False)),
            engine.check_s3_partition(_s3part()),
        ]
        assert engine.count_failed_operations(reports) == 1


# ---------------------------------------------------------------------------
# GrafanaPrometheusMonitoringSimulator
# ---------------------------------------------------------------------------

class TestGrafanaPrometheusMonitoringSimulator:
    def test_metric_ok(self, monitor):
        report = monitor.evaluate_metric(_metric(val=100.0))
        assert report.severity == AlertSeverity.OK

    def test_metric_warning(self, monitor):
        report = monitor.evaluate_metric(_metric(val=600.0, warn=500.0, crit=1000.0))
        assert report.severity == AlertSeverity.WARNING

    def test_metric_critical(self, monitor):
        report = monitor.evaluate_metric(_metric(val=1200.0, warn=500.0, crit=1000.0))
        assert report.severity == AlertSeverity.CRITICAL

    def test_metric_at_warning_threshold(self, monitor):
        report = monitor.evaluate_metric(_metric(val=500.0, warn=500.0, crit=1000.0))
        assert report.severity == AlertSeverity.WARNING

    def test_metric_at_critical_threshold(self, monitor):
        report = monitor.evaluate_metric(_metric(val=1000.0, warn=500.0, crit=1000.0))
        assert report.severity == AlertSeverity.CRITICAL

    def test_metric_less_than_comparison_ok(self, monitor):
        m = PrometheusMetric("uptime", "api", value=99.5, warning_threshold=95.0,
                             critical_threshold=90.0, comparison="LESS_THAN")
        report = monitor.evaluate_metric(m)
        assert report.severity == AlertSeverity.OK

    def test_metric_less_than_warning(self, monitor):
        m = PrometheusMetric("uptime", "api", value=93.0, warning_threshold=95.0,
                             critical_threshold=90.0, comparison="LESS_THAN")
        report = monitor.evaluate_metric(m)
        assert report.severity == AlertSeverity.WARNING

    def test_dashboard_healthy(self, monitor):
        metrics = [_metric(val=100.0), _metric(val=200.0, svc="svc-b")]
        report = monitor.evaluate_dashboard(metrics)
        assert report.score == MonitoringHealthScore.HEALTHY
        assert report.critical_count == 0

    def test_dashboard_degraded(self, monitor):
        metrics = [_metric(val=100.0), _metric(val=600.0, svc="svc-b", warn=500.0, crit=1000.0)]
        report = monitor.evaluate_dashboard(metrics)
        assert report.score == MonitoringHealthScore.DEGRADED

    def test_dashboard_critical(self, monitor):
        metrics = [_metric(val=1200.0), _metric(val=200.0, svc="svc-b")]
        report = monitor.evaluate_dashboard(metrics)
        assert report.score == MonitoringHealthScore.CRITICAL

    def test_dashboard_services_listed(self, monitor):
        metrics = [_metric(svc="svc-a"), _metric(svc="svc-b"), _metric(svc="svc-a")]
        report = monitor.evaluate_dashboard(metrics)
        assert set(report.services_evaluated) == {"svc-a", "svc-b"}

    def test_batch_evaluate_count(self, monitor):
        metrics = [_metric(svc=f"svc-{i}") for i in range(5)]
        reports = monitor.batch_evaluate(metrics)
        assert len(reports) == 5

    def test_count_alerts_by_severity(self, monitor):
        metrics = [
            _metric(val=100.0),
            _metric(val=600.0, warn=500.0, crit=1000.0),
            _metric(val=1200.0, warn=500.0, crit=1000.0),
        ]
        reports = monitor.batch_evaluate(metrics)
        assert monitor.count_alerts_by_severity(reports, AlertSeverity.OK) == 1
        assert monitor.count_alerts_by_severity(reports, AlertSeverity.WARNING) == 1
        assert monitor.count_alerts_by_severity(reports, AlertSeverity.CRITICAL) == 1
