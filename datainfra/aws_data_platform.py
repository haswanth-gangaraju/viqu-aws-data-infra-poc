"""
AWS Data Processing Infrastructure POC
Demonstrates: Terraform resource validator, Python AWS automation engine,
              Grafana/Prometheus monitoring simulator — VIQU AWS DevOps Engineer role.
"""

from __future__ import annotations
from dataclasses import dataclass, field
from enum import Enum
from typing import List, Dict, Optional


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------

class TerraformResourceStatus(Enum):
    VALID = "VALID"
    WARNING = "WARNING"
    INVALID = "INVALID"


class PipelineOperationResult(Enum):
    SUCCESS = "SUCCESS"
    WARNING = "WARNING"
    FAILED = "FAILED"


class AlertSeverity(Enum):
    OK = "OK"
    WARNING = "WARNING"
    CRITICAL = "CRITICAL"


class MonitoringHealthScore(Enum):
    HEALTHY = "HEALTHY"
    DEGRADED = "DEGRADED"
    CRITICAL = "CRITICAL"


class DriftDetectionResult(Enum):
    IN_SYNC = "IN_SYNC"
    DRIFTED = "DRIFTED"


# ---------------------------------------------------------------------------
# Data classes
# ---------------------------------------------------------------------------

@dataclass
class AwsDataResource:
    resource_type: str    # e.g. "aws_kinesis_stream", "aws_rds_instance", "aws_s3_bucket"
    resource_id: str
    properties: Dict = field(default_factory=dict)


@dataclass
class TerraformValidationReport:
    status: TerraformResourceStatus
    resource_id: str
    issues: List[str] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)


@dataclass
class S3PartitionState:
    bucket_name: str
    partition_key: str           # e.g. "year=2026/month=04/day=01"
    expected_object_count: int
    actual_object_count: int
    has_schema_file: bool = True


@dataclass
class S3HealthReport:
    result: PipelineOperationResult
    bucket_name: str
    partition_key: str
    reason: str = ""


@dataclass
class RdsConnectionState:
    instance_id: str
    max_connections: int
    active_connections: int
    waiting_connections: int = 0


@dataclass
class RdsHealthReport:
    result: PipelineOperationResult
    instance_id: str
    utilisation_pct: float
    reason: str = ""


@dataclass
class KinesisShardState:
    stream_name: str
    total_shards: int
    hot_shards: int          # shards at >80% throughput capacity
    records_per_second: float
    target_records_per_second: float


@dataclass
class KinesisAnalysisReport:
    result: PipelineOperationResult
    stream_name: str
    recommended_shards: int
    reason: str = ""


@dataclass
class PrometheusMetric:
    metric_name: str
    service_name: str
    value: float
    warning_threshold: float
    critical_threshold: float
    comparison: str = "GREATER_THAN_OR_EQUAL"   # or "LESS_THAN"


@dataclass
class AlertReport:
    severity: AlertSeverity
    metric_name: str
    service_name: str
    value: float
    threshold_breached: Optional[float]
    message: str = ""


@dataclass
class DashboardHealthReport:
    score: MonitoringHealthScore
    total_metrics: int
    critical_count: int
    warning_count: int
    ok_count: int
    services_evaluated: List[str] = field(default_factory=list)


# ---------------------------------------------------------------------------
# 1. TerraformDataResourceValidator
# ---------------------------------------------------------------------------

class TerraformDataResourceValidator:
    """Validates Terraform configuration for AWS data processing infrastructure resources."""

    _KINESIS_MIN_SHARDS = 1
    _KINESIS_MAX_SHARDS = 500
    _RDS_MIN_STORAGE_GB = 20
    _VALID_RDS_CLASSES = {
        "db.t3.micro", "db.t3.small", "db.t3.medium",
        "db.r5.large", "db.r5.xlarge", "db.r6g.large",
    }
    _VALID_S3_STORAGE_CLASSES = {"STANDARD", "STANDARD_IA", "INTELLIGENT_TIERING", "GLACIER"}

    def validate_resource(self, resource: AwsDataResource) -> TerraformValidationReport:
        """Route validation by resource type."""
        if resource.resource_type == "aws_kinesis_stream":
            return self._validate_kinesis(resource)
        if resource.resource_type == "aws_rds_instance":
            return self._validate_rds(resource)
        if resource.resource_type == "aws_s3_bucket":
            return self._validate_s3(resource)
        return TerraformValidationReport(
            status=TerraformResourceStatus.WARNING,
            resource_id=resource.resource_id,
            warnings=[f"Resource type '{resource.resource_type}' has no specific validation rules"]
        )

    def _validate_kinesis(self, resource: AwsDataResource) -> TerraformValidationReport:
        issues, warnings = [], []
        shards = resource.properties.get("shard_count", 0)
        if shards < self._KINESIS_MIN_SHARDS:
            issues.append(f"Kinesis '{resource.resource_id}': shard_count {shards} < minimum {self._KINESIS_MIN_SHARDS}")
        if shards > self._KINESIS_MAX_SHARDS:
            issues.append(f"Kinesis '{resource.resource_id}': shard_count {shards} exceeds maximum {self._KINESIS_MAX_SHARDS}")
        if shards > 50:
            warnings.append(f"Kinesis '{resource.resource_id}': {shards} shards is high — verify throughput requirements and cost")
        if issues:
            return TerraformValidationReport(TerraformResourceStatus.INVALID, resource.resource_id, issues, warnings)
        if warnings:
            return TerraformValidationReport(TerraformResourceStatus.WARNING, resource.resource_id, issues, warnings)
        return TerraformValidationReport(TerraformResourceStatus.VALID, resource.resource_id)

    def _validate_rds(self, resource: AwsDataResource) -> TerraformValidationReport:
        issues, warnings = [], []
        storage = resource.properties.get("allocated_storage_gb", 0)
        instance_class = resource.properties.get("instance_class", "")
        multi_az = resource.properties.get("multi_az", False)
        if storage < self._RDS_MIN_STORAGE_GB:
            issues.append(f"RDS '{resource.resource_id}': allocated_storage_gb {storage} < minimum {self._RDS_MIN_STORAGE_GB}")
        if instance_class and instance_class not in self._VALID_RDS_CLASSES:
            warnings.append(f"RDS '{resource.resource_id}': instance_class '{instance_class}' not in approved list")
        if not multi_az:
            warnings.append(f"RDS '{resource.resource_id}': multi_az=false — consider enabling for production data stores")
        if issues:
            return TerraformValidationReport(TerraformResourceStatus.INVALID, resource.resource_id, issues, warnings)
        if warnings:
            return TerraformValidationReport(TerraformResourceStatus.WARNING, resource.resource_id, issues, warnings)
        return TerraformValidationReport(TerraformResourceStatus.VALID, resource.resource_id)

    def _validate_s3(self, resource: AwsDataResource) -> TerraformValidationReport:
        issues, warnings = [], []
        versioning = resource.properties.get("versioning_enabled", False)
        storage_class = resource.properties.get("storage_class", "STANDARD")
        public_access = resource.properties.get("block_public_access", True)
        if not public_access:
            issues.append(f"S3 '{resource.resource_id}': block_public_access=false — data bucket must block public access")
        if storage_class not in self._VALID_S3_STORAGE_CLASSES:
            issues.append(f"S3 '{resource.resource_id}': storage_class '{storage_class}' is not valid")
        if not versioning:
            warnings.append(f"S3 '{resource.resource_id}': versioning disabled — recommended for data lake buckets")
        if issues:
            return TerraformValidationReport(TerraformResourceStatus.INVALID, resource.resource_id, issues, warnings)
        if warnings:
            return TerraformValidationReport(TerraformResourceStatus.WARNING, resource.resource_id, issues, warnings)
        return TerraformValidationReport(TerraformResourceStatus.VALID, resource.resource_id)

    def detect_iam_drift(self, desired_policies: List[str], actual_policies: List[str]) -> DriftDetectionResult:
        """Detect drift between desired and actual IAM policy attachments."""
        if set(desired_policies) != set(actual_policies):
            return DriftDetectionResult.DRIFTED
        return DriftDetectionResult.IN_SYNC

    def batch_validate(self, resources: List[AwsDataResource]) -> List[TerraformValidationReport]:
        return [self.validate_resource(r) for r in resources]

    def count_invalid(self, reports: List[TerraformValidationReport]) -> int:
        return sum(1 for r in reports if r.status == TerraformResourceStatus.INVALID)


# ---------------------------------------------------------------------------
# 2. AwsPipelineAutomationEngine
# ---------------------------------------------------------------------------

class AwsPipelineAutomationEngine:
    """
    Python automation engine for AWS data pipeline operations:
    S3 partition validation, RDS connection monitoring, Kinesis shard analysis.
    """

    _RDS_WARN_UTILISATION = 0.70
    _RDS_CRIT_UTILISATION = 0.90
    _KINESIS_HOT_SHARD_RATIO = 0.5    # >50% shards hot → warning
    _S3_OBJECT_TOLERANCE = 0.1         # ±10% object count variance allowed

    def check_s3_partition(self, state: S3PartitionState) -> S3HealthReport:
        """Validate S3 partition object count and schema file presence."""
        if not state.has_schema_file:
            return S3HealthReport(
                result=PipelineOperationResult.FAILED,
                bucket_name=state.bucket_name,
                partition_key=state.partition_key,
                reason=f"Schema file missing in partition '{state.partition_key}'"
            )
        if state.expected_object_count == 0:
            return S3HealthReport(
                result=PipelineOperationResult.WARNING,
                bucket_name=state.bucket_name,
                partition_key=state.partition_key,
                reason="Expected object count is zero — verify partition configuration"
            )
        variance = abs(state.actual_object_count - state.expected_object_count) / state.expected_object_count
        if variance > self._S3_OBJECT_TOLERANCE:
            return S3HealthReport(
                result=PipelineOperationResult.WARNING,
                bucket_name=state.bucket_name,
                partition_key=state.partition_key,
                reason=f"Object count variance {variance:.0%} exceeds tolerance — expected {state.expected_object_count}, got {state.actual_object_count}"
            )
        return S3HealthReport(
            result=PipelineOperationResult.SUCCESS,
            bucket_name=state.bucket_name,
            partition_key=state.partition_key,
            reason="Partition validated successfully"
        )

    def monitor_rds_connections(self, state: RdsConnectionState) -> RdsHealthReport:
        """Assess RDS connection pool utilisation."""
        utilisation = state.active_connections / state.max_connections if state.max_connections > 0 else 0.0
        if utilisation >= self._RDS_CRIT_UTILISATION:
            return RdsHealthReport(
                result=PipelineOperationResult.FAILED,
                instance_id=state.instance_id,
                utilisation_pct=utilisation * 100,
                reason=f"CRITICAL: {state.active_connections}/{state.max_connections} connections ({utilisation:.0%}) — connection pool near exhaustion"
            )
        if utilisation >= self._RDS_WARN_UTILISATION or state.waiting_connections > 0:
            return RdsHealthReport(
                result=PipelineOperationResult.WARNING,
                instance_id=state.instance_id,
                utilisation_pct=utilisation * 100,
                reason=f"WARNING: {state.active_connections}/{state.max_connections} connections ({utilisation:.0%})"
                       + (f", {state.waiting_connections} waiting" if state.waiting_connections > 0 else "")
            )
        return RdsHealthReport(
            result=PipelineOperationResult.SUCCESS,
            instance_id=state.instance_id,
            utilisation_pct=utilisation * 100,
            reason=f"Connection pool healthy: {state.active_connections}/{state.max_connections} ({utilisation:.0%})"
        )

    def analyse_kinesis_shards(self, state: KinesisShardState) -> KinesisAnalysisReport:
        """Analyse Kinesis shard utilisation and recommend resharding if needed."""
        hot_ratio = state.hot_shards / state.total_shards if state.total_shards > 0 else 0.0
        throughput_ratio = (state.records_per_second / (state.total_shards * 1000)
                           if state.total_shards > 0 else 0.0)  # 1000 rec/s per shard capacity

        # Recommend shards based on target throughput (1000 rec/s per shard, with 20% headroom)
        recommended = max(1, int((state.target_records_per_second / 1000) * 1.2) + 1)

        if hot_ratio >= self._KINESIS_HOT_SHARD_RATIO:
            return KinesisAnalysisReport(
                result=PipelineOperationResult.WARNING,
                stream_name=state.stream_name,
                recommended_shards=recommended,
                reason=f"{state.hot_shards}/{state.total_shards} shards hot ({hot_ratio:.0%}) — recommend resharding to {recommended} shards"
            )
        if recommended > state.total_shards:
            return KinesisAnalysisReport(
                result=PipelineOperationResult.WARNING,
                stream_name=state.stream_name,
                recommended_shards=recommended,
                reason=f"Target throughput {state.target_records_per_second:.0f} rec/s requires {recommended} shards, currently {state.total_shards}"
            )
        return KinesisAnalysisReport(
            result=PipelineOperationResult.SUCCESS,
            stream_name=state.stream_name,
            recommended_shards=state.total_shards,
            reason=f"Shard count adequate: {state.total_shards} shards for {state.records_per_second:.0f} rec/s"
        )

    def batch_check_s3(self, states: List[S3PartitionState]) -> List[S3HealthReport]:
        return [self.check_s3_partition(s) for s in states]

    def count_failed_operations(self, reports: List) -> int:
        return sum(1 for r in reports if r.result == PipelineOperationResult.FAILED)


# ---------------------------------------------------------------------------
# 3. GrafanaPrometheusMonitoringSimulator
# ---------------------------------------------------------------------------

class GrafanaPrometheusMonitoringSimulator:
    """
    Simulates Grafana/Prometheus monitoring evaluation:
    metric threshold checking, alert rule engine, dashboard health scoring.
    """

    def evaluate_metric(self, metric: PrometheusMetric) -> AlertReport:
        """Evaluate a Prometheus metric against warning and critical thresholds."""
        def _breaches(value: float, threshold: float, comparison: str) -> bool:
            if comparison == "GREATER_THAN_OR_EQUAL":
                return value >= threshold
            elif comparison == "LESS_THAN":
                return value < threshold
            return False

        if _breaches(metric.value, metric.critical_threshold, metric.comparison):
            return AlertReport(
                severity=AlertSeverity.CRITICAL,
                metric_name=metric.metric_name,
                service_name=metric.service_name,
                value=metric.value,
                threshold_breached=metric.critical_threshold,
                message=f"CRITICAL: {metric.metric_name}={metric.value} breaches critical threshold {metric.critical_threshold}"
            )
        if _breaches(metric.value, metric.warning_threshold, metric.comparison):
            return AlertReport(
                severity=AlertSeverity.WARNING,
                metric_name=metric.metric_name,
                service_name=metric.service_name,
                value=metric.value,
                threshold_breached=metric.warning_threshold,
                message=f"WARNING: {metric.metric_name}={metric.value} breaches warning threshold {metric.warning_threshold}"
            )
        return AlertReport(
            severity=AlertSeverity.OK,
            metric_name=metric.metric_name,
            service_name=metric.service_name,
            value=metric.value,
            threshold_breached=None,
            message=f"OK: {metric.metric_name}={metric.value} within thresholds"
        )

    def evaluate_dashboard(self, metrics: List[PrometheusMetric]) -> DashboardHealthReport:
        """Score overall dashboard health from a set of metrics."""
        reports = [self.evaluate_metric(m) for m in metrics]
        critical = sum(1 for r in reports if r.severity == AlertSeverity.CRITICAL)
        warnings = sum(1 for r in reports if r.severity == AlertSeverity.WARNING)
        ok = sum(1 for r in reports if r.severity == AlertSeverity.OK)
        services = list({m.service_name for m in metrics})

        if critical > 0:
            score = MonitoringHealthScore.CRITICAL
        elif warnings > 0:
            score = MonitoringHealthScore.DEGRADED
        else:
            score = MonitoringHealthScore.HEALTHY

        return DashboardHealthReport(
            score=score,
            total_metrics=len(metrics),
            critical_count=critical,
            warning_count=warnings,
            ok_count=ok,
            services_evaluated=services
        )

    def batch_evaluate(self, metrics: List[PrometheusMetric]) -> List[AlertReport]:
        return [self.evaluate_metric(m) for m in metrics]

    def count_alerts_by_severity(self, reports: List[AlertReport], severity: AlertSeverity) -> int:
        return sum(1 for r in reports if r.severity == severity)
