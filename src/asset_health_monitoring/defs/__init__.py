"""
Dagster definitions for Tier-0 Asset Health Monitoring Demo
"""

from .tier0_assets import (
    market_risk_data,
    market_risk_data_quality_check,
    security_master_data,
    security_master_completeness_check,
    credit_risk_data,
    credit_risk_validation_check,
    pair_analytics_weekly_report,
    pair_analytics_report_check,
    operational_risk_data,
    operational_risk_check,
    # Non-Tier-0 assets
    historical_trends,
    monthly_summary_report,
    customer_segmentation,
)

from .health_monitoring import (
    tier0_health_status,
    tier0_health_check_job,
    start_of_day_health_check,
    end_of_day_health_check,
    mid_day_health_check,
    hourly_health_check,
)

from .graphql_health_monitoring import (
    tier0_graphql_health_report,
)

__all__ = [
    # Tier-0 Assets
    "market_risk_data",
    "market_risk_data_quality_check",
    "security_master_data",
    "security_master_completeness_check",
    "credit_risk_data",
    "credit_risk_validation_check",
    "pair_analytics_weekly_report",
    "pair_analytics_report_check",
    "operational_risk_data",
    "operational_risk_check",
    # Non-Tier-0 Assets
    "historical_trends",
    "monthly_summary_report",
    "customer_segmentation",
    # Health Monitoring
    "tier0_health_status",
    "tier0_health_check_job",
    "start_of_day_health_check",
    "end_of_day_health_check",
    "mid_day_health_check",
    "hourly_health_check",
    # GraphQL Health Monitoring
    "tier0_graphql_health_report",
]
