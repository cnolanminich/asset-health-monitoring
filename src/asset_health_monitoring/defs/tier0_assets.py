"""
Tier-0 Critical Assets with Health Checks

These assets represent critical data infrastructure that must be monitored
for health at start-of-day and end-of-day.
"""

from dagster import (
    AssetExecutionContext,
    AssetCheckResult,
    AssetCheckSeverity,
    asset,
    asset_check,
    FreshnessPolicy,
)
import random
from datetime import datetime, timedelta


@asset(
    group_name="risk",
    tags={"tier": "tier-0", "criticality": "high"},
    description="Market risk calculations and exposure metrics",
    freshness_policy=FreshnessPolicy.time_window(
        fail_window=timedelta(hours=1),  # Fail if not refreshed within 1 hour
        warn_window=timedelta(minutes=45),  # Warn at 45 minutes
    ),
)
def market_risk_data(context: AssetExecutionContext) -> dict:
    """Critical market risk data updated daily."""
    context.log.info("Computing market risk data...")

    # Simulate risk calculations
    data = {
        "timestamp": datetime.now().isoformat(),
        "var_95": random.uniform(1000000, 5000000),
        "expected_shortfall": random.uniform(1500000, 6000000),
        "portfolio_value": random.uniform(100000000, 500000000),
        "num_positions": random.randint(50, 200),
    }

    context.log.info(f"Market risk VaR: ${data['var_95']:,.2f}")
    return data


@asset_check(asset=market_risk_data, description="Validates market risk data quality")
def market_risk_data_quality_check(context: AssetExecutionContext) -> AssetCheckResult:
    """Check that market risk data is within expected ranges."""
    # In a real scenario, we'd read the actual asset data
    # For demo purposes, we'll simulate validation

    is_healthy = random.random() > 0.1  # 90% pass rate

    if is_healthy:
        return AssetCheckResult(
            passed=True,
            metadata={
                "validation_time": datetime.now().isoformat(),
                "checks_passed": "VaR within limits, positions validated",
            }
        )
    else:
        return AssetCheckResult(
            passed=False,
            severity=AssetCheckSeverity.ERROR,
            metadata={
                "validation_time": datetime.now().isoformat(),
                "error": "VaR exceeds risk limits",
            },
            description="Market risk data failed validation checks"
        )


@asset(
    group_name="security_master",
    tags={"tier": "tier-0", "criticality": "high"},
    description="Security master data - pricing and reference data for all instruments",
    freshness_policy=FreshnessPolicy.time_window(
        fail_window=timedelta(minutes=30),  # Fail if not refreshed within 30 minutes
        warn_window=timedelta(minutes=20),  # Warn at 20 minutes
    ),
)
def security_master_data(context: AssetExecutionContext) -> dict:
    """Critical security reference data."""
    context.log.info("Updating security master data...")

    data = {
        "timestamp": datetime.now().isoformat(),
        "total_securities": random.randint(10000, 50000),
        "updated_prices": random.randint(8000, 45000),
        "missing_prices": random.randint(0, 100),
        "data_freshness_minutes": random.randint(1, 30),
    }

    context.log.info(f"Security master updated: {data['total_securities']} securities")
    return data


@asset_check(asset=security_master_data, description="Validates security master data completeness")
def security_master_completeness_check(context: AssetExecutionContext) -> AssetCheckResult:
    """Check that security master data is complete and fresh."""

    is_healthy = random.random() > 0.15  # 85% pass rate

    if is_healthy:
        return AssetCheckResult(
            passed=True,
            metadata={
                "validation_time": datetime.now().isoformat(),
                "coverage": "99.8%",
                "data_freshness": "< 15 minutes",
            }
        )
    else:
        return AssetCheckResult(
            passed=False,
            severity=AssetCheckSeverity.ERROR,
            metadata={
                "validation_time": datetime.now().isoformat(),
                "error": "Missing critical security prices",
                "coverage": "94.2%",
            },
            description="Security master data has incomplete price coverage"
        )


@asset(
    group_name="risk",
    tags={"tier": "tier-0", "criticality": "high"},
    description="Credit risk metrics and counterparty exposures",
    freshness_policy=FreshnessPolicy.time_window(
        fail_window=timedelta(minutes=90),  # Fail if not refreshed within 90 minutes
        warn_window=timedelta(hours=1),  # Warn at 60 minutes
    ),
)
def credit_risk_data(context: AssetExecutionContext) -> dict:
    """Critical credit risk data."""
    context.log.info("Computing credit risk data...")

    data = {
        "timestamp": datetime.now().isoformat(),
        "total_exposure": random.uniform(50000000, 200000000),
        "num_counterparties": random.randint(20, 100),
        "high_risk_counterparties": random.randint(0, 5),
        "avg_credit_score": random.uniform(600, 800),
    }

    context.log.info(f"Credit exposure: ${data['total_exposure']:,.2f}")
    return data


@asset_check(asset=credit_risk_data, description="Validates credit risk calculations")
def credit_risk_validation_check(context: AssetExecutionContext) -> AssetCheckResult:
    """Check that credit risk calculations are valid."""

    is_healthy = random.random() > 0.12  # 88% pass rate

    if is_healthy:
        return AssetCheckResult(
            passed=True,
            metadata={
                "validation_time": datetime.now().isoformat(),
                "exposure_within_limits": True,
                "all_counterparties_scored": True,
            }
        )
    else:
        return AssetCheckResult(
            passed=False,
            severity=AssetCheckSeverity.ERROR,
            metadata={
                "validation_time": datetime.now().isoformat(),
                "error": "Counterparty exposure exceeds limits",
            },
            description="Credit risk data shows exposures beyond thresholds"
        )


@asset(
    group_name="reports",
    tags={"tier": "tier-0", "criticality": "high"},
    description="Weekly pair analytics report for financial analysis",
    freshness_policy=FreshnessPolicy.time_window(
        fail_window=timedelta(days=7),  # Fail if not refreshed within 1 week
        warn_window=timedelta(days=6),  # Warn at 6 days
    ),
)
def pair_analytics_weekly_report(context: AssetExecutionContext) -> dict:
    """Critical weekly analytics report."""
    context.log.info("Generating pair analytics report...")

    data = {
        "timestamp": datetime.now().isoformat(),
        "report_week": datetime.now().strftime("%Y-W%U"),
        "pairs_analyzed": random.randint(50, 150),
        "opportunities_identified": random.randint(5, 25),
        "avg_correlation": random.uniform(0.3, 0.8),
    }

    context.log.info(f"Report generated for week {data['report_week']}")
    return data


@asset_check(asset=pair_analytics_weekly_report, description="Validates report completeness")
def pair_analytics_report_check(context: AssetExecutionContext) -> AssetCheckResult:
    """Check that weekly report is complete and accurate."""

    is_healthy = random.random() > 0.08  # 92% pass rate

    if is_healthy:
        return AssetCheckResult(
            passed=True,
            metadata={
                "validation_time": datetime.now().isoformat(),
                "all_sections_complete": True,
                "data_quality_score": "98%",
            }
        )
    else:
        return AssetCheckResult(
            passed=False,
            severity=AssetCheckSeverity.WARN,
            metadata={
                "validation_time": datetime.now().isoformat(),
                "error": "Some pair data incomplete",
            },
            description="Weekly report has incomplete data for some pairs"
        )


@asset(
    group_name="risk",
    tags={"tier": "tier-0", "criticality": "high"},
    description="Operational risk events and loss data",
    freshness_policy=FreshnessPolicy.time_window(
        fail_window=timedelta(hours=2),  # Fail if not refreshed within 2 hours
        warn_window=timedelta(minutes=90),  # Warn at 90 minutes
    ),
)
def operational_risk_data(context: AssetExecutionContext) -> dict:
    """Critical operational risk tracking."""
    context.log.info("Processing operational risk data...")

    data = {
        "timestamp": datetime.now().isoformat(),
        "active_incidents": random.randint(0, 5),
        "resolved_today": random.randint(0, 3),
        "total_risk_score": random.uniform(10, 50),
        "high_severity_events": random.randint(0, 2),
    }

    context.log.info(f"Operational risk score: {data['total_risk_score']:.2f}")
    return data


@asset_check(asset=operational_risk_data, description="Validates operational risk metrics")
def operational_risk_check(context: AssetExecutionContext) -> AssetCheckResult:
    """Check operational risk is within acceptable levels."""

    is_healthy = random.random() > 0.2  # 80% pass rate

    if is_healthy:
        return AssetCheckResult(
            passed=True,
            metadata={
                "validation_time": datetime.now().isoformat(),
                "risk_level": "acceptable",
                "no_critical_incidents": True,
            }
        )
    else:
        return AssetCheckResult(
            passed=False,
            severity=AssetCheckSeverity.ERROR,
            metadata={
                "validation_time": datetime.now().isoformat(),
                "error": "High severity operational incident detected",
            },
            description="Operational risk metrics indicate critical issues"
        )


# Non-Tier-0 Assets (for demonstration that health monitoring is selective)


@asset(
    group_name="analytics",
    tags={"tier": "tier-2", "criticality": "medium"},
    description="Historical trend analysis - not monitored by Tier-0 health checks",
)
def historical_trends(context: AssetExecutionContext) -> dict:
    """Non-critical analytics asset - not part of Tier-0 monitoring."""
    context.log.info("Computing historical trends...")

    data = {
        "timestamp": datetime.now().isoformat(),
        "trend_period_days": 90,
        "data_points": random.randint(1000, 5000),
    }

    context.log.info(f"Analyzed {data['data_points']} data points")
    return data


@asset(
    group_name="reporting",
    tags={"tier": "tier-3", "criticality": "low"},
    description="Monthly summary report - not monitored by Tier-0 health checks",
)
def monthly_summary_report(context: AssetExecutionContext) -> dict:
    """Non-critical reporting asset - not part of Tier-0 monitoring."""
    context.log.info("Generating monthly summary...")

    data = {
        "timestamp": datetime.now().isoformat(),
        "report_month": datetime.now().strftime("%Y-%m"),
        "sections": 5,
    }

    context.log.info(f"Report for {data['report_month']} generated")
    return data


@asset(
    group_name="analytics",
    tags={"tier": "tier-2", "criticality": "medium"},
    description="Customer segmentation analysis - not monitored by Tier-0 health checks",
)
def customer_segmentation(context: AssetExecutionContext) -> dict:
    """Non-critical analytics asset - not part of Tier-0 monitoring."""
    context.log.info("Running customer segmentation...")

    data = {
        "timestamp": datetime.now().isoformat(),
        "segments_identified": random.randint(3, 8),
        "customers_analyzed": random.randint(1000, 10000),
    }

    context.log.info(f"Identified {data['segments_identified']} customer segments")
    return data
