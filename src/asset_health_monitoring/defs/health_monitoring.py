"""
Tier-0 Asset Health Monitoring

This module provides a comprehensive health check that monitors all Tier-0 assets
and can be run on a schedule (e.g., start-of-day and end-of-day).

The health check examines the actual health of assets by checking:
1. Most recent materialization succeeded
2. Asset checks are passing
3. Freshness policies are satisfied (if defined)
"""

from dagster import (
    AssetExecutionContext,
    asset,
    AssetSelection,
    define_asset_job,
    ScheduleDefinition,
    AssetKey,
)
from dagster._core.events import DagsterEventType
from datetime import datetime
from typing import Dict, Tuple


def get_asset_health(context: AssetExecutionContext, asset_key: AssetKey) -> Tuple[str, Dict]:
    """
    Determines the health of an asset by checking:
    1. Latest materialization status (succeeded/failed)
    2. Asset check results (passing/failing)
    3. Freshness status (if freshness policy exists)

    Returns: (status, details) where status is "HEALTHY", "WARNING", or "UNHEALTHY"
    """
    instance = context.instance

    # Initialize status tracking
    details = {
        "materialization_status": "unknown",
        "asset_checks": [],
        "freshness_status": "unknown",
        "last_materialized": None,
    }

    has_errors = False
    has_warnings = False

    # 1. Check latest materialization
    try:
        latest_materialization = instance.get_latest_materialization_event(asset_key)

        if latest_materialization:
            details["last_materialized"] = datetime.fromtimestamp(
                latest_materialization.timestamp
            ).isoformat()
            details["materialization_status"] = "success"
        else:
            details["materialization_status"] = "never_materialized"
            has_warnings = True

    except Exception as e:
        details["materialization_status"] = f"error: {str(e)}"
        has_errors = True

    # 2. Check asset checks
    try:
        # Get all asset checks for this asset
        asset_checks_for_asset = []

        # Query recent check evaluations from event log
        records = instance.get_event_records(
            event_records_filter=None,
            limit=100,
            ascending=False,
        )

        for record in records:
            # Check that event log entry and dagster event exist
            if not record.event_log_entry or not record.event_log_entry.dagster_event:
                continue

            dagster_event = record.event_log_entry.dagster_event

            # Check if this is an asset check evaluation event
            if dagster_event.event_type == DagsterEventType.ASSET_CHECK_EVALUATION:
                # Check if this is for our asset
                if dagster_event.asset_key == asset_key:
                    check_event = dagster_event.asset_check_evaluation_data
                    check_name = check_event.check_name

                    # Skip if we already have this check
                    if any(c["check_name"] == check_name for c in asset_checks_for_asset):
                        continue

                    check_passed = check_event.passed
                    check_severity = check_event.severity if hasattr(check_event, 'severity') else None

                    check_info = {
                        "check_name": check_name,
                        "passed": check_passed,
                        "severity": str(check_severity) if check_severity else "ERROR",
                        "timestamp": datetime.fromtimestamp(record.timestamp).isoformat(),
                    }

                    asset_checks_for_asset.append(check_info)

                    if not check_passed:
                        if check_severity and str(check_severity) == "WARN":
                            has_warnings = True
                        else:
                            has_errors = True

        details["asset_checks"] = asset_checks_for_asset

    except Exception as e:
        details["asset_checks"] = [{"error": str(e)}]
        context.log.warning(f"Error checking asset checks for {asset_key}: {e}")

    # 3. Check freshness policies
    try:
        # Get asset definition to check if it has a freshness policy
        asset_graph = context.repository_def.asset_graph

        # Check if asset exists in the graph
        if asset_graph.has(asset_key):
            asset_node = asset_graph.get(asset_key)

            # Check if asset has a freshness policy
            if hasattr(asset_node, 'freshness_policy') and asset_node.freshness_policy:
                freshness_policy = asset_node.freshness_policy

                # Check if we have a recent materialization
                if latest_materialization:
                    last_updated_timestamp = latest_materialization.timestamp
                    current_time = datetime.now().timestamp()
                    lag_seconds = current_time - last_updated_timestamp

                    # Get the freshness policy windows
                    # For time_window policies, check fail_window and warn_window
                    if hasattr(freshness_policy, 'fail_window') and freshness_policy.fail_window:
                        fail_seconds = freshness_policy.fail_window.total_seconds()
                        warn_seconds = freshness_policy.warn_window.total_seconds() if freshness_policy.warn_window else None

                        if lag_seconds > fail_seconds:
                            lag_minutes = lag_seconds / 60
                            fail_minutes = fail_seconds / 60
                            details["freshness_status"] = f"stale (lag: {lag_minutes:.1f}m > fail: {fail_minutes:.1f}m)"
                            has_errors = True
                        elif warn_seconds and lag_seconds > warn_seconds:
                            lag_minutes = lag_seconds / 60
                            warn_minutes = warn_seconds / 60
                            details["freshness_status"] = f"warning (lag: {lag_minutes:.1f}m > warn: {warn_minutes:.1f}m)"
                            has_warnings = True
                        else:
                            lag_minutes = lag_seconds / 60
                            details["freshness_status"] = f"fresh (lag: {lag_minutes:.1f}m)"
                    else:
                        # Might be a cron-based policy
                        details["freshness_status"] = "policy_present"
                else:
                    details["freshness_status"] = "no_materialization"
                    has_errors = True
            else:
                details["freshness_status"] = "no_policy"
        else:
            details["freshness_status"] = "asset_not_found"

    except Exception as e:
        details["freshness_status"] = f"error: {str(e)}"
        context.log.warning(f"Error checking freshness for {asset_key}: {e}")

    # Determine overall status
    if has_errors:
        status = "UNHEALTHY"
    elif has_warnings:
        status = "WARNING"
    else:
        status = "HEALTHY"

    return status, details


@asset(
    description="Aggregated health status of all Tier-0 critical assets",
    group_name="monitoring",
)
def tier0_health_status(context: AssetExecutionContext) -> dict:
    """
    Monitors the health of all Tier-0 assets by querying the Dagster instance.

    This asset checks:
    - Latest materialization status
    - Asset check results
    - Freshness policies (if defined)

    Can be run on a schedule for start-of-day and end-of-day health reports.
    """
    context.log.info("=" * 80)
    context.log.info("TIER-0 ASSET HEALTH MONITORING REPORT")
    context.log.info("=" * 80)
    context.log.info(f"Timestamp: {datetime.now().isoformat()}")
    context.log.info("")

    # Get all Tier-0 assets from the definitions
    tier0_assets = [
        AssetKey("market_risk_data"),
        AssetKey("security_master_data"),
        AssetKey("credit_risk_data"),
        AssetKey("pair_analytics_weekly_report"),
        AssetKey("operational_risk_data"),
    ]

    health_results = {}
    unhealthy_assets = []
    warning_assets = []
    asset_details = {}

    for asset_key in tier0_assets:
        asset_name = asset_key.to_user_string()

        # Get actual health from Dagster instance
        status, details = get_asset_health(context, asset_key)

        health_results[asset_name] = status
        asset_details[asset_name] = details

        # Log status with details
        if status == "UNHEALTHY":
            unhealthy_assets.append(asset_name)
            context.log.error(f"❌ {asset_name}: {status}")

            # Log specific issues
            if details["materialization_status"] != "success":
                context.log.error(f"   └─ Materialization: {details['materialization_status']}")

            if details["freshness_status"] and not details["freshness_status"].startswith("fresh") and details["freshness_status"] != "no_policy":
                context.log.error(f"   └─ Freshness: {details['freshness_status']}")

            for check in details["asset_checks"]:
                if not check.get("passed", True):
                    context.log.error(
                        f"   └─ Check '{check['check_name']}': FAILED "
                        f"(severity: {check.get('severity', 'ERROR')})"
                    )

        elif status == "WARNING":
            warning_assets.append(asset_name)
            context.log.warning(f"⚠️  {asset_name}: {status}")

            # Log warnings
            for check in details["asset_checks"]:
                if not check.get("passed", True):
                    context.log.warning(
                        f"   └─ Check '{check['check_name']}': WARNING"
                    )

        else:
            context.log.info(f"✅ {asset_name}: {status}")

            # Log health details
            if details["last_materialized"]:
                context.log.info(f"   └─ Last materialized: {details['last_materialized']}")

            if details["freshness_status"] and details["freshness_status"].startswith("fresh"):
                context.log.info(f"   └─ Freshness: {details['freshness_status']}")

            check_count = len(details["asset_checks"])
            if check_count > 0:
                context.log.info(f"   └─ {check_count} check(s) passing")

    context.log.info("")
    context.log.info("=" * 80)
    context.log.info("SUMMARY")
    context.log.info("=" * 80)

    total_assets = len(tier0_assets)
    healthy_count = len([s for s in health_results.values() if s == "HEALTHY"])
    warning_count = len(warning_assets)
    unhealthy_count = len(unhealthy_assets)

    context.log.info(f"Total Tier-0 Assets: {total_assets}")
    context.log.info(f"Healthy: {healthy_count}")
    context.log.info(f"Warnings: {warning_count}")
    context.log.info(f"Unhealthy: {unhealthy_count}")

    if unhealthy_assets:
        context.log.error("")
        context.log.error("CRITICAL: The following assets are unhealthy:")
        for asset_name in unhealthy_assets:
            context.log.error(f"  - {asset_name}")

            # Provide specific guidance
            asset_detail = asset_details[asset_name]
            if asset_detail["materialization_status"] != "success":
                context.log.error(f"    Issue: Materialization {asset_detail['materialization_status']}")

            for check in asset_detail["asset_checks"]:
                if not check.get("passed", True):
                    context.log.error(f"    Issue: Asset check '{check['check_name']}' failed")

        context.log.error("")
        context.log.error("Action Required: Review asset health in Dagster UI")
        context.log.error("Dashboard: http://localhost:3000/asset-groups")

    if warning_assets:
        context.log.warning("")
        context.log.warning("WARNINGS: The following assets have warnings:")
        for asset_name in warning_assets:
            context.log.warning(f"  - {asset_name}")

    context.log.info("=" * 80)

    return {
        "timestamp": datetime.now().isoformat(),
        "total_assets": total_assets,
        "healthy": healthy_count,
        "warnings": warning_count,
        "unhealthy": unhealthy_count,
        "unhealthy_assets": unhealthy_assets,
        "warning_assets": warning_assets,
        "health_results": health_results,
        "asset_details": asset_details,
        "overall_status": "DEGRADED" if unhealthy_assets else ("WARNING" if warning_assets else "HEALTHY"),
    }


# Define a job that materializes the health status check
# This can be run on demand or on a schedule
tier0_health_check_job = define_asset_job(
    name="tier0_health_check_job",
    selection=AssetSelection.assets(tier0_health_status),
    description="Checks the health of all Tier-0 critical assets",
)


# Start-of-Day Health Check Schedule (8 AM)
start_of_day_health_check = ScheduleDefinition(
    name="start_of_day_health_check",
    job=tier0_health_check_job,
    cron_schedule="0 8 * * *",  # 8 AM daily
    description="Start-of-day health check for all Tier-0 assets",
)


# End-of-Day Health Check Schedule (6 PM)
end_of_day_health_check = ScheduleDefinition(
    name="end_of_day_health_check",
    job=tier0_health_check_job,
    cron_schedule="0 18 * * *",  # 6 PM daily
    description="End-of-day health check for all Tier-0 assets",
)


# Mid-Day Health Check Schedule (12 PM) - Optional additional check
mid_day_health_check = ScheduleDefinition(
    name="mid_day_health_check",
    job=tier0_health_check_job,
    cron_schedule="0 12 * * *",  # 12 PM daily
    description="Mid-day health check for all Tier-0 assets",
)


# Hourly health check - runs every hour
# This demonstrates more frequent monitoring for testing or high-criticality environments
hourly_health_check = ScheduleDefinition(
    name="hourly_health_check",
    job=tier0_health_check_job,
    cron_schedule="0 * * * *",  # Every hour on the hour
    description="Hourly health check for all Tier-0 assets",
)
