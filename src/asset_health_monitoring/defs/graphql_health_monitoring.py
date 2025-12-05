from datetime import timedelta
import json

import dagster as dg
import pandas as pd

from hooli_data_eng.defs.custom_ingest.resources import RawDataAPI
from hooli_data_eng.utils.kind_helpers import get_kind

# Define a freshness policy before 8:30PM Pacific Time
cron_policy = dg.FreshnessPolicy.cron(
    deadline_cron="30 20 * * *",
    lower_bound_delta=timedelta(hours=23),
    timezone="America/Los_Angeles",
)

# dynamically determine storage_kind based on environment
storage_kind = get_kind()


daily_partitions = dg.DailyPartitionsDefinition(start_date="2023-05-25")


def _daily_partition_seq(start, end):
    start = pd.to_datetime(start)
    end = pd.to_datetime(end)
    daily_diffs = int((end - start) / timedelta(hours=24))

    return [str(start + timedelta(hours=i)) for i in range(daily_diffs)]


@dg.asset(
    freshness_policy=cron_policy,
    partitions_def=daily_partitions,
    metadata={"partition_expr": "created_at"},
    backfill_policy=dg.BackfillPolicy.single_run(),
    kinds={"api", storage_kind},
)
def users(context, api: RawDataAPI) -> pd.DataFrame:
    """A table containing all users data"""
    # during a backfill the partition range will span multiple hours
    # during a single run the partition range will be for a single hour
    first_partition, last_partition = context.asset_partitions_time_window_for_output()
    partition_seq = _daily_partition_seq(first_partition, last_partition)
    all_users = []
    for partition in partition_seq:
        resp = api.get_users(partition)
        users = pd.read_json(resp.json())
        all_users.append(users)

    return pd.concat(all_users)


@dg.asset_check(
    asset=dg.AssetKey(["RAW_DATA", "users"]),
    description="check that users are from expected companies",
)
def check_users(context, users: pd.DataFrame):
    observed_companies = set(pd.unique(users["company"]))
    expected_companies = {"ShopMart", "SportTime", "FamilyLtd", "DiscountStore"}

    return dg.AssetCheckResult(
        passed=(set(observed_companies) == expected_companies),
        metadata={
            "result": dg.MetadataValue.md(
                f"""
                Observed the following unexpected companies:
                {list(observed_companies - expected_companies)}
            """
            )
        },
        severity=dg.AssetCheckSeverity.WARN,
    )


@dg.asset(
    freshness_policy=cron_policy,
    partitions_def=daily_partitions,
    metadata={"partition_expr": "DT"},
    retry_policy=dg.RetryPolicy(
        max_retries=3, delay=1, backoff=dg.Backoff.LINEAR, jitter=dg.Jitter.FULL
    ),
    backfill_policy=dg.BackfillPolicy.single_run(),
    kinds={"api", storage_kind},
    tags={"core_kpis": ""},
)
def orders(context, api: RawDataAPI) -> pd.DataFrame:
    """A table containing all orders that have been placed"""
    first_partition, last_partition = context.asset_partitions_time_window_for_output()
    partition_seq = _daily_partition_seq(first_partition, last_partition)
    all_orders = []
    for partition in partition_seq:
        resp = api.get_orders(partition)
        users = pd.read_json(resp.json())
        all_orders.append(users)

    all_orders_df = pd.concat(all_orders)
    all_orders_df["dt"] = pd.to_datetime(all_orders_df["dt"], unit="ms")
    return all_orders_df


raw_data_schema_checks = dg.build_column_schema_change_checks(
    assets=[
        dg.AssetKey(["RAW_DATA", "orders"]),
        dg.AssetKey(["RAW_DATA", "users"]),
    ]
)


"""
GraphQL-Based Asset Health Monitoring

This module uses Dagster's GraphQL API to query asset health status.
This is the official/supported way to query asset health in Dagster.
"""

from dagster import (
    AssetExecutionContext,
    asset,
    MetadataValue,
    AssetKey,
    Config,
)
from datetime import datetime


# GraphQL query for asset health
ASSET_HEALTH_QUERY = """
query AssetHealthQuery($assetKeys: [AssetKeyInput!]!) {
  assetsOrError(assetKeys: $assetKeys) {
    ... on AssetConnection {
      nodes {
        id
        key {
          path
          __typename
        }
        latestMaterializationTimestamp
        latestFailedToMaterializeTimestamp
        freshnessStatusChangedTimestamp
        assetHealth {
          assetHealth
          materializationStatus
          materializationStatusMetadata {
            ... on AssetHealthMaterializationDegradedPartitionedMeta {
              numMissingPartitions
              numFailedPartitions
              totalNumPartitions
              __typename
            }
            ... on AssetHealthMaterializationHealthyPartitionedMeta {
              numMissingPartitions
              totalNumPartitions
              __typename
            }
            ... on AssetHealthMaterializationDegradedNotPartitionedMeta {
              failedRunId
              __typename
            }
            __typename
          }
          assetChecksStatus
          assetChecksStatusMetadata {
            ... on AssetHealthCheckDegradedMeta {
              numFailedChecks
              numWarningChecks
              totalNumChecks
              __typename
            }
            ... on AssetHealthCheckWarningMeta {
              numWarningChecks
              totalNumChecks
              __typename
            }
            ... on AssetHealthCheckUnknownMeta {
              numNotExecutedChecks
              totalNumChecks
              __typename
            }
            __typename
          }
          freshnessStatus
          freshnessStatusMetadata {
            lastMaterializedTimestamp
            __typename
          }
          __typename
        }
        __typename
      }
      __typename
    }
    ... on PythonError {
      message
      stack
      errorChain {
        isExplicitLink
        error {
          message
          stack
          __typename
        }
        __typename
      }
      __typename
    }
    __typename
  }
}
"""


def format_timestamp(ts):
    """Format timestamp for display."""
    if ts:
        return datetime.fromtimestamp(ts / 1000).strftime("%Y-%m-%d %H:%M:%S")
    return "Never"


def get_health_emoji(health_status):
    """Get emoji for health status."""
    status_map = {
        "HEALTHY": "✅",
        "WARNING": "⚠️",
        "DEGRADED": "❌",
        "UNKNOWN": "❓",
    }
    return status_map.get(health_status, "❓")


def generate_markdown_report(assets_data, tag_key=None, tag_value=None):
    """Generate a markdown report from asset health data."""

    title = "Asset Health Report"
    if tag_key and tag_value:
        title = f"Asset Health Report ({tag_key}={tag_value})"

    report_lines = [
        f"# {title}",
        "",
        f"**Generated:** {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
        "",
        "---",
        "",
    ]

    # Summary statistics
    total_assets = len(assets_data)
    healthy_count = sum(1 for a in assets_data if a and a.get("assetHealth") and a.get("assetHealth", {}).get("assetHealth") == "HEALTHY")
    warning_count = sum(1 for a in assets_data if a and a.get("assetHealth") and a.get("assetHealth", {}).get("assetHealth") == "WARNING")
    degraded_count = sum(1 for a in assets_data if a and a.get("assetHealth") and a.get("assetHealth", {}).get("assetHealth") == "DEGRADED")

    report_lines.extend([
        "## Summary",
        "",
        f"- **Total Assets:** {total_assets}",
        f"- **Healthy:** {healthy_count} ✅",
        f"- **Warning:** {warning_count} ⚠️",
        f"- **Degraded:** {degraded_count} ❌",
        "",
        "---",
        "",
    ])

    # Asset details
    report_lines.extend([
        "## Asset Details",
        "",
    ])

    for asset_data in assets_data:
        # Skip if asset_data is None
        if asset_data is None:
            continue

        key = asset_data.get("key", {}) if asset_data else {}
        asset_path = "/".join(key.get("path", [])) if key else "Unknown"
        asset_health = asset_data.get("assetHealth") if asset_data else None

        # Handle case where assetHealth is None
        if asset_health is None:
            asset_health = {}

        overall_health = asset_health.get("assetHealth", "UNKNOWN") if asset_health else "UNKNOWN"
        emoji = get_health_emoji(overall_health)

        report_lines.extend([
            f"### {emoji} {asset_path}",
            "",
            f"**Overall Health:** {overall_health}",
            "",
        ])

        # Materialization status
        mat_status = asset_health.get("materializationStatus", "UNKNOWN")
        report_lines.append(f"**Materialization Status:** {mat_status}")

        last_mat = asset_data.get("latestMaterializationTimestamp")
        if last_mat:
            report_lines.append(f"- Last Materialized: {format_timestamp(last_mat)}")

        last_failed = asset_data.get("latestFailedToMaterializeTimestamp")
        if last_failed:
            report_lines.append(f"- Last Failed: {format_timestamp(last_failed)}")

        # Materialization metadata
        mat_meta = asset_health.get("materializationStatusMetadata")
        if mat_meta:
            typename = mat_meta.get("__typename", "")
            if "Partitioned" in typename:
                total = mat_meta.get("totalNumPartitions", 0)
                missing = mat_meta.get("numMissingPartitions", 0)
                failed = mat_meta.get("numFailedPartitions", 0)
                report_lines.append(f"- Partitions: {total - missing - failed}/{total} successful")
                if missing > 0:
                    report_lines.append(f"  - Missing: {missing}")
                if failed > 0:
                    report_lines.append(f"  - Failed: {failed}")
            elif "NotPartitioned" in typename and "Degraded" in typename:
                failed_run = mat_meta.get("failedRunId")
                if failed_run:
                    report_lines.append(f"- Failed Run ID: `{failed_run}`")

        report_lines.append("")

        # Asset checks status
        checks_status = asset_health.get("assetChecksStatus", "UNKNOWN")
        if checks_status != "UNKNOWN":
            report_lines.append(f"**Asset Checks Status:** {checks_status}")

            checks_meta = asset_health.get("assetChecksStatusMetadata")
            if checks_meta:
                total_checks = checks_meta.get("totalNumChecks", 0)
                failed_checks = checks_meta.get("numFailedChecks", 0)
                warning_checks = checks_meta.get("numWarningChecks", 0)
                not_executed = checks_meta.get("numNotExecutedChecks", 0)

                if total_checks > 0:
                    report_lines.append(f"- Total Checks: {total_checks}")
                    if failed_checks:
                        report_lines.append(f"  - Failed: {failed_checks} ❌")
                    if warning_checks:
                        report_lines.append(f"  - Warning: {warning_checks} ⚠️")
                    if not_executed:
                        report_lines.append(f"  - Not Executed: {not_executed}")

            report_lines.append("")

        # Freshness status
        freshness_status = asset_health.get("freshnessStatus", "UNKNOWN")
        if freshness_status != "UNKNOWN":
            report_lines.append(f"**Freshness Status:** {freshness_status}")

            freshness_meta = asset_health.get("freshnessStatusMetadata")
            if freshness_meta:
                last_mat_ts = freshness_meta.get("lastMaterializedTimestamp")
                if last_mat_ts:
                    report_lines.append(f"- Last Materialized: {format_timestamp(last_mat_ts)}")

            freshness_changed = asset_data.get("freshnessStatusChangedTimestamp")
            if freshness_changed:
                report_lines.append(f"- Status Changed: {format_timestamp(freshness_changed)}")

            report_lines.append("")

        report_lines.extend([
            "---",
            "",
        ])

    # Footer
    report_lines.extend([
        "",
        "## Actions Required",
        "",
    ])

    if degraded_count > 0:
        report_lines.extend([
            f"⚠️ **{degraded_count} asset(s) are degraded and require immediate attention.**",
            "",
        ])

    if warning_count > 0:
        report_lines.extend([
            f"ℹ️ **{warning_count} asset(s) have warnings that should be reviewed.**",
            "",
        ])

    if degraded_count == 0 and warning_count == 0:
        report_lines.extend([
            "✅ **All assets are healthy. No action required.**",
            "",
        ])

    report_lines.extend([
        "",
        "---",
        "",
        "*Report generated by Dagster Asset Health Monitoring*",
    ])

    return "\n".join(report_lines)


class HealthReportConfig(Config):
    """Configuration for GraphQL health report asset."""
    tag_key: str = "tier"
    tag_value: str = "tier-0"


def get_assets_by_tag(context: AssetExecutionContext, tag_key: str, tag_value: str) -> list:
    """
    Get all assets that match a specific tag.

    Args:
        context: Asset execution context
        tag_key: The tag key to filter on (e.g., "tier")
        tag_value: The tag value to match (e.g., "tier-0")

    Returns:
        List of asset keys in GraphQL format: [{"path": ["asset_name"]}, ...]
    """
    asset_graph = context.repository_def.asset_graph
    matching_assets = []

    # Iterate through all assets in the graph
    for asset_key in asset_graph.get_all_asset_keys():
        asset_node = asset_graph.get(asset_key)

        # Get tags from the asset node
        # Tags can be accessed from the asset_spec
        tags = {}
        if hasattr(asset_node, 'tags') and asset_node.tags:
            tags = asset_node.tags
        elif hasattr(asset_node, 'specs') and asset_node.specs:
            # For multi-assets or other specs
            for spec in asset_node.specs:
                if hasattr(spec, 'tags') and spec.tags:
                    tags = spec.tags
                    break

        # Check if asset has the matching tag
        if tags and tags.get(tag_key) == tag_value:
            # Convert AssetKey to GraphQL format
            matching_assets.append({
                "path": list(asset_key.path)
            })
            context.log.debug(f"Found matching asset: {asset_key}")

    return matching_assets


@asset(
    description="GraphQL-based health monitoring for assets filtered by tag with markdown report",
)
def tier0_graphql_health_report(
    context: AssetExecutionContext,
    config: HealthReportConfig,
) -> None:
    """
    Queries Dagster's GraphQL API for asset health and generates a markdown report.

    Filters assets by tag (default: tier="tier-0").

    This demonstrates the official/supported way to query asset health status.
    The generated report can be attached as metadata and used for email notifications.

    Args:
        context: Asset execution context
        config: Configuration with tag_key and tag_value (defaults to tier="tier-0")
    """

    # Get configuration from Config class
    tag_key = config.tag_key
    tag_value = config.tag_value

    context.log.info(f"Querying Dagster GraphQL API for assets with tag {tag_key}={tag_value}...")

    # Get assets matching the tag filter
    asset_keys = get_assets_by_tag(context, tag_key, tag_value)

    if not asset_keys:
        context.log.warning(f"No assets found with tag {tag_key}={tag_value}")

        empty_report = f"""# Asset Health Report - No Assets Found

**Generated:** {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}

## Summary

No assets found with tag `{tag_key}={tag_value}`.

Please verify:
1. Assets exist with the specified tag
2. Tag key and value are correct
3. Assets are defined in the repository

---

*Report generated by Dagster Asset Health Monitoring*
"""

        context.add_output_metadata({
            "report": MetadataValue.md(empty_report),
            "tag_key": tag_key,
            "tag_value": tag_value,
            "total_assets": 0,
        })
        return

    context.log.info(f"Found {len(asset_keys)} assets matching tag {tag_key}={tag_value}")

    # Execute GraphQL query using Dagster's instance
    try:
        from dagster_graphql import DagsterGraphQLClient
        import os

        # Create GraphQL client (uses local instance)
        # In production, you would configure this with your Dagster+ endpoint
        # Get hostname and port from environment variables or use defaults
        graphql_hostname = os.getenv("DAGSTER_GRAPHQL_URL", "localhost")
        token = os.environ["DAGSTER_CLOUD_API_TOKEN"]

        headers = {
        "Dagster-Cloud-Api-Token": token,
        }
        client = DagsterGraphQLClient(
            hostname=graphql_hostname,
            headers=headers,
        )

        context.log.info(f"Connecting to GraphQL API at {graphql_hostname}")

        # Execute the query
        variables = {"assetKeys": asset_keys}
        result = client._execute(ASSET_HEALTH_QUERY, variables=variables)

        context.log.info("GraphQL query executed successfully")

        # Log the GraphQL query results
        context.log.info(f"GraphQL query result: {json.dumps(result, indent=2, default=str)}")

        # Parse the response
        if result is None:
            context.log.error("GraphQL query returned None")
            raise Exception("GraphQL query returned None - check that Dagster UI is running")

        if "assetsOrError" in result:
            assets_or_error = result["assetsOrError"]

            if assets_or_error.get("__typename") == "AssetConnection":
                assets_data = assets_or_error.get("nodes", [])

                context.log.info(f"Retrieved health data for {len(assets_data)} assets")

                # Generate markdown report
                markdown_report = generate_markdown_report(assets_data, tag_key, tag_value)

                context.log.info("Generated markdown report")

                # Log summary
                healthy_count = sum(1 for a in assets_data if a and a.get("assetHealth") and a.get("assetHealth", {}).get("assetHealth") == "HEALTHY")
                warning_count = sum(1 for a in assets_data if a and a.get("assetHealth") and a.get("assetHealth", {}).get("assetHealth") == "WARNING")
                degraded_count = sum(1 for a in assets_data if a and a.get("assetHealth") and a.get("assetHealth", {}).get("assetHealth") == "DEGRADED")

                context.log.info(f"Health Summary - Healthy: {healthy_count}, Warning: {warning_count}, Degraded: {degraded_count}")

                # Attach report as metadata
                context.add_output_metadata({
                    "report": MetadataValue.md(markdown_report),
                    "tag_filter": f"{tag_key}={tag_value}",
                    "tag_key": tag_key,
                    "tag_value": tag_value,
                    "total_assets": len(assets_data),
                    "healthy_count": healthy_count,
                    "warning_count": warning_count,
                    "degraded_count": degraded_count,
                    "report_timestamp": datetime.now().isoformat(),
                    "raw_data": MetadataValue.json(assets_data),
                })
                return

            elif assets_or_error.get("__typename") == "PythonError":
                error_msg = assets_or_error.get("message", "Unknown error")
                context.log.error(f"GraphQL query returned error: {error_msg}")
                raise Exception(f"GraphQL error: {error_msg}")

        else:
            context.log.error("Unexpected GraphQL response format")
            raise Exception("Unexpected GraphQL response")

    except ImportError:
        context.log.error("dagster-graphql package not installed. Install with: pip install dagster-graphql")
        raise

    except Exception as e:
        context.log.error(f"Error querying GraphQL API: {str(e)}")

        # Return error report
        error_report = f"""# Tier-0 Asset Health Report - ERROR

**Generated:** {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}

## Error

Failed to retrieve asset health data from GraphQL API.

**Error Message:** {str(e)}

**Troubleshooting:**
1. Ensure Dagster UI is running (dg dev)
2. Verify GraphQL endpoint is accessible
3. Check that dagster-graphql is installed

---

*Report generated by Dagster Asset Health Monitoring*
"""

        context.add_output_metadata({
            "error_report": MetadataValue.md(error_report),
            "error_message": str(e),
        })
        return
