# Tier-0 Asset Health Monitoring Demo

This Dagster project demonstrates a comprehensive solution for monitoring critical (Tier-0) assets with scheduled health checks, similar to the alert policies available in Dagster+.

## Overview

This demo addresses the need for **scheduled health monitoring** of critical data assets, as an alternative to real-time alerting. It shows how to:

1. ✅ Create critical assets with health checks
2. ✅ Aggregate health status across multiple assets
3. ✅ Schedule health checks at specific times (start-of-day, end-of-day)
4. ✅ Generate comprehensive health reports
5. ✅ Link to Dagster UI for detailed investigation

## Architecture

### Tier-0 Assets

The demo includes 5 critical assets, all tagged with `tier-0` and equipped with **freshness policies** and **asset checks**:

1. **`market_risk_data`** (Group: `risk`)
   - Market risk calculations and exposure metrics
   - Freshness: Must be refreshed within 1 hour (warn at 45 min)
   - Health check: Validates VaR and risk metrics

2. **`security_master_data`** (Group: `security_master`)
   - Security reference data and pricing
   - Freshness: Must be refreshed within 30 minutes (warn at 20 min)
   - Health check: Validates completeness and data coverage

3. **`credit_risk_data`** (Group: `risk`)
   - Credit risk metrics and counterparty exposures
   - Freshness: Must be refreshed within 90 minutes (warn at 60 min)
   - Health check: Validates exposure limits

4. **`pair_analytics_weekly_report`** (Group: `reports`)
   - Weekly financial analysis report
   - Freshness: Must be refreshed within 1 week (warn at 6 days)
   - Health check: Validates report completeness

5. **`operational_risk_data`** (Group: `risk`)
   - Operational risk events and loss data
   - Freshness: Must be refreshed within 2 hours (warn at 90 min)
   - Health check: Validates risk levels

### Non-Tier-0 Assets (for comparison)

The demo also includes 3 non-critical assets to demonstrate selective monitoring:

- `historical_trends` (tier-2)
- `monthly_summary_report` (tier-3)
- `customer_segmentation` (tier-2)

**These assets are NOT monitored** by the health check system, showing that only Tier-0 assets are included in critical monitoring.

### Health Monitoring Assets

#### 1. `tier0_health_status` (Group: `monitoring`)

This asset queries the Dagster instance event log for real-time health status:

**Health Checks Performed:**
1. ✅ **Materialization Status** - Verifies assets have been successfully materialized
2. ✅ **Asset Check Results** - Validates all asset checks are passing
3. ✅ **Freshness Policies** - Ensures data is fresh according to defined policies

**Features:**
- Queries actual Dagster instance data (not simulated)
- Generates comprehensive health reports with visual indicators (✅ ❌ ⚠️)
- Provides detailed diagnostic information for failures
- Links to Dagster UI for investigation
- Returns structured health data for downstream processing

#### 2. `tier0_graphql_health_report` (Group: `monitoring`)

**NEW!** This asset uses Dagster's official GraphQL API to query asset health:

**Tag-Based Filtering:**
- Filters assets by tag (default: `tier="tier-0"`)
- Configure via run config to monitor different asset groups
- Examples:
  - Monitor Tier-0 assets: `{"tag_key": "tier", "tag_value": "tier-0"}`
  - Monitor Tier-2 assets: `{"tag_key": "tier", "tag_value": "tier-2"}`
  - Monitor by criticality: `{"tag_key": "criticality", "tag_value": "high"}`

**Health Data Retrieved:**
- Overall asset health status (HEALTHY/WARNING/DEGRADED)
- Materialization status with partition information
- Asset check status with detailed metadata
- Freshness status with timestamps
- Failed run IDs for debugging

**Features:**
- Uses official Dagster GraphQL API (supported method)
- Dynamically discovers assets based on tags
- Generates formatted markdown report attached as metadata
- Report can be used for email notifications
- Includes summary statistics and detailed breakdowns
- Provides actionable recommendations
- Full raw data available as JSON metadata

**Report Format:**
```markdown
# Tier-0 Asset Health Report

**Generated:** 2025-12-04 10:50:00

## Summary
- Total Assets: 5
- Healthy: 3 ✅
- Warning: 1 ⚠️
- Degraded: 1 ❌

## Asset Details
### ✅ market_risk_data
**Overall Health:** HEALTHY
...
```

### Scheduled Health Checks

Four schedules run the `tier0_health_check_job`:

| Schedule | Time | Cron | Description |
|----------|------|------|-------------|
| `start_of_day_health_check` | 8:00 AM | `0 8 * * *` | Morning health verification |
| `mid_day_health_check` | 12:00 PM | `0 12 * * *` | Mid-day checkpoint |
| `end_of_day_health_check` | 6:00 PM | `0 18 * * *` | End-of-day verification |
| `hourly_health_check` | Every hour | `0 * * * *` | Hourly monitoring (for high-criticality environments) |

## Running the Demo

### 1. Start the Dagster UI

```bash
uv run dg dev
```

Open http://localhost:3000

### 2. Materialize Tier-0 Assets

Navigate to the **Assets** page and materialize the following assets:

- `market_risk_data`
- `security_master_data`
- `credit_risk_data`
- `pair_analytics_weekly_report`
- `operational_risk_data`

Each asset will run its health check automatically after materialization.

### 3. Run Health Monitoring

**Option A: Event Log-Based Monitoring (`tier0_health_status`)**

1. Navigate to **Jobs** → `tier0_health_check_job`
2. Click **Launch Run**
3. View the logs to see the health report

**Option B: GraphQL-Based Monitoring (`tier0_graphql_health_report`)**

1. Ensure Dagster UI is running (`uv run dg dev`)
2. Navigate to **Assets** → `tier0_graphql_health_report`
3. Click **Materialize**
4. **(Optional) Configure tag filter:**
   - Click **Materialize** → **Config** (or click the gear icon)
   - The config uses Dagster's type-safe `Config` class with defaults:
     ```yaml
     tag_key: "tier"      # default
     tag_value: "tier-0"  # default
     ```
   - To monitor Tier-2 assets:
     ```yaml
     tag_key: "tier"
     tag_value: "tier-2"
     ```
   - To monitor by criticality:
     ```yaml
     tag_key: "criticality"
     tag_value: "high"
     ```
5. View the **Metadata** tab to see the formatted markdown report
6. The report includes:
   - Tag filter used
   - Summary statistics
   - Detailed asset health breakdowns
   - Actionable recommendations
   - Raw JSON data for further processing

**Option C: Enable Schedules**

1. Navigate to **Automation** → **Schedules**
2. Enable the schedules you want:
   - `start_of_day_health_check`
   - `end_of_day_health_check`
   - `mid_day_health_check`

3. For immediate testing, click **Test Schedule** on any schedule

### 4. View Health Report

The health monitoring run will log a report like this:

```
================================================================================
TIER-0 ASSET HEALTH MONITORING REPORT
================================================================================
Timestamp: 2025-12-04T09:37:00

✅ market_risk_data: HEALTHY
   └─ Last materialized: 2025-12-04T09:35:12
   └─ Freshness: fresh (lag: 1.8m)
   └─ 1 check(s) passing

❌ security_master_data: UNHEALTHY
   └─ Freshness: stale (lag: 45.2m > fail: 30.0m)
   └─ Check 'security_master_completeness_check': FAILED (severity: ERROR)

✅ credit_risk_data: HEALTHY
   └─ Last materialized: 2025-12-04T09:20:00
   └─ Freshness: fresh (lag: 17.0m)
   └─ 1 check(s) passing

⚠️  pair_analytics_weekly_report: WARNING
   └─ Check 'pair_analytics_report_check': WARNING

✅ operational_risk_data: HEALTHY
   └─ Last materialized: 2025-12-04T09:36:45
   └─ Freshness: fresh (lag: 0.3m)
   └─ 1 check(s) passing

================================================================================
SUMMARY
================================================================================
Total Tier-0 Assets: 5
Healthy: 3
Warnings: 1
Unhealthy: 1

CRITICAL: The following assets are unhealthy:
  - security_master_data
    Issue: Freshness stale (lag: 45.2m > fail: 30.0m)
    Issue: Asset check 'security_master_completeness_check' failed

Action Required: Review asset health in Dagster UI
Dashboard: http://localhost:3000/asset-groups
================================================================================
```

**Note:** Since health monitoring queries the actual Dagster instance, you'll only see meaningful health data **after materializing the Tier-0 assets first**. Before materialization, assets will show as "never_materialized".

## Key Features Demonstrated

### 1. Comprehensive Asset Health Monitoring

The demo monitors three dimensions of asset health:

**a) Materialization Status**
- Checks if assets have been successfully materialized
- Identifies assets that have never run
- Tracks last materialization timestamp

**b) Asset Check Results**
- Each Tier-0 asset has validation checks
- Checks validate data quality, business rules, completeness, and risk thresholds
- Supports both ERROR and WARN severity levels
- Asset checks run automatically after materialization

**c) Freshness Policies**
- Each Tier-0 asset has a freshness policy with fail and warn windows
- System calculates lag between current time and last materialization
- Automatically flags stale data (exceeded fail window)
- Provides early warnings (exceeded warn window)
- Different assets have different freshness requirements based on criticality

### 2. Real Instance Querying

The `tier0_health_status` asset demonstrates:
- Querying the Dagster instance event log for actual health data
- Retrieving latest materializations and asset check evaluations
- Accessing freshness policy definitions from the asset graph
- Processing real-time health metrics (not simulated data)

### 3. Selective Monitoring

The demo shows how to:
- Monitor only Tier-0 assets (tagged with `tier: tier-0`)
- Exclude lower-tier assets from critical monitoring
- Maintain multiple asset tiers with different monitoring strategies

### 4. Aggregated Health Reporting

The `tier0_health_status` asset provides:
- Centralized health monitoring across all Tier-0 assets
- Comprehensive reporting with visual indicators
- Actionable alerts with specific failure reasons
- Historical tracking (as a materialized asset)
- Detailed diagnostic information for debugging

### 5. Scheduled Execution

Schedules enable:
- Time-based health checks (not event-based)
- Predictable monitoring windows
- Start-of-day and end-of-day verification
- Historical health data over time

### 6. Integration with Dagster+

**This local demo shows the pattern. In Dagster+, you would add:**

```yaml
# In Dagster+ Cloud
alert_policies:
  - name: Tier-0 Health Degraded
    description: "Critical asset health monitoring failed"
    event_types:
      - ASSET_MATERIALIZATION_FAILED
    notification_service:
      email:
        email_addresses:
          - technology@example.com
    alert_targets:
      - asset_selection_target:
          asset_selection: key:"tier0_health_status"
```

This would alert when the health check job fails or when `tier0_health_status` shows degraded health.

## Extending the Demo

### Add More Tier-0 Assets

Create new assets with the `tier-0` tag:

```python
@asset(
    group_name="your_group",
    tags={"tier": "tier-0", "criticality": "high"},
)
def your_critical_asset(context: AssetExecutionContext):
    # Your asset logic
    pass

@asset_check(asset=your_critical_asset)
def your_asset_health_check(context: AssetExecutionContext):
    # Your health check logic
    pass
```

### Query Actual Asset Check Results

In production, modify `tier0_health_status` to query the Dagster instance:

```python
from dagster import get_dagster_instance

def tier0_health_status(context: AssetExecutionContext):
    instance = context.instance

    # Query actual asset check executions
    # from the Dagster event log
    # ...
```

### Add Slack/Email Notifications

Integrate with notification services:

```python
from dagster import op, RunStatusSensorContext

@run_status_sensor(
    run_status=RunStatus.FAILURE,
    monitored_jobs=[tier0_health_check_job],
)
def health_check_failure_sensor(context: RunStatusSensorContext):
    # Send Slack/email notification
    pass
```

## File Structure

```
asset-health-monitoring/
├── src/
│   └── asset_health_monitoring/
│       ├── definitions.py          # Main definitions entry point
│       └── defs/
│           ├── __init__.py         # Exports all definitions
│           ├── tier0_assets.py     # Tier-0 assets with health checks
│           └── health_monitoring.py # Health aggregation and schedules
├── pyproject.toml
└── README.md (this file)
```

## Questions This Demo Answers

### Q: Can we run health checks on a schedule instead of real-time?

**A:** Yes! This demo shows how to:
- Create a job that checks asset health
- Schedule that job at specific times (8 AM, 6 PM, etc.)
- Generate comprehensive health reports

### Q: Can we monitor multiple assets together?

**A:** Yes! The `tier0_health_status` asset demonstrates:
- Aggregating health across multiple assets
- Filtering by tags (`tier-0`)
- Generating unified reports

### Q: Can we query asset check results programmatically?

**A:** Yes! While this demo simulates it, in production you can:
- Query the Dagster instance for asset check results
- Use `context.instance` to access the event log
- Filter by asset selection and check status

### Q: How does this relate to Dagster+ alert policies?

**A:** This is complementary:
- **Dagster+ alert policies** = Real-time, event-driven alerts
- **This demo** = Scheduled, batch health checks
- Both can work together for comprehensive monitoring

## Resources

- **Dagster Asset Checks**: https://docs.dagster.io/concepts/assets/asset-checks
- **Dagster Schedules**: https://docs.dagster.io/concepts/automation/schedules
- **Dagster+ Alerts**: https://docs.dagster.io/dagster-plus/managing-deployments/alerts

## Learn More

- [Dagster Documentation](https://docs.dagster.io/)
- [Dagster University](https://courses.dagster.io/)
- [Dagster Slack Community](https://dagster.io/slack)
