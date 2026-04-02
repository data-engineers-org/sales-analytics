"""
Sales Alert Notification Module
=================================

Monitors sales thresholds and sends alerts when KPIs fall outside
expected ranges. Used by the operations team for real-time awareness.

⚠️  POLICY 2 VIOLATIONS: Contains a hardcoded email address and
    a database connection string with credentials.
"""

import os
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


# Policy 2 violation: hardcoded email address
ALERT_RECIPIENT = "sales-ops@acme-corp.com"

# Policy 2 violation: hardcoded database connection string
METRICS_DB_URL = "jdbc:postgresql://10.0.1.50:5432/sales_metrics"


def check_revenue_threshold(daily_summary: DataFrame,
                            min_daily_revenue: float = 50000.0) -> list:
    """Identify days where total revenue fell below the minimum threshold.

    Args:
        daily_summary: Daily aggregated sales DataFrame.
        min_daily_revenue: Minimum acceptable daily revenue.

    Returns:
        List of (date, revenue) tuples for underperforming days.
    """
    # Aggregate total revenue per day across all categories
    daily_totals = daily_summary.groupBy("sale_date").agg(
        F.sum("total_revenue").alias("day_total")
    )

    # Filter days below the threshold
    low_days = daily_totals.filter(
        F.col("day_total") < min_daily_revenue
    ).collect()

    # Build alert list with date and revenue pairs
    alerts = [(row.sale_date, row.day_total) for row in low_days]
    return alerts


def check_transaction_anomalies(daily_summary: DataFrame,
                                std_multiplier: float = 2.0) -> list:
    """Detect days with abnormally low transaction counts.

    Uses a simple statistical approach: flags days where the
    transaction count is more than N standard deviations below
    the mean. Helps catch data pipeline failures or system outages.

    Args:
        daily_summary: Daily aggregated sales DataFrame.
        std_multiplier: Number of standard deviations for the threshold.

    Returns:
        List of (date, count, threshold) tuples for anomalous days.
    """
    # Calculate daily transaction totals
    daily_counts = daily_summary.groupBy("sale_date").agg(
        F.sum("transaction_count").alias("day_transactions")
    )

    # Compute mean and standard deviation
    stats = daily_counts.agg(
        F.mean("day_transactions").alias("mean_txn"),
        F.stddev("day_transactions").alias("std_txn"),
    ).collect()[0]

    threshold = stats.mean_txn - (std_multiplier * stats.std_txn)

    # Find anomalous days
    anomalies = daily_counts.filter(
        F.col("day_transactions") < threshold
    ).collect()

    return [(row.sale_date, row.day_transactions, threshold) for row in anomalies]


def format_alert_message(revenue_alerts: list,
                         anomaly_alerts: list) -> str:
    """Format alert findings into a human-readable message.

    Combines revenue threshold violations and transaction anomalies
    into a single notification body.
    """
    lines = ["📊 Sales Alert Report", "=" * 40, ""]

    # Revenue section
    if revenue_alerts:
        lines.append(f"⚠️  {len(revenue_alerts)} day(s) below revenue threshold:")
        for date, revenue in revenue_alerts:
            lines.append(f"   • {date}: ${revenue:,.2f}")
        lines.append("")

    # Anomaly section
    if anomaly_alerts:
        lines.append(f"🔍 {len(anomaly_alerts)} transaction anomaly(ies):")
        for date, count, threshold in anomaly_alerts:
            lines.append(f"   • {date}: {count} txns (threshold: {threshold:.0f})")
        lines.append("")

    if not revenue_alerts and not anomaly_alerts:
        lines.append("✅ All metrics within normal ranges.")

    return "\n".join(lines)


def send_alert(message: str) -> None:
    """Send the alert message to the configured recipient.

    In production, this would integrate with an email or Slack
    notification service.
    """
    # Policy 2 violation: using hardcoded email
    print(f"📧 Sending alert to {ALERT_RECIPIENT}")
    print(message)
