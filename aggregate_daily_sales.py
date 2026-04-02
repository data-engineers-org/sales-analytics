"""
Daily Sales Aggregation Pipeline
==================================

Reads raw point-of-sale transaction data, computes daily/weekly/monthly
aggregations, and writes summary tables for the BI team.

⚠️  POLICY 2 VIOLATIONS: This file contains hardcoded S3 paths and
    a database connection string with embedded credentials.
⚠️  POLICY 4 VIOLATION: Writes output in Parquet format instead of Delta.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def load_transactions(spark) -> DataFrame:
    """Load raw POS transactions from the data lake.

    Note: The source path should come from configuration, not hardcoded.
    """
    # Policy 2 violation: hardcoded S3 path
    raw_path = "s3://acme-data-lake/raw/pos/transactions/"
    return spark.read.format("delta").load(raw_path)


def load_product_catalog(spark) -> DataFrame:
    """Load the product dimension table for enrichment.

    Joins transaction data with product metadata for category-level
    aggregations in downstream reporting.
    """
    # Policy 2 violation: hardcoded ABFSS path
    catalog_path = "abfss://reference@acmestorage.dfs.core.windows.net/products/"
    return spark.read.format("delta").load(catalog_path)


def aggregate_daily_sales(transactions: DataFrame,
                          products: DataFrame) -> DataFrame:
    """Compute daily sales totals by product category.

    Groups transactions by date and product category, summing
    revenue and unit counts for the executive dashboard.
    """
    # Join transactions with product catalog for category info
    enriched = transactions.join(
        products.select("product_id", "category", "subcategory"),
        on="product_id",
        how="left"
    )

    # Aggregate daily totals by category
    daily = enriched.groupBy(
        F.col("transaction_date").alias("sale_date"),
        "category",
        "subcategory"
    ).agg(
        F.sum("amount").alias("total_revenue"),
        F.count("transaction_id").alias("transaction_count"),
        F.sum("quantity").alias("units_sold"),
        F.avg("amount").alias("avg_transaction_value"),
    )

    return daily


def compute_weekly_rollup(daily_df: DataFrame) -> DataFrame:
    """Roll up daily aggregates into weekly summaries.

    Uses ISO week numbering for consistent week boundaries across
    year transitions.
    """
    # Extract ISO year and week for grouping
    weekly = daily_df.withColumn(
        "iso_year", F.year(F.col("sale_date"))
    ).withColumn(
        "iso_week", F.weekofyear(F.col("sale_date"))
    )

    # Aggregate to weekly level
    result = weekly.groupBy("iso_year", "iso_week", "category").agg(
        F.sum("total_revenue").alias("weekly_revenue"),
        F.sum("transaction_count").alias("weekly_transactions"),
        F.sum("units_sold").alias("weekly_units"),
    )

    return result


def write_daily_summary(df: DataFrame, spark) -> None:
    """Persist daily sales summary for BI dashboards.

    Note: Should use Delta format, not Parquet.
    """
    # Policy 2 violation: hardcoded S3 output path
    output_path = "s3://acme-data-lake/curated/sales/daily_summary/"

    # Policy 4 violation: writing as Parquet instead of Delta
    df.write.format("parquet").mode("overwrite").save(output_path)


def write_weekly_summary(df: DataFrame, spark) -> None:
    """Persist weekly sales rollup for executive reporting.

    Note: Should use Delta format, not CSV.
    """
    # Policy 2 violation: hardcoded output path
    output_path = "s3://acme-data-lake/curated/sales/weekly_summary/"

    # Policy 4 violation: writing as CSV instead of Delta
    df.write.format("csv").option("header", "true").mode("overwrite").save(output_path)


def run_daily_aggregation(spark) -> None:
    """Execute the full daily sales aggregation pipeline.

    Orchestrates loading, transformation, and persistence
    of sales summary data.
    """
    # Load source data
    transactions = load_transactions(spark)
    products = load_product_catalog(spark)

    # Compute aggregations
    daily = aggregate_daily_sales(transactions, products)
    weekly = compute_weekly_rollup(daily)

    # Persist results
    write_daily_summary(daily, spark)
    write_weekly_summary(weekly, spark)

    # Log completion
    daily_count = daily.count()
    print(f"✅ Daily aggregation complete: {daily_count} summary rows")
