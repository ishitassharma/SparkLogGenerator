"""
E-Commerce Log Analysis using PySpark
======================================
Performs the following analyses on e-commerce session log data:
 
1. By User   - Total count of distinct users (at day level)
2. By Item   - Total items purchased (at day level)
                Total items added to cart but not purchased (at day level)
3. By Session - Total sessions where user logged-in and logged out without purchase (at day level)
4. By Country - Total items purchased (at day level)
                Total sessions where user logged-in and logged out without purchase (at day level)
 
All analyses are filtered to the last N days (provided as a command-line argument).
Results are written to individual text files in an output directory.
 
Usage:
    spark-submit log_analysis.py <N_DAYS>
    python log_analysis.py <N_DAYS>
 
Example:
    python log_analysis.py 7
"""
 
import os
import sys
from datetime import datetime, timedelta
 
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
)
from pyspark.sql.window import Window
from pyspark.storagelevel import StorageLevel
 
 
# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
 
# Input / Output paths (relative to the script location)
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
LOG_FILE = os.path.join(SCRIPT_DIR, "logs_output", "logs.json")
COUNTRY_CSV = os.path.join(SCRIPT_DIR, "country.csv")
OUTPUT_DIR = os.path.join(SCRIPT_DIR, "analysis_output")
 
# Event URL constants (matching the log generator)
URL_LOGIN = "/login"
URL_LOGOUT = "/logout"
URL_VIEW_ITEM = "/view-item"
URL_ADD_TO_CART = "/add-item-to-cart"
URL_PURCHASE = "/purchase"
 
 
# ---------------------------------------------------------------------------
# Helper Functions
# ---------------------------------------------------------------------------
 
def parse_args():
    """Parse and validate command-line arguments."""
    if len(sys.argv) < 2:
        print("Usage: python log_analysis.py <N_DAYS>")
        print("  N_DAYS : Analyse the last N days of data.")
        sys.exit(1)
    try:
        n_days = int(sys.argv[1])
        if n_days <= 0:
            raise ValueError
    except ValueError:
        print(f"ERROR: N_DAYS must be a positive integer, got '{sys.argv[1]}'")
        sys.exit(1)
    return n_days
 
 
def setup_windows_hadoop():
    import urllib.request
    os.environ['PYSPARK_PYTHON'] = sys.executable
    os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable
    
    if os.name == 'nt':
        hadoop_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'hadoop_temp')
        bin_dir = os.path.join(hadoop_dir, 'bin')
        os.makedirs(bin_dir, exist_ok=True)
        os.environ['HADOOP_HOME'] = hadoop_dir
        
        if bin_dir not in os.environ.get('PATH', ''):
            os.environ['PATH'] = bin_dir + os.pathsep + os.environ.get('PATH', '')
        
        winutils_url = "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.2.0/bin/winutils.exe"
        hadoop_dll_url = "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.2.0/bin/hadoop.dll"
        
        try:
            if not os.path.exists(os.path.join(bin_dir, 'winutils.exe')):
                urllib.request.urlretrieve(winutils_url, os.path.join(bin_dir, 'winutils.exe'))
            if not os.path.exists(os.path.join(bin_dir, 'hadoop.dll')):
                urllib.request.urlretrieve(hadoop_dll_url, os.path.join(bin_dir, 'hadoop.dll'))
        except Exception as e:
            pass

def create_spark_session():
    """Create and return a SparkSession configured for local execution."""
    setup_windows_hadoop()
    return (
        SparkSession.builder
        .appName("ECommerceLogAnalysis")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")      # sensible default for local
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", os.path.join(os.path.dirname(os.path.abspath(__file__)), "spark-warehouse"))
        .enableHiveSupport()
        .getOrCreate()
    )
 
 
def load_logs(spark):
    """
    Load the JSON log file into a Spark DataFrame.
    """
    # Using spark.table instead of spark.read.json.
    # Advantages:
    # - Schema is automatically inferred from Parquet metadata.
    # - Partition metadata (date) is natively understood by Spark.
    # - Hive table metadata integration simplifies reading bucketed/partitioned data.
    df = spark.table("ecommerce_logs")
 
    # Recreate event_ts for fine-grained timestamp operations if needed
    # Note: 'date' already exists as a physical partition column!
    df = (
        df
        .withColumn(
            "event_ts",
            F.to_timestamp(F.col("datetime"), "yyyy-MM-dd HH:mm:ss.SSS"),
        )
    )
    return df
 
 
def load_country_lookup(spark):
    """
    Load country.csv and build a normalised country lookup.
    Maps every country name variant back to its canonical country_id.
    """
    schema = StructType([
        StructField("country_id", StringType(), True),
        StructField("country_name", StringType(), True),
    ])
    return spark.read.csv(COUNTRY_CSV, header=False, schema=schema)
 
 
def filter_last_n_days(df, n_days):
    """
    Keep only events whose `date` falls within the last N days
    relative to the *maximum date present in the dataset*.
    (Using dataset-relative max date makes the filter meaningful
    even when the dataset contains historical data.)
    """
    max_date_row = df.agg(F.max("date").alias("max_date")).collect()[0]
    max_date = max_date_row["max_date"]
    if max_date is None:
        print("WARNING: No valid dates found in the log data.")
        return df
 
    cutoff = max_date - timedelta(days=n_days - 1)  # inclusive of the max date
    print(f"Date range: {cutoff} to {max_date}  (last {n_days} day(s))")
    return df.filter(F.col("date") >= F.lit(cutoff))
 
 
def write_result(name, header, rows):
    """
    Write analysis results to a text file.
 
    Parameters
    ----------
    name : str
        Logical name used as the output filename (e.g. 'by_user_distinct_users').
    header : str
        Column header line.
    rows : list[str]
        One string per result row.
    """
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    filepath = os.path.join(OUTPUT_DIR, f"{name}.txt")
    with open(filepath, "w", encoding="utf-8") as f:
        f.write(f"{'=' * 70}\n")
        f.write(f"  Analysis: {name}\n")
        f.write(f"  Generated at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        f.write(f"{'=' * 70}\n\n")
        f.write(header + "\n")
        f.write("-" * len(header) + "\n")
        for row in rows:
            f.write(row + "\n")
        f.write(f"\nTotal rows: {len(rows)}\n")
    print(f"  -> Written: {filepath}")
 
 
# ---------------------------------------------------------------------------
# Analysis Functions
# ---------------------------------------------------------------------------
 
def analyse_by_user(df):
    """
    Use Case 1 — By User
    Total count of distinct users at day level.
    """
    print("\n[1/5] By User — Distinct user count per day")
    result = (
        df
        .groupBy("date")
        .agg(F.countDistinct("userid").alias("distinct_users"))
        .orderBy("date")
    )
    rows_collected = result.collect()
    header = f"{'Date':<15} {'Distinct Users':>15}"
    rows = [f"{str(r['date']):<15} {r['distinct_users']:>15}" for r in rows_collected]
    write_result("by_user_distinct_users", header, rows)
    result.show(truncate=False)
 
 
def analyse_by_item_purchased(df):
    """
    Use Case 2a — By Item
    Total items purchased at day level.
    A purchase event is identified by url == '/purchase'.
    """
    print("\n[2/5] By Item — Total items purchased per day")
    result = (
        df
        .filter(F.col("url") == URL_PURCHASE)
        .groupBy("date")
        .agg(F.count("*").alias("total_purchased"))
        .orderBy("date")
    )
    rows_collected = result.collect()
    header = f"{'Date':<15} {'Total Purchased':>16}"
    rows = [f"{str(r['date']):<15} {r['total_purchased']:>16}" for r in rows_collected]
    write_result("by_item_total_purchased", header, rows)
    result.show(truncate=False)
 
 
def get_session_stats(df):
    """
    Centralize session aggregations into a single DataFrame.
    Avoids repeated scans, shuffles, and aggregation work across multiple analysis functions.
   
    Optimization Note:
    - sessionid bucketing may help reduce shuffle overhead and improve data locality
      for session-centric analytics workloads like this, especially during repeated
      session-level aggregations and joins.
    - Local Spark mode may only show modest performance improvements compared
      to a distributed cluster, but the architecture is production-aligned.
    """
    return (
        df
        .groupBy("date", "sessionid")
        .agg(
            F.first("country_id").alias("country_id"),
            F.min("event_ts").alias("start_time"),
            F.max("event_ts").alias("end_time"),
            F.count("*").alias("total_events"),
            F.sum(F.when(F.col("url") == URL_VIEW_ITEM, 1).otherwise(0)).alias("views"),
            F.sum(F.when(F.col("url") == URL_ADD_TO_CART, 1).otherwise(0)).alias("cart_adds"),
            F.sum(F.when(F.col("url") == URL_PURCHASE, 1).otherwise(0)).alias("purchases"),
            F.sum(F.when(F.col("url") == URL_LOGIN, 1).otherwise(0)).alias("has_login"),
            F.sum(F.when(F.col("url") == URL_LOGOUT, 1).otherwise(0)).alias("has_logout")
        )
    )
 
def analyse_by_item_cart_not_purchased(session_stats):
    """
    Use Case 2b — By Item
    Total items added to cart but NOT purchased at day level.
    """
    print("\n[3/5] By Item — Items added to cart but not purchased per day")
 
    # Keep sessions that had cart adds but NO purchase
    not_purchased = (
        session_stats
        .filter((F.col("cart_adds") > 0) & (F.col("purchases") == 0))
        .groupBy("date")
        .agg(F.sum("cart_adds").alias("cart_not_purchased"))
        .orderBy("date")
    )
 
    rows_collected = not_purchased.collect()
    header = f"{'Date':<15} {'Cart (Not Purchased)':>21}"
    rows = [f"{str(r['date']):<15} {r['cart_not_purchased']:>21}" for r in rows_collected]
    write_result("by_item_cart_not_purchased", header, rows)
    not_purchased.show(truncate=False)
 
 
def analyse_by_session_no_purchase(session_stats):
    """
    Use Case 3 — By Session
    Total number of sessions where the user logged in AND logged out
    WITHOUT making a purchase, at day level.
    """
    print("\n[4/5] By Session — Login + Logout without purchase per day")
 
    no_purchase_sessions = (
        session_stats
        .filter(
            (F.col("has_login") > 0)
            & (F.col("has_logout") > 0)
            & (F.col("purchases") == 0)
        )
        .groupBy("date")
        .agg(F.count("sessionid").alias("sessions_no_purchase"))
        .orderBy("date")
    )
 
    rows_collected = no_purchase_sessions.collect()
    header = f"{'Date':<15} {'Sessions (No Purchase)':>23}"
    rows = [f"{str(r['date']):<15} {r['sessions_no_purchase']:>23}" for r in rows_collected]
    write_result("by_session_no_purchase", header, rows)
    no_purchase_sessions.show(truncate=False)
 
 
def analyse_by_country(df_normalised, session_stats):
    """
    Use Case 4 — By Country
    4a. Total items purchased at day level, grouped by country.
    4b. Total sessions (login + logout, no purchase) at day level, grouped by country.
 
    Country names are normalised using the country.csv lookup so that
    variants like 'US', 'USA', 'United States' map to the same country_id.
    """
    print("\n[5a/5] By Country — Total items purchased per day")
 
    # 4a — Purchases by country per day
    purchases_by_country = (
        df_normalised
        .filter(F.col("url") == URL_PURCHASE)
        .groupBy("date", "country_id")
        .agg(F.count("*").alias("total_purchased"))
        .orderBy("date", "country_id")
    )
 
    rows_collected = purchases_by_country.collect()
    header = f"{'Date':<15} {'Country ID':>12} {'Total Purchased':>16}"
    rows = [
        f"{str(r['date']):<15} {str(r['country_id']):>12} {r['total_purchased']:>16}"
        for r in rows_collected
    ]
    write_result("by_country_total_purchased", header, rows)
    purchases_by_country.show(truncate=False)
 
    # 4b — Sessions with login+logout but no purchase, by country per day
    print("\n[5b/5] By Country — Sessions with no purchase per day")
 
    no_purchase_by_country = (
        session_stats
        .filter(
            (F.col("has_login") > 0)
            & (F.col("has_logout") > 0)
            & (F.col("purchases") == 0)
        )
        .groupBy("date", "country_id")
        .agg(F.count("sessionid").alias("sessions_no_purchase"))
        .orderBy("date", "country_id")
    )
 
    rows_collected = no_purchase_by_country.collect()
    header = f"{'Date':<15} {'Country ID':>12} {'Sessions (No Purchase)':>23}"
    rows = [
        f"{str(r['date']):<15} {str(r['country_id']):>12} {r['sessions_no_purchase']:>23}"
        for r in rows_collected
    ]
    write_result("by_country_sessions_no_purchase", header, rows)
    no_purchase_by_country.show(truncate=False)
 
def analyse_funnel_stages(session_stats):
    """
    Use Case: Funnel Analytics
    Calculate the daily count of distinct sessions that reach each stage.
    """
    print("\n[Funnel] By Session — Funnel Stages per day")
    result = (
        session_stats
        .groupBy("date")
        .agg(
            F.sum(F.when(F.col("has_login") > 0, 1).otherwise(0)).alias("login_sessions"),
            F.sum(F.when(F.col("views") > 0, 1).otherwise(0)).alias("view_sessions"),
            F.sum(F.when(F.col("cart_adds") > 0, 1).otherwise(0)).alias("cart_sessions"),
            F.sum(F.when(F.col("purchases") > 0, 1).otherwise(0)).alias("purchase_sessions"),
            F.sum(F.when(F.col("has_logout") > 0, 1).otherwise(0)).alias("logout_sessions")
        )
        .orderBy("date")
    )
    rows_collected = result.collect()
    header = f"{'Date':<15} {'Login':>10} {'View':>10} {'Cart':>10} {'Purchase':>10} {'Logout':>10}"
    rows = [
        f"{str(r['date']):<15} {r['login_sessions']:>10} {r['view_sessions']:>10} {r['cart_sessions']:>10} {r['purchase_sessions']:>10} {r['logout_sessions']:>10}"
        for r in rows_collected
    ]
    write_result("by_funnel_stages", header, rows)
    result.show(truncate=False)
 
def analyse_top_sessions(session_stats):
    """
    Use Case: Top Active Sessions
    Extract the top 100 most active sessions ordered by total_events DESC, duration_seconds DESC.
    """
    print("\n[Session] Top Active Sessions")
    result = (
        session_stats
        .withColumn("duration_seconds", F.unix_timestamp("end_time") - F.unix_timestamp("start_time"))
        .orderBy(F.col("total_events").desc(), F.col("duration_seconds").desc())
        .limit(100)
    )
    rows_collected = result.collect()
    header = f"{'Date':<15} {'Session ID':>38} {'Events':>8} {'Duration(s)':>12} {'Country':>10} {'Login':>6} {'Views':>6} {'Cart':>6} {'Purchases':>10}"
    rows = [
        f"{str(r['date']):<15} {r['sessionid']:>38} {r['total_events']:>8} {r['duration_seconds'] if r['duration_seconds'] is not None else 0:>12} {str(r['country_id']):>10} {r['has_login']:>6} {r['views']:>6} {r['cart_adds']:>6} {r['purchases']:>10}"
        for r in rows_collected
    ]
    write_result("top_sessions", header, rows)
    result.show(truncate=False)
 
def analyse_peak_activity(df_normalised):
    """
    Use Case: Peak Activity Time
    Calculate activity volume grouped by date and hour to find peak windows.
    """
    print("\n[Traffic] Peak Activity by Hour")
    result = (
        df_normalised
        .withColumn("hour", F.hour("event_ts"))
        .groupBy("date", "hour")
        .agg(F.count("*").alias("total_events"))
        .orderBy("date", "hour")
    )
    rows_collected = result.collect()
    header = f"{'Date':<15} {'Hour':>6} {'Total Events':>15}"
    rows = [
        f"{str(r['date']):<15} {r['hour']:>6} {r['total_events']:>15}"
        for r in rows_collected
    ]
    write_result("peak_activity", header, rows)
    result.show(truncate=False)
 
 
# ---------------------------------------------------------------------------
# Main Entry Point
# ---------------------------------------------------------------------------
 
def main():
    """Orchestrate the full analysis pipeline."""
    n_days = parse_args()
    print(f"\n{'=' * 70}")
    print(f"  E-Commerce Log Analysis  —  Last {n_days} day(s)")
    print(f"{'=' * 70}")
 
    # Bootstrap Spark
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
 
    try:
        # Load data
        print(f"\nLoading logs from: {LOG_FILE}")
        df_logs = load_logs(spark)
        total_events = df_logs.count()
        print(f"Total events loaded: {total_events}")
 
        print(f"\nLoading country lookup from: {COUNTRY_CSV}")
        df_country = load_country_lookup(spark)
        df_country.show(truncate=False)
 
        # Apply date filter
        # Partition Pruning Explanation:
        # Since 'date' is a physical partition column, Spark can skip irrelevant folders
        # during filtering, improving scan efficiency.
        df_filtered = filter_last_n_days(df_logs, n_days)
        filtered_count = df_filtered.count()
        print(f"Events after date filter: {filtered_count}")
 
        if filtered_count == 0:
            print("WARNING: No events found in the specified date range. Exiting.")
            return
 
        # Normalise country: join logs with country lookup to get country_id
        df_normalised = (
            df_filtered
            .join(
                df_country,
                df_filtered["country"] == df_country["country_name"],
                "left",
            )
            .drop("country_name")
        )
 
        # Cache the normalised DataFrame
        df_normalised.persist(StorageLevel.MEMORY_AND_DISK)
 
        # Build centralized session stats
        session_stats = get_session_stats(df_normalised)
 
        # Caching & Lazy Evaluation Explanation:
        # Spark transformations (like groupBy and filter) are lazily evaluated—they don't
        # execute until an action (like count() or collect()) is called.
        # By explicitly calling persist(MEMORY_AND_DISK) and then .count(), we materialize
        # the session_stats dataframe in memory and on disk. This prevents Spark from
        # re-running the aggregation for every subsequent analysis function.
        session_stats.persist(StorageLevel.MEMORY_AND_DISK)
        session_stats.count()
 
        # Run all analyses
        analyse_by_user(df_normalised)
        analyse_by_item_purchased(df_normalised)
        analyse_by_item_cart_not_purchased(session_stats)
        analyse_by_session_no_purchase(session_stats)
        analyse_by_country(df_normalised, session_stats)
        analyse_funnel_stages(session_stats)
        analyse_top_sessions(session_stats)
        analyse_peak_activity(df_normalised)
 
        # Unpersist
        session_stats.unpersist()
        df_normalised.unpersist()
 
        print(f"\n{'=' * 70}")
        print(f"  All analyses complete. Results in: {OUTPUT_DIR}")
        print(f"{'=' * 70}\n")
 
    finally:
        spark.stop()
 
 
if __name__ == "__main__":
    main()
