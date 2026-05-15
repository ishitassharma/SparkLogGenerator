import os
import sys
import csv
import random
import uuid
from datetime import datetime, timedelta
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import to_date, col
 
def parse_args():
    """Parse and validate command-line arguments."""
    if len(sys.argv) < 2:
        print("Usage: python generator.py <N_DAYS>")
        print("  N_DAYS : Generate logs spanning the specified number of days.")
        sys.exit(1)
    try:
        n_days = int(sys.argv[1])
        if n_days <= 0:
            raise ValueError
    except ValueError:
        print(f"ERROR: N_DAYS must be a positive integer, got '{sys.argv[1]}'")
        sys.exit(1)
    return n_days
 
def generate_country_csv(filepath):
    """Generates the country.csv file with dummy data."""
    countries = [
        (91, "India"),
        (91, "IND"),
        (91, "Bharat"),
        (101, "US"),
        (101, "USA"),
        (101, "United States"),
        (44, "UK"),
        (44, "United Kingdom"),
        (44, "Great Britain")
    ]
    with open(filepath, 'w', newline='', encoding='utf-8') as f:
        # Sample CSV from prompt has NO header
        # 91,India
        # 101,US
        writer = csv.writer(f)
        for c in countries:
            writer.writerow(c)
    print(f"Generated {filepath}")
 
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
                print("Downloading winutils.exe...")
                urllib.request.urlretrieve(winutils_url, os.path.join(bin_dir, 'winutils.exe'))
            if not os.path.exists(os.path.join(bin_dir, 'hadoop.dll')):
                print("Downloading hadoop.dll...")
                urllib.request.urlretrieve(hadoop_dll_url, os.path.join(bin_dir, 'hadoop.dll'))
        except Exception as e:
            print(f"Warning: Failed to download Hadoop native binaries: {e}")

def main():
    setup_windows_hadoop()
    n_days = parse_args()
    print(f"Starting Spark Log Generator for {n_days} day(s)...")
    # Initialize SparkSession
    spark = SparkSession.builder \
        .appName("ECommerceLogGenerator") \
        .master("local[*]") \
        .config("spark.sql.warehouse.dir", os.path.join(os.path.dirname(os.path.abspath(__file__)), "spark-warehouse")) \
        .enableHiveSupport() \
        .getOrCreate()
   
    # 1. Generate the country.csv file
    csv_path = "country.csv"
    generate_country_csv(csv_path)
   
    # 2. Read the country.csv file back into a Spark DataFrame
    # Note: Using inferSchema or explicitly specifying schema
    schema = StructType([
        StructField("Id", StringType(), True),
        StructField("countryName", StringType(), True)
    ])
    df_countries = spark.read.csv(csv_path, header=False, schema=schema)
   
    # 3. Create a mapping of Country ID to Country Names
    country_rows = df_countries.collect()
    country_map = {}
    for row in country_rows:
        cid = row['Id']
        cname = row['countryName']
        if cid not in country_map:
            country_map[cid] = []
        country_map[cid].append(cname)
       
    country_ids = list(country_map.keys())
   
    # 4. Generate Session Logs
    events = []
   
    urls_and_methods = [
        ("GET", "/login"),
        ("GET", "/view-item"),
        ("GET", "/electronics/home-appliance/LG-TV"),
        ("PUT", "/add-item-to-cart"),
        ("DELETE", "/delete-item-from-cart"),
        ("POST", "/purchase"),
        ("GET", "/logout")
    ]
   
    # Base start date as per sample JSON
    start_time_base = datetime(2015, 12, 13, 0, 0, 0)
    user_id_counter = 1
   
    for day in range(n_days):
        current_day_start = start_time_base + timedelta(days=day)
       
        # Variable active users per day
        is_spike_day = random.random() < 0.1 # 10% chance of high traffic
        daily_users = random.randint(150, 300) if is_spike_day else random.randint(50, 120)
           
        for _ in range(daily_users):
            user_id = user_id_counter
            user_id_counter += 1
            # Assign a fixed country ID to this user
            user_country_id = random.choice(country_ids)
           
            # Occasional heavy user
            is_heavy_user = random.random() < 0.05
            num_sessions = random.randint(5, 10) if is_heavy_user else random.randint(1, 3)
           
            for _ in range(num_sessions):
                session_id = uuid.uuid4().hex
                # Pick a random country name matching the user's country ID for THIS session
                session_country_name = random.choice(country_map[user_country_id])
               
                # Variable event counts per session
                is_long_session = random.random() < 0.1
                num_events = random.randint(15, 40) if is_long_session else random.randint(3, 12)
               
                # Pick a random start time for this session within THIS day
                session_start_seconds = random.randint(0, 86399)
                current_time = current_day_start + timedelta(seconds=session_start_seconds)
               
                for i in range(num_events):
                    if i == 0:
                        method, url = "GET", "/login"
                    elif i == num_events - 1:
                        method, url = "GET", "/logout"
                    else:
                        method, url = random.choice(urls_and_methods[1:-1])
                   
                    # Format: "2015-12-13 00:03:37.745"
                    dt_str = current_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
                   
                    event = {
                        "datetime": dt_str,
                        "userid": str(user_id),
                        "country": session_country_name,
                        "sessionid": session_id,
                        "http_method": method,
                        "url": url
                    }
                    events.append(event)
                    # Increment time by random milliseconds for next event
                    current_time += timedelta(milliseconds=random.randint(100, 8000))
               
    # Sort events by datetime globally to simulate chronological logs
    events.sort(key=lambda x: x['datetime'])
               
    # 5. Write generated data to JSON using Spark
    log_schema = StructType([
        StructField("datetime", StringType(), True),
        StructField("userid", StringType(), True),
        StructField("country", StringType(), True),
        StructField("sessionid", StringType(), True),
        StructField("http_method", StringType(), True),
        StructField("url", StringType(), True)
    ])
   
    df_logs = spark.createDataFrame(events, schema=log_schema)
   
    # Extract proper date column from datetime for partitioning
    df_logs = df_logs.withColumn("date", to_date(col("datetime")))
   
    out_dir = "logs_output"
   
    # Repartition by date before writing
    # Repartitioning shuffles data into exactly N partitions per unique date, improving
    # write parallelism and avoiding skewed or tiny output files on disk.
    # This aligns the distributed tasks with our target physical storage strategy.
    df_logs = df_logs.repartition(8, "date")
   
    # Write to Parquet using Hive Table support
    # - partitionBy("date"): Date-only partitioning is cleaner and scalable; adding low-cardinality country creates too many tiny files
    # - bucketBy(8, "sessionid"): Sessions are the natural boundary of ecommerce activity. Grouping ensures fast downstream joins.
    # - sortBy("sessionid", "datetime"): Keeps events within a session chronologically grouped, optimizing funnel analysis.
    # - .saveAsTable stores metadata in Hive metastore (which might create a spark-warehouse directory).
    # - .option("path") ensures the actual data goes to our intended logs_output/ directory.
    (df_logs.write
        .mode("overwrite")
        .partitionBy("date")
        .bucketBy(8, "sessionid")
        .sortBy("sessionid", "datetime")
        .option("compression", "snappy") # Snappy provides a good balance between compression ratio and speed, standard in Spark
        .option("path", out_dir)
        .saveAsTable("ecommerce_logs")
    )
   
    print(f"Successfully generated {len(events)} log events into '{out_dir}' partitioned by date and bucketed by sessionid.")
    spark.stop()
 
if __name__ == "__main__":
    main()