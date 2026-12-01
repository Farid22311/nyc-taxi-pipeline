import os
import duckdb

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute("SET s3_endpoint='localhost:9000'; SET s3_use_ssl=false; SET s3_url_style='path'; SET s3_region='us-east-1';")
key, secret = os.environ["S3_KEY"], os.environ["S3_SECRET"]
con.execute(f"SET s3_access_key_id='{key}'; SET s3_secret_access_key='{secret}';")

SRC = "read_parquet('s3://nyc-taxi/spark/trips_by_date/*/*.parquet', hive_partitioning=true, filename=true)"

print("Daily trips and revenue, Aug 19-21 (reversals excluded):")
con.sql(f"""
    SELECT pickup_date, COUNT(*) AS trips, SUM(total_amount) AS revenue
    FROM {SRC}
    WHERE pickup_date BETWEEN DATE '2026-08-19' AND DATE '2026-08-21' AND NOT is_reversal
    GROUP BY 1 ORDER BY 1
""").show()

print("Total revenue, all partitions (reversals excluded):")
con.sql(f"SELECT SUM(total_amount) AS revenue FROM {SRC} WHERE NOT is_reversal").show()

print("Files read with the Aug 19-21 filter vs. files in the bucket:")
con.sql(f"""
    SELECT
      (SELECT COUNT(DISTINCT filename) FROM {SRC}
        WHERE pickup_date BETWEEN DATE '2026-08-19' AND DATE '2026-08-21') AS files_read,
      (SELECT COUNT(DISTINCT filename) FROM {SRC}) AS files_total
""").show()
