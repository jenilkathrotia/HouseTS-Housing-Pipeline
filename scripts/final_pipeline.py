import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, year, avg


def main():
    # Build Spark session
    spark = (
        SparkSession.builder
        .appName("FinalProjectPipeline")
        .getOrCreate()
    )

    # ----- CONFIG -----
    bucket = "my-finalproj-bucket-jenil"
    raw_path = f"gs://{bucket}/data/HouseTS.csv"

    # Detailed “fact” table output
    detail_output_path = f"gs://{bucket}/analytics/"

    # Extra analysis: city/year KPIs
    agg_output_path = f"gs://{bucket}/analytics_city_year/"

    # ----- 1. READ RAW DATA FROM GCS -----
    df_raw = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(raw_path)
    )

    print("===== RAW SCHEMA =====")
    df_raw.printSchema()

    df = df_raw

    # ----- 2. BASIC CLEANING / STANDARDIZATION -----

    # Ensure date is a proper date type if present
    if "date" in df.columns:
        df = df.withColumn("date", to_date(col("date")))

    # Add year from date if missing
    if "year" not in df.columns and "date" in df.columns:
        df = df.withColumn("year", year(col("date")))

    # Drop rows with null target / critical metric if those columns exist
    for c in ["price", "median_sale_price"]:
        if c in df.columns:
            df = df.filter(col(c).isNotNull())

    print("===== CLEANED SCHEMA =====")
    df.printSchema()

    # ----- 3. REPARTITION FOR PARALLELISM -----
    # 16 partitions -> 16 parallel tasks in the write stage
    df_final = df.repartition(16)

    # ----- 4. WRITE DETAILED TABLE TO GCS (PARQUET) -----
    (
        df_final.write
        .mode("overwrite")
        .parquet(detail_output_path)
    )
    print(f"Wrote detailed table to {detail_output_path}")

    # ----- 5. EXTRA ANALYSIS: CITY-YEAR KPIs -----
    # Simple aggregation to deepen understanding for the final sprint
    if {"city", "year"}.issubset(set(df.columns)):
        agg_exprs = []

        if "median_sale_price" in df.columns:
            agg_exprs.append(avg("median_sale_price").alias("avg_median_sale_price"))

        if "price" in df.columns:
            agg_exprs.append(avg("price").alias("avg_price"))

        # Columns with spaces need col("...")
        if "Median Home Value" in df.columns:
            agg_exprs.append(
                avg(col("Median Home Value")).alias("avg_median_home_value")
            )

        if "Per Capita Income" in df.columns:
            agg_exprs.append(
                avg(col("Per Capita Income")).alias("avg_per_capita_income")
            )

        if agg_exprs:
            df_city_year = df.groupBy("city", "year").agg(*agg_exprs)

            # Fewer partitions for smaller aggregated table
            df_city_year = df_city_year.repartition(8)

            (
                df_city_year.write
                .mode("overwrite")
                .parquet(agg_output_path)
            )
            print(f"Wrote city-year KPIs to {agg_output_path}")
        else:
            print("City-year aggregation skipped (no metric columns found).")
    else:
        print("City-year aggregation skipped (city or year column missing).")

    # ----- 6. KEEP SPARK UI ALIVE FOR A BIT (OPTIONAL) -----
    print("Pipeline finished. Sleeping for 60 seconds to allow Spark UI inspection...")
    time.sleep(60)

    spark.stop()


if __name__ == "__main__":
    main()
