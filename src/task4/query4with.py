from pyspark.sql import SparkSession
import time
import os

# --------------------------------------------------
# 1. SPARK SESSION
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("Query4_With_Nearest_By")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

business_path = "file:///tmp/ergasia_spark/parquet/yelp_business.parquet"

#business_path = (
#    "file://" +
#    os.path.expanduser(
#        "~/ergasia_spark/test_data/business_test2.parquet"
#    )
#)

business = spark.read.parquet(business_path)

business.createOrReplaceTempView("business")


# --------------------------------------------------
# 2. FILTER RESTAURANTS USING SQL
# --------------------------------------------------

spark.sql("""
    CREATE OR REPLACE TEMP VIEW restaurants AS
    SELECT
        business_id,
        postal_code,
        latitude,
        longitude,
        stars
    FROM business
    WHERE state = 'PA'
      AND is_open = 1
      AND categories LIKE '%Restaurants%'
      AND latitude IS NOT NULL
      AND longitude IS NOT NULL
      AND stars IS NOT NULL
      AND postal_code IS NOT NULL
""")


# --------------------------------------------------
# 3. FIND 6 NEAREST RESTAURANTS USING NEAREST BY
# --------------------------------------------------
# Ζητάμε 6 αποτελέσματα επειδή το ίδιο το εστιατόριο
# περιλαμβάνεται στους κοντινότερους γείτονες.
# Στη συνέχεια αφαιρούμε το ίδιο το εστιατόριο.

spark.sql("""
    CREATE OR REPLACE TEMP VIEW nearest_candidates AS

    SELECT
        a.business_id,
        a.postal_code,
        a.stars,
        b.business_id AS neighbor_id,
        b.stars AS neighbor_stars,
        2.0 * 6371.0 * ASIN(
            SQRT(
                POW(
                    SIN(RADIANS(b.latitude - a.latitude) / 2.0),
                    2
                )
                +
                COS(RADIANS(a.latitude)) *
                COS(RADIANS(b.latitude)) *
                POW(
                    SIN(RADIANS(b.longitude - a.longitude) / 2.0),
                    2
                )
            )
        ) AS distance_km

    FROM restaurants a
    JOIN restaurants b
    EXACT NEAREST 6 BY DISTANCE (
        2.0 * 6371.0 * ASIN(
            SQRT(
                POW(
                    SIN(RADIANS(b.latitude - a.latitude) / 2.0),
                    2
                )
                +
                COS(RADIANS(a.latitude)) *
                COS(RADIANS(b.latitude)) *
                POW(
                    SIN(RADIANS(b.longitude - a.longitude) / 2.0),
                    2
                )
            )
        ) 
    )
""")


# --------------------------------------------------
# 4. REMOVE THE RESTAURANT ITSELF
# --------------------------------------------------

spark.sql("""
    CREATE OR REPLACE TEMP VIEW nearest_5 AS

    SELECT *
    FROM nearest_candidates
    WHERE business_id <> neighbor_id
""")


# --------------------------------------------------
# 5. AGGREGATION PER RESTAURANT
# --------------------------------------------------

spark.sql("""
    CREATE OR REPLACE TEMP VIEW per_restaurant AS

    SELECT
        business_id,
        postal_code,
        stars,

        AVG(distance_km) AS avg_neighbor_distance,
        AVG(neighbor_stars) AS avg_neighbor_stars

    FROM nearest_5

    GROUP BY
        business_id,
        postal_code,
        stars
""")


# --------------------------------------------------
# 6. AGGREGATION PER POSTAL CODE
# --------------------------------------------------

spark.sql("""
    CREATE OR REPLACE TEMP VIEW postal_summary AS

    SELECT
        postal_code,

        COUNT(*) AS restaurant_count,

        AVG(avg_neighbor_distance)
            AS avg_distance_km,

        AVG(stars)
            AS avg_restaurant_stars,

        AVG(avg_neighbor_stars)
            AS avg_neighbor_stars

    FROM per_restaurant

    GROUP BY postal_code
""")


# --------------------------------------------------
# 7. PEARSON CORRELATION
# --------------------------------------------------

spark.sql("""
    CREATE OR REPLACE TEMP VIEW pearson_summary AS

    SELECT
        CORR(stars, avg_neighbor_stars)
            AS pearson_correlation
    FROM per_restaurant
""")


# --------------------------------------------------
# 8. FINAL RESULT
# --------------------------------------------------

result = spark.sql("""
    SELECT
        p.*,
        c.pearson_correlation

    FROM postal_summary p
    CROSS JOIN pearson_summary c

    ORDER BY restaurant_count DESC
""")


# --------------------------------------------------
# 9. EXECUTION PLAN
# --------------------------------------------------

print("\n========== EXECUTION PLAN ==========\n")

result.explain(mode="formatted")


# --------------------------------------------------
# 10. EXECUTION TIME
# --------------------------------------------------

start_time = time.perf_counter()

rows = result.collect()

end_time = time.perf_counter()

execution_time = end_time - start_time


# --------------------------------------------------
# 11. DISPLAY RESULTS
# --------------------------------------------------

print("\n========== QUERY 4 WITH NEAREST BY ==========\n")

print(
    f"{'Postal Code':<15}"
    f"{'Count':<12}"
    f"{'Avg Distance':<25}"
    f"{'Avg Stars':<25}"
    f"{'Avg Neighbor':<25}"
)

print("-" * 100)

for row in rows:
    print(
        f"{row['postal_code']:<15}"
        f"{row['restaurant_count']:<12}"
        f"{str(row['avg_distance_km']):<25}"
        f"{str(row['avg_restaurant_stars']):<25}"
        f"{str(row['avg_neighbor_stars']):<25}"
    )

print("\n========== PEARSON CORRELATION ==========\n")

if rows:
    print(f"Pearson: {rows[0]['pearson_correlation']}")

print("\n========== EXECUTION TIME ==========\n")

print(f"Execution time: {execution_time:.2f} seconds")

time.sleep(30)
spark.stop()