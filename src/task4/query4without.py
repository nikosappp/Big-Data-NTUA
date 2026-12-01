from pyspark.sql import SparkSession
import time
import os

# spark-submit --driver-memory 4g query4without.py     

BUSINESS_PATH = "file:///tmp/ergasia_spark/parquet/yelp_business.parquet"

#BUSINESS_PATH = (
#   "file://" +
#    os.path.expanduser(
#        "~/ergasia_spark/test_data/business_test2.parquet"
#    )
#)


# Tune these if your machine has more/less memory.

spark = (
    SparkSession.builder
    .appName("Query4_Without_Nearest_By")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

business = spark.read.parquet(BUSINESS_PATH)

business.createOrReplaceTempView("business")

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

# Compute each pair's Haversine distance once.
# The self-pair is excluded; all other restaurants remain candidates.
spark.sql("""
    CREATE OR REPLACE TEMP VIEW pair_distances AS
    SELECT
        a.business_id AS business_id,
        a.postal_code AS postal_code,
        a.stars AS stars,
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
    CROSS JOIN restaurants b
    WHERE a.business_id <> b.business_id
""")

# Rank candidate neighbors for each restaurant and retain the nearest five.
spark.sql("""
    CREATE OR REPLACE TEMP VIEW nearest_5 AS
    SELECT
        business_id,
        postal_code,
        stars,
        neighbor_id,
        neighbor_stars,
        distance_km
    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY business_id
                ORDER BY distance_km ASC
            ) AS rn
        FROM pair_distances
    )
    WHERE rn <= 5
""")

# One row per restaurant: average distance and average neighbor rating.
spark.sql("""
    CREATE OR REPLACE TEMP VIEW per_restaurant AS
    SELECT
        business_id,
        postal_code,
        MAX(stars) AS stars,
        AVG(distance_km) AS avg_nn_distance_km,
        AVG(neighbor_stars) AS avg_nn_stars,
        COUNT(*) AS number_of_neighbors
    FROM nearest_5
    GROUP BY business_id, postal_code
""")

# Aggregate by postal code. Pearson correlation is global and is calculated
# across restaurants (not across postal-code aggregates).
result = spark.sql("""
    WITH postal_aggregates AS (
        SELECT
            postal_code,
            COUNT(*) AS restaurant_count,
            AVG(avg_nn_distance_km) AS avg_nn_distance_km,
            AVG(stars) AS avg_stars,
            AVG(avg_nn_stars) AS avg_nn_stars
        FROM per_restaurant
        GROUP BY postal_code
    ),
    overall_correlation AS (
        SELECT CORR(stars, avg_nn_stars) AS pearson_correlation
        FROM per_restaurant
    )
    SELECT
        p.postal_code,
        p.restaurant_count,
        p.avg_nn_distance_km,
        p.avg_stars,
        p.avg_nn_stars,
        c.pearson_correlation
    FROM postal_aggregates p
    CROSS JOIN overall_correlation c
    ORDER BY p.restaurant_count DESC
""")

print("\n========== EXECUTION PLAN ==========\n")
result.explain(mode="formatted")

print("\n========== QUERY 4 WITHOUT NEAREST BY ==========\n")
start_time = time.perf_counter()
rows = result.collect()
elapsed = time.perf_counter() - start_time

print(
    f"{'postal_code':<15} {'count':<12} {'avg_dist_km':<25} "
    f"{'avg_stars':<25} {'avg_neighbor_stars':<25}"
)
print("-" * 100)

for row in rows:
    print(
        f"{row['postal_code']:<15} "
        f"{row['restaurant_count']:<12} "
        f"{row['avg_nn_distance_km']:<25} "
        f"{row['avg_stars']:<25} "
        f"{row['avg_nn_stars']:<25}"
    )

print("\n========== PEARSON CORRELATION ==========\n")

if rows:
    print(f"Pearson: {rows[0]['pearson_correlation']}")

print("\n========== EXECUTION TIME ==========\n")
print("\nNumber of postal codes:", len(rows))
print(f"Execution time for result.collect(): {elapsed:.2f} seconds")

time.sleep(30)
spark.stop()


