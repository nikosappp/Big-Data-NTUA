
from pyspark.sql import SparkSession
import time

# --------------------------------------------------
# 1. Spark Session
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("Query2_SQL")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# --------------------------------------------------
# 2. Read Parquet files
# --------------------------------------------------

business_path = "file:///tmp/ergasia_spark/parquet/yelp_business.parquet"
review_path = "file:///tmp/ergasia_spark/parquet/yelp_review.parquet"

#business_path = "file:///tmp/ergasia_spark/test_data/business_test.parquet"
#review_path = "file:///tmp/ergasia_spark/test_data/review_test.parquet"



business_df = spark.read.parquet(business_path)
reviews_df = spark.read.parquet(review_path)


# --------------------------------------------------
# 3. Register temporary SQL views
# --------------------------------------------------

business_df.createOrReplaceTempView("business")
reviews_df.createOrReplaceTempView("reviews")


# ============================================================
# 4. SQL Query
# ============================================================

query = """
WITH valid_states AS (
    SELECT
        state
    FROM business
    WHERE state IS NOT NULL
    GROUP BY state
    HAVING COUNT(*) >= 1000
),

valid_business AS (
    SELECT
        b.business_id,
        b.state,
        b.categories
    FROM business b
    INNER JOIN valid_states s
        ON b.state = s.state
),

business_categories AS (
    SELECT
        business_id,
        state,
        TRIM(category) AS category
    FROM valid_business
    LATERAL VIEW EXPLODE(SPLIT(categories, ',\\\\s*')) exploded AS category
),

category_stats AS (
    SELECT
        bc.state,
        bc.category,
        COUNT(*) AS review_count,
        AVG(r.stars) AS avg_stars,
        100.0 * SUM(
            CASE WHEN r.stars = 5 THEN 1 ELSE 0 END
        ) / COUNT(*) AS percentage_5_stars
    FROM business_categories bc
    INNER JOIN reviews r
        ON bc.business_id = r.business_id
    WHERE bc.category IS NOT NULL
      AND bc.category <> ''
    GROUP BY
        bc.state,
        bc.category
    HAVING COUNT(*) >= 500
),

ranked_categories AS (
    SELECT
        state,
        category,
        review_count,
        avg_stars,
        percentage_5_stars,
        ROW_NUMBER() OVER (
            PARTITION BY state
            ORDER BY avg_stars DESC, review_count DESC
        ) AS rn
    FROM category_stats
)

SELECT
    state,
    category,
    review_count,
    avg_stars,
    percentage_5_stars
FROM ranked_categories
WHERE rn <= 3
ORDER BY
    state,
    avg_stars DESC,
    review_count DESC
"""

result = spark.sql(query)


# --------------------------------------------------
# 5. Explain physical plan
# --------------------------------------------------

print("\n========== SQL PHYSICAL PLAN ==========\n")
result.explain(mode="formatted")

# --------------------------------------------------
# 6. Measure execution time
# --------------------------------------------------

start = time.perf_counter()

rows = result.collect()

elapsed = time.perf_counter() - start

# --------------------------------------------------
# 7. Print results in table format
# --------------------------------------------------

print("\nQUERY 2 SQL RESULTS\n")

headers = [
    "state",
    "category",
    "# reviews",
    "avg_stars",
    "% 5-star"
]

print(
    f"{headers[0]:<8}"
    f"{headers[1]:<42}"
    f"{headers[2]:>12}"
    f"{headers[3]:>20}"
    f"{headers[4]:>25}"
)

print("-" * 107)

for row in rows:
    print(
        f"{row.state:<8}"
        f"{row.category:<42}"
        f"{row.review_count:>12}"
        f"{row.avg_stars:>20}"
        f"{row.percentage_5_stars:>24}%"
    )

print("-" * 107)
print(f"Number of result rows: {len(rows)}")
print(f"Execution time: {elapsed:.3f} seconds")
input("\nPress Enter to continue to the next run (without cache)...")
# --------------------------------------------------
# 8. Stop Spark
# --------------------------------------------------
time.sleep(30)
spark.stop()

