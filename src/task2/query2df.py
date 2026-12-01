from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import time

MIN_BUSINESSES = 1000
MIN_REVIEWS = 500
#MIN_BUSINESSES = 3
#MIN_REVIEWS = 4

# ==================================================
# 1. SPARK SESSION
# ==================================================

spark = (
    SparkSession.builder
    .appName("Query2_DataFrame")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# ==================================================
# 2. READ PARQUET FILES
# ==================================================

business_path = "file:///tmp/ergasia_spark/parquet/yelp_business.parquet"
review_path = "file:///tmp/ergasia_spark/parquet/yelp_review.parquet"

#business_path = "file:///tmp/ergasia_spark/test_data/business_test.parquet"
#review_path = "file:///tmp/ergasia_spark/test_data/review_test.parquet"


business = spark.read.parquet(business_path)
review = spark.read.parquet(review_path)


# ==================================================
# 3. STATES WITH AT LEAST 1000 BUSINESSES
# ==================================================

valid_states = (
    business
    .filter(F.col("state").isNotNull())
    .groupBy("state")
    .agg(F.count("*").alias("business_count"))
    .filter(F.col("business_count") >= MIN_BUSINESSES)
    .select("state")
)


# ==================================================
# 4. FILTER BUSINESSES
# ==================================================

valid_business = (
    business
    .join(valid_states, on="state", how="inner")
    .select(
        "business_id",
        "state",
        "categories"
    )
)


# ==================================================
# 5. JOIN REVIEW WITH BUSINESS
# ==================================================

joined = (
    review
    .join(valid_business, on="business_id", how="inner")
)


# ==================================================
# 6. SPLIT AND EXPLODE CATEGORIES
# ==================================================

exploded = (
    joined
    .withColumn(
        "category",
        F.explode(
            F.split(F.col("categories"), r",\s*")
        )
    )
    .withColumn("category", F.trim(F.col("category")))
    .filter(
        F.col("category").isNotNull() &
        (F.col("category") != "")
    )
)


# ==================================================
# 7. AGGREGATION
# ==================================================

aggregated = (
    exploded
    .groupBy("state", "category")
    .agg(
        F.count("*").alias("review_count"),

        F.avg("stars").alias("avg_stars"),

        (
            F.sum(
                F.when(F.col("stars") == 5, 1)
                .otherwise(0)
            ) / F.count("*") * 100
        ).alias("five_star_percentage")
    )
)


# ==================================================
# 8. FILTER CATEGORIES WITH AT LEAST 500 REVIEWS
# ==================================================

filtered = (
    aggregated
    .filter(F.col("review_count") >= MIN_REVIEWS)
)

# ==================================================
# 9. TOP 3 CATEGORIES PER STATE
# ==================================================

window = Window.partitionBy("state").orderBy(
    F.desc("avg_stars"),
    F.desc("review_count")
)

ranked = (
    filtered
    .withColumn("rank", F.row_number().over(window))
)


# ==================================================
# 10. FINAL RESULT
# ==================================================

result = (
    ranked
    .filter(F.col("rank") <= 3)
    .orderBy(
        F.asc("state"),
        F.desc("avg_stars"),
        F.desc("review_count")
    )
    .select(
            "state",
            "category",
            "review_count",
            "avg_stars",
            "five_star_percentage"
        )
)


# ==================================================
# 11. PHYSICAL EXECUTION PLAN
# ==================================================

result.explain(mode="formatted")


# ==================================================
# 12. EXECUTION TIME AND RESULTS
# ==================================================

start = time.perf_counter()

rows = result.collect()

elapsed = time.perf_counter() - start

# --------------------------------------------------
# Print results in table format
# --------------------------------------------------

print("\nQUERY 2 RESULTS\n")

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
    f"{headers[3]:>18}"
    f"{headers[4]:>18}"
)

print("-" * 106)

for row in rows:
    print(
        f"{row.state:<8}"
        f"{row.category:<42}"
        f"{row.review_count:>12}"
        f"{row.avg_stars:>20}"
        f"{row.five_star_percentage:>20}%"
    )

print("-" * 106)
print(f"Number of result rows: {len(rows)}")
print(f"Execution time: {elapsed:.3f} seconds")

# ==================================================
# 13. STOP SPARK
# ==================================================
time.sleep(30)
spark.stop()
