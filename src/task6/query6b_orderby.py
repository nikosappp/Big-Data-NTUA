
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import time

# ==================================================
# 1. SPARK SESSION
# ==================================================

spark = (
    SparkSession.builder
    .appName("Query6b_OrderByLimit")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


# ==================================================
# 2. READ DATASETS
# ==================================================

glove_path = "file:///tmp/ergasia_spark/parquet/glove_100d.parquet"
businesses_path = "file:///tmp/ergasia_spark/parquet/yelp_business.parquet"

glove = (
    spark.read.parquet(glove_path)
    .select(
        F.col("word"),
        F.transform(
            F.col("vec"),
            lambda x: x.cast("float")
        ).alias("vec")
    )
)

businesses = spark.read.parquet(businesses_path)


# ==================================================
# 3. EXTRACT BUSINESS CATEGORIES
# ==================================================

business_categories = (
    businesses
    .withColumn(
        "category",
        F.explode(
            F.split(F.col("categories"), r",\s*")
        )
    )
    .withColumn(
        "category",
        F.trim(F.col("category"))
    )
    .filter(
        F.col("category").isNotNull() &
        (F.col("category") != "")
    )
    .select("business_id", "category")
    .dropDuplicates(["business_id", "category"])
)


# ==================================================
# 4. COUNT BUSINESSES PER CATEGORY
# ==================================================

category_counts = (
    business_categories
    .groupBy("category")
    .agg(
        F.countDistinct("business_id").alias("business_count")
    )
)


# ==================================================
# 5. SPLIT CATEGORY NAMES INTO WORDS
# ==================================================

category_words = (
    business_categories
    .select(
        "category",
        F.explode(
            F.split(
                F.lower(F.col("category")),
                "[^a-z]+"
            )
        ).alias("token")
    )
    .filter(F.col("token") != "")
    .dropDuplicates(["category", "token"])
)


# ==================================================
# 6. MATCH CATEGORY WORDS WITH GLOVE
# ==================================================

matched_words = (
    category_words
    .join(
        glove,
        category_words.token == glove.word,
        "inner"
    )
    .select(
        category_words.category,
        glove.vec
    )
)


# ==================================================
# 7. CREATE CATEGORY VECTORS
# ==================================================

category_vectors = (
    matched_words
    .groupBy("category")
    .agg(
        F.call_function(
            "vector_avg",
            F.col("vec")
        ).alias("category_vec")
    )
)


# ==================================================
# 8. ADD BUSINESS COUNTS
# ==================================================

category_vectors = (
    category_vectors
    .join(
        category_counts,
        on="category",
        how="inner"
    )
)


# ==================================================
# 9. COUNT CATEGORIES WITHOUT A VECTOR
# ==================================================

categories_without_vector = (
    category_counts
    .select("category")
    .join(
        category_vectors.select("category"),
        on="category",
        how="left_anti"
    )
)

missing_count = categories_without_vector.count()

print(
    f"\nNumber of categories without a vector: {missing_count}"
)


# ==================================================
# 10. SELECT QUERY WORD
# ==================================================

query = (
    glove
    .filter(F.col("word") == "coffee")
    .select(
        F.col("word").alias("query_word"),
        F.col("vec").alias("query_vec")
    )
)


# ==================================================
# 11. CALCULATE COSINE SIMILARITY
# ==================================================

similarities = (
    query
    .crossJoin(category_vectors)
    .withColumn(
        "similarity",
        F.call_function(
            "vector_cosine_similarity",
            F.col("query_vec"),
            F.col("category_vec")
        )
    )
)


# ==================================================
# 12. ORDER BY AND LIMIT
# ==================================================

result = (
    similarities
    .select(
        F.col("query_word").alias("word"),
        F.col("category"),
        F.col("business_count"),
        F.col("similarity")
    )
    .orderBy(
        F.desc("similarity"),
        F.asc("category")
    )
    .limit(5)
)


# ==================================================
# 13. PHYSICAL PLAN
# ==================================================

print("\nPHYSICAL PLAN - ORDER BY LIMIT\n")

result.explain(mode="formatted")


# ==================================================
# 14. EXECUTION TIME MEASUREMENT
# ==================================================

start = time.perf_counter()

rows = result.collect()

end = time.perf_counter()

elapsed = end - start


# ==================================================
# 15. DISPLAY RESULTS
# ==================================================

print("\nTOP 5 CATEGORIES FOR COFFEE\n")

print(
    f"{'word':<15}"
    f"{'rank':>8}"
    f"  {'category':<35}"
    f"{'businesses':>13}"
    f"{'similarity':>15}"
)

print("-" * 100)

for rank, row in enumerate(rows, start=1):
    print(
        f"{row.word:<15}"
        f"{rank:>8}"
        f"  {row.category:<35}"
        f"{row.business_count:>13}"
        f"  {row.similarity:>15.6f}"
    )

print("-" * 100)

print(f"Number of result rows: {len(rows)}")
print(f"Execution time: {elapsed:.3f} seconds")


# ==================================================
# 16. STOP SPARK
# ==================================================

spark.stop()
