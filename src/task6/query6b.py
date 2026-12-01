
"""
spark-submit \
    --master 'local[*]' \
    --driver-memory 4g \
    query6b.py


spark-submit \
    --master spark://MASTER_IP:7077 \
    --driver-memory 2g \
    --executor-cores 1 \
    --executor-memory 2g \
    --total-executor-cores 4 \
    query6b.py
"""

from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pyspark.sql.functions import (col, split, explode, trim, regexp_replace)
import time

# ==================================================
# 1. SPARK SESSION
# ==================================================

spark = (
    SparkSession.builder
    .appName("Query6b_YelpCategories")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# ==================================================
# 2. READ DATASETS
# ==================================================

glove_path = "file:///tmp/ergasia_spark/parquet/glove_100d.parquet"

businesses_path = "file:///tmp/ergasia_spark/parquet/yelp_business.parquet"

#glove_path = "file:///tmp/ergasia_spark/test_data6b/glove_100d_6b.parquet"

#businesses_path = "file:///tmp/ergasia_spark/test_data6b/yelp_business_6b.parquet"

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
# 3. EXTRACT YELP CATEGORIES
# ==================================================

business_categories = (
    businesses
    # Διαχωρίζουμε τις διαφορετικές κατηγορίες με βάση το κόμμα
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
# 7. CREATE CATEGORY VECTORS USING VECTOR_AVG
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

# Add business count to each category vector
category_vectors = (
    category_vectors
    .join(category_counts, on="category", how="inner")
)

# ==================================================
# 8. COUNT CATEGORIES WITHOUT A VECTOR
# ==================================================

all_categories = (
    category_counts
    .select("category")
)

categories_without_vector = (
    all_categories
    .join(
        category_vectors.select("category"),
        on="category",
        how="left_anti"
    )
)

missing_categories = (
    categories_without_vector
    .orderBy("category")
    .collect()
)

print("\nCATEGORIES WITHOUT A VECTOR\n")

for row in missing_categories:
    print(row.category)

print(
    f"\nNumber of categories without a vector: "
    f"{len(missing_categories)}"
)

# ==================================================
# 9. QUERY WORDS
# ==================================================

words = ["pizza", "sushi", "coffee", "vegan", "museum"]

queries = (
    glove
    .filter(F.col("word").isin(words))
    .select(
        F.col("word").alias("query_word"),
        F.col("vec").alias("query_vec")
    )
)

# ==================================================
# 10. CANDIDATE CATEGORIES
# ==================================================

candidates = (
    category_vectors
    .select(
        F.col("category"),
        F.col("category_vec"),
        F.col("business_count")
    )
)

# ==================================================
# 11. COSINE SIMILARITY
# ==================================================

similarity = F.call_function(
    "vector_cosine_similarity",
    F.col("query_vec"),
    F.col("category_vec")
)

# ==================================================
# 12. NEAREST BY
# ==================================================

nearest = queries.nearestByJoin(
    candidates,
    similarity,
    5,
    "exact",
    "similarity"
)

# ==================================================
# 13. FINAL RESULTS
# ==================================================

result = (
    nearest
    .withColumn(
        "similarity",
        F.call_function(
            "vector_cosine_similarity",
            F.col("query_vec"),
            F.col("category_vec")
        )
    )
    .select(
        F.col("query_word").alias("word"),
        F.col("category"),
        F.col("business_count"),
        F.col("similarity")
    )
    .orderBy(
        F.when(F.col("word") == "pizza", 1)
         .when(F.col("word") == "sushi", 2)
         .when(F.col("word") == "coffee", 3)
         .when(F.col("word") == "vegan", 4)
         .when(F.col("word") == "museum", 5),
        F.desc("similarity")
    )
)

print("\nPHYSICAL PLAN - QUERY 6b\n")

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

print("\nQUERY 6b RESULTS - NEAREST YELP CATEGORIES\n")

print(
    f"{'word':<15}"
    f"{'rank':>8}"
    f"  {'category':<35}"
    f"{'businesses':>13}"
    f"{'similarity':>15}"
)

print("-" * 100)

previous_word = None
rank = 0

for row in rows:

    if row.word != previous_word:
        previous_word = row.word
        rank = 1
    else:
        rank += 1

    print(
        f"{row.word:<15}"
        f"{rank:>8}"
        f"  {row.category:<35}"
        f"{row.business_count:>13}"
        f"  {row.similarity:>15}"
    )

print("-" * 100)

print(f"Number of result rows: {len(rows)}")
print(f"Execution time: {elapsed:.3f} seconds")


# ==================================================
# 17. STOP SPARK
# ==================================================
time.sleep(30)
spark.stop()
