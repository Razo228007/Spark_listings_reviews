"""
------------------------------------------------------------
 Script Name:        excersises_PySpark.py

 Description:        This script loads Airbnb data from two CSV files
                     (listings_price_exercise.csv and reviews_PySpark.csv)
                     and performs four data processing exercises using PySpark.

                     The exercises include:
                     1. Categorizing listings into Budget, Mid range, and Luxury
                        based on price.
                     2. Performing sentiment analysis on reviews by counting
                        positive and negative words, then calculating an
                        overall sentiment score per listing.
                     3. Identifying the top 5 listings by average comment length
                        (considering only listings with at least 2 reviews).
                     4. Calculating the average number of days passed from the 
                        first review for each listing without using a UDF.

 Author:             Razmik Bazeyan
 Created On:         28.02.2026
 Last Modified:      01.03.2026

 Version:            1.0
 Python Version:     3.x

 Usage:
     python excersises_PySpark.py

 Dependencies:
     - pyspark

 Notes:
     - Both CSV files must be located in the same specified folder path
       or update the path accordingly.
     - Review dates in the CSV should be in 'yyyy-MM-dd' format.
     - All operations are performed locally (no internet required).
------------------------------------------------------------
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, avg, length, min, datediff
from pyspark.sql.types import FloatType

spark = SparkSession.builder \
    .appName("SparkAggregationSentimentAnalysis") \
    .getOrCreate()

listings = spark.read.csv(
    "C:/Users/Lusine/Desktop/python/listings_price_exercise.csv",
    header=True,
    inferSchema=True
)

reviews = spark.read.csv(
    "C:/Users/Lusine/Desktop/python/reviews_PySpark.csv",
    header=True,
    inferSchema=True
)

#### 
#Ex1: Categorize listings
####
listings = listings.withColumn(
    "category",
    when(col("price") < 50, "Budget")
    .when((col("price") >= 50) & (col("price") < 150), "Mid range")
    .otherwise("Luxury")
)

#####
#Ex2: Sentiment analysis
#####
positive_words = ["good","great","amazing","excellent","fantastic",
                  "wonderful","pleasant","lovely","nice","enjoyed"]

negative_words = ["bad","terrible","awful","horrible","disappointing",
                  "poor","hate","unpleasant","dirty","noisy"]

sentiment_expr = sum(
    [when(col("comments").rlike(f"(?i)\\b{word}\\b"), 1).otherwise(0) for word in positive_words]
) - sum(
    [when(col("comments").rlike(f"(?i)\\b{word}\\b"), 1).otherwise(0) for word in negative_words]
)

reviews_with_sentiment = reviews.withColumn("sentiment_score", sentiment_expr.cast(FloatType()))

print("=== Reviews with Sentiment Score ===")
reviews_with_sentiment.select("listing_id", "comments", "sentiment_score").show(10)

average_sentiment_df = listings.alias("l").join(
    reviews_with_sentiment.alias("r"),
    col("l.id") == col("r.listing_id"),
    "inner"
).groupBy("l.name").agg(avg("r.sentiment_score").alias("average_sentiment"))

print("=== Average Sentiment Per Listing ===")
average_sentiment_df.show()

###
#Ex3: Top 2 Listings by Average Comment Length (min 2 reviews)
###
listings.createOrReplaceTempView("listings")
reviews.createOrReplaceTempView("reviews")

top_listings_query = """
SELECT 
    l.id AS listing_id,
    l.name,
    COUNT(r.id) AS review_count,
    AVG(LENGTH(r.comments)) AS avg_comment_length
FROM listings l
JOIN reviews r
    ON l.id = r.listing_id
GROUP BY l.id, l.name
HAVING COUNT(r.id) >= 2
ORDER BY avg_comment_length DESC
LIMIT 5
"""

top_listings = spark.sql(top_listings_query)

print("=== Top 5 Listings by Average Comment Length (min 2 reviews) ===")
top_listings.show()

####
#Ex4: Average time passed from first review per listing (without UDF)
#Convert review date to timestamp
#### 
reviews = reviews.withColumn("date", col("date").cast("timestamp"))
first_review_per_listing = reviews.groupBy("listing_id").agg(
    min("date").alias("first_review_date"))

reviews_with_diff = reviews.join(
    first_review_per_listing, on="listing_id").withColumn(
    "days_since_first", datediff(col("date"), col("first_review_date")))

avg_days_per_listing = reviews_with_diff.groupBy("listing_id").agg(
    avg("days_since_first").alias("avg_days_since_first_review"))

print("=== Average Days Since First Review Per Listing ===")
avg_days_per_listing.show()

spark.stop()