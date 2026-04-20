from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("CookieAnalytics").getOrCreate()

# Load orders from CSV (simulate Aurora export)
orders = spark.read.csv("orders.csv", header=True, inferSchema=True)

# Top-selling cookie
top_cookie = orders.groupBy("cookieType").sum("quantity").orderBy("sum(quantity)", ascending=False)
top_cookie.show()

# Busiest hour
orders_with_hour = orders.withColumn("hour", orders["createdAt"].substr(12, 2))
busiest_hour = orders_with_hour.groupBy("hour").count().orderBy("count", ascending=False)
busiest_hour.show()

# Daily revenue (assuming each cookie = $2)
orders_with_revenue = orders.withColumn("revenue", orders["quantity"] * 2)
daily_revenue = orders_with_revenue.groupBy("createdAt").sum("revenue")
daily_revenue.show()
