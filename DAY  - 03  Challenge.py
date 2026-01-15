# Databricks notebook source
# Tast 01:- Load full e-commerce dataset

sale_data = spark.read.csv("/Volumes/workspace/default/data/product_sales_solution - orders.csv", 
                           header=True, 
                           inferSchema=True
                           )

customer = spark.read.csv("/Volumes/workspace/default/data/product_sales_solution - customers.csv", 
                          header = True, 
                          inferSchema=True
                          )

# COMMAND ----------

# Display the schema of the data

sale_data.printSchema()
customer.printSchema()

# COMMAND ----------

# Tast 02:- Join the two dataframes

sale_df = sale_data.join(customer, 
                           on = "customer_id", 
                           how='inner'
                           )
sale_df.show(5)

# COMMAND ----------

# Tast 03:- Calculate running totals with window functions 

# I want to see how much each customer is spending over time.

from pyspark.sql import functions as f
from pyspark.sql.window import Window

customer_window = (Window.partitionBy("customer_id").orderBy("date"))

sales_with_running = sale_df.withColumn("running_sales", 
                                         f.sum("total_price").over(customer_window)
                                         )

sales_with_running.show()

# COMMAND ----------

# Tast 04:- Create derived features

# We divide the prices into categories, which makes the analysis easier.

from pyspark.sql.functions import when

final_df = sales_with_running.withColumn("Price_category", 
                                         when(sales_with_running.total_price < 500, "Low")
                                         .when((sales_with_running.total_price >= 500) & (sales_with_running.total_price < 1000), "Medium")
                                         .otherwise("High")
                                         )
final_df.show()

# COMMAND ----------

# Group by Price_category

final_df.groupBy("Price_category").count().show()

print("Most transactions fall under the Low and Medium price range, indicating frequent low-value purchases.")