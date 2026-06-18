# Data Read From Spark CSV

from pyspark.sql import SparkSession
from pyspark.sql.functions import sum
from pyspark.sql.functions import *
from pyspark.sql.types import TimestampType
from pyspark.sql.functions import col, avg, expr
spark = SparkSession.builder \
    .appName("Celebal Assignment") \
    .getOrCreate()
df = spark.read.csv("D:\Spark Data\Data\Sample - Superstore.csv",header=True,inferSchema=True)
# df.show() 

# Q1: What are the key limitations of traditional MapReduce that make Spark a preferred choice for modern big data processing?

# Limitaions Of MapReduce:-

# 1). Disk-Based Processing:-
# - It writes intermediate results to disk after every map and reduce phase.

# 2). Slow Performance for Iterative Tasks
# - MapReduce reloads data from disk in every iteration,making such tasks inefficient

# 3). High Latency
# - It is not suitable for real-time analytics or iterative data exploration.

# 4). Complex Programming Model
# - Developers need to write seperate map and reduce functions.

# 5). Limited Support for Advanced Analytics
# - MapReduce is primarily designed for batch processings.PermissionError

# 6). Inefficient Resource Utilization
# - Data is repeatedly written and read from disk,System resources are not utilized properly/optimally.

# Spark is Preffered because:-

# 1). In-Memory Computing
# - Spark stores intermediate data in memory whenever and wherever possible.

# 2). Faster Processing Speed
# - Spark can be up to 100 times faster than MapReduce for in-memory workloads.

# 3). Efficient for iterative Algorithms
# - Spark keeps datasets in memory across multiple iterations.

# 4). Easy-to-Use API
# - Developer can perform complex operations with less code.

# 5). Support for Multiple workloads
# - Spark supports batch processing,streaming,ML,graph processing and SQL analytics within a single framework.


# Q2: Explain how Spark uses In-Memory Computing to speed up iterative machine learning algorithms compared to disk-based systems. 

# Apache Spark uses In-Memory computing,which means it stores intermediate data in RAM instead of repeatedly reading and writing data to disk.

# In ML algorithms,the same datasets are processed multiple times.Spark keeps the data in memory across iterations, while traditional MapReduce reloads data from disk in every iteration.

# Example:--

# Spark:
# Iteration 1-> RAM
# Iteration 2-> RAM
# Iteration 3-> RAM

# MapReduce:
# Iteration 1-> Disk
# Iteration 1-> Disk
# Iteration 1-> Disk



# Q3: Write a code snippet to remove all duplicate rows from a DataFrame based on a specific set of columns: user_id and transaction_date.

# Remove duplicate records based on Customer ID and Order Date

# df_no_duplicates = df.dropDuplicates(["Customer ID", "Order Date"])
# df.printSchema()

# Q4: Using this Superstore dataset, filter rows where Region is 'West' and group by Category to find the average Sales.

# df_sales = df
# avg_sales = (
#     df_sales.filter(col("Region") == "West")
#     .groupBy("Category")
#     .agg(avg(expr("try_cast(Sales as double)")).alias("Average_Sales"))
# )

# avg_sales.show()


# Q5: What is the difference between .na.drop() and .na.fill()? Provide a code example of filling null values in a status column with the string 'Unknown'.

# - .na.drop() removes rows containing null values.
# - .na.fill() replaces null values with a specified value.
# df.na.fill({"Ship Mode":"Unknown"}).show()


# Q6: Write a query to find the total count of records for each city in a DataFrame, but only for cities where the count is greater than 100. 

# df.groupBy("City") \
#     .agg(count("*").alias("Total_Records")) \
#     .filter(col("Total_Records")>100) \
#     .show()


# Q7: How does the immutability of Spark DataFrames affect how you perform "data cleaning" steps like dropping columns or renaming them? 

# Spark DataFrames are immutable,meaning they can't be modified directly. Any operation such as dropping or renaming columns creates a new DataFrame instead of changing the original one
# Example:-
# new_df=df.drop("Postal Code")

# Q8: Write a Spark command to filter a dataset for rows where the age is between 18 and 30 (inclusive) and the subscription is 'Premium'. 

# The Superstore dataset doesn't contain "Age" and "Subscriptiion" columns. Therefore, this operation cannot be performed directly on this dataset.
# Example:-
# df.filter((col("Age")>=18)&(col("Age")<=30)&(col("Subscription")=="Premium"))

# Q9: When cleaning a dataset, why is it often better to handle null values before performing mathematical aggregations like sum() or avg()? 

# Handling null values before performing aggregations ensures accurate results. Null values can affect calculations such as Averages,Sums,and counts,leading to incorrect analysis. 


# Q10: Write the code to revise a column named raw_timestamp by casting it to a TimestampType and renaming it to event_time. 

# df = df.withColumn("event_time", col("raw_timestamp").cast(TimestampType())).drop("raw_timestamp")
# df.select("event_time").show(5)
# NOTE:--- Since the CSV file doesn't contain that particular row so the code for that row is this(Mentioned Above).

# Q11: Explain the "Shuffle" process that occurs during a grouping operation. Why is it considered a wide transformation? 

# Shuffle is the process of redistributing data across partitions during operations such as "groupBy","join","distinct".It is considered a wide transformation because data moves between partitions and executors
# df.groupBy("Region").sum("Sales")

# Q12: Write a code snippet that identifies and removes rows where the email column contains null values OR the username is an empty string. 

# clean_df=df.filter(col("Customer ID").isNotNull()).filter(col("Customer Name")!="")
# clean_df.show()

# Q13: How do you use the .agg() function to calculate multiple statistics at once, such as the min, max, and mean of the Sales column? 

df.agg(
    min(expr("try_cast(Sales as double)")).alias("Min_Sales"),
    max(expr("try_cast(Sales as double)")).alias("Max_Sales"),
    mean(expr("try_cast(Sales as double)")).alias("Average_Sales")
).show()


# Q14: In the context of cleaning a dataset, what is the risk of using inferSchema=true when your source data contains messy or inconsistent date formats? 

# when data contains inconsistent formats,Spark may infer incorrect data types.
# Ex- different formats can cause some values to be interpreted incorrectly or converted to null,leading to data quality issues.


# Q15: Write a final processing pipeline that: 
#- Filters out duplicates. 
#- Fills null prices with 0. 
#- Groups by store_id to calculate total revenue. 

# Since the sample Superstore dataset doesn't contain "price" and "store_id" columns,"Sales" is used as revenue and "Region" is used for grouping.

res=(df.dropDuplicates()
     .na.fill({"Sales":0})
     .groupBy("Region")
     .agg(sum("Sales").alias("Total_Revenue)")))