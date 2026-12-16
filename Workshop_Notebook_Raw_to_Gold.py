# Databricks notebook source
# MAGIC %md
# MAGIC # Workshop Notebook: Messy CSV to Clean Table
# MAGIC
# MAGIC **Goal:** take 3 messy CSV files (customers, products, orders), clean them, join them, and make ONE table called `gold_sales` for Power BI.
# MAGIC
# MAGIC **Three layers (medallion)**
# MAGIC - **Bronze** = the raw CSV files in the Volume, untouched
# MAGIC - **Silver** = cleaned tables
# MAGIC - **Gold** = one joined table for Power BI
# MAGIC
# MAGIC Run the cells top to bottom with Shift + Enter. There is ONE pause after Cell 1: upload the 3 CSV files.

# COMMAND ----------

from pyspark.sql.functions import trim, upper, lower, initcap, regexp_replace, col, to_date

catalog = spark.sql("SELECT current_catalog()").first()[0]    # usually "workspace"
schema  = spark.sql("SELECT current_schema()").first()[0]     # usually "default"

spark.sql("CREATE VOLUME IF NOT EXISTS workshop_raw")         # folder for our raw files
path = f"/Volumes/{catalog}/{schema}/workshop_raw"            # full path of that folder
print("Upload your 3 CSV files to:", path)

# COMMAND ----------

# MAGIC %md
# MAGIC ## STOP: upload the 3 CSV files now
# MAGIC
# MAGIC Catalog (left sidebar) -> your catalog -> `default` -> Volumes -> `workshop_raw` -> **Upload to this volume**.
# MAGIC
# MAGIC Select `customers.csv`, `products.csv` and `orders.csv`. Then run Cell 2.

# COMMAND ----------

# MAGIC %md
# MAGIC ## BRONZE: read the raw files

# COMMAND ----------

display(dbutils.fs.ls(path))                                   # should show 3 files

customers = spark.read.csv(f"{path}/customers.csv", header=True)   # header=True: first row = column names
products  = spark.read.csv(f"{path}/products.csv",  header=True)
orders    = spark.read.csv(f"{path}/orders.csv",    header=True)

print(customers.count(), "customers |", products.count(), "products |", orders.count(), "orders")
display(customers)

# COMMAND ----------

print("Customer rows:", customers.count(), "| unique customer IDs:", customers.select("customer_id").distinct().count())
print("Orders with no quantity:", orders.filter("quantity IS NULL").count())

display(orders.groupBy("payment_mode").count())    # same payment mode spelled many ways
display(customers.groupBy("city").count())         # same city spelled many ways

# COMMAND ----------

# MAGIC %md
# MAGIC ## SILVER: clean the data
# MAGIC
# MAGIC Each cell does the same kind of fixes: remove extra spaces (`trim`), fix capital letters, fill empty values, fix data types, remove duplicates.

# COMMAND ----------

silver_customers = (customers
    .withColumn("customer_id", upper(trim("customer_id")))                   # c001 -> C001
    .withColumn("first_name",  initcap(trim("first_name")))                  # " aarav " -> Aarav
    .withColumn("last_name",   initcap(trim("last_name")))                   # SHARMA -> Sharma
    .withColumn("email",       lower(trim("email")))                         # always lower case
    .withColumn("city",        initcap(trim(regexp_replace("city", " +", " "))))  # " pune " -> Pune
    .replace("Bangalore", "Bengaluru", subset=["city"])                      # one official name
    .fillna({"email": "Not Provided", "city": "Unknown"})                    # real NULLs
    .replace("", "Not Provided", subset=["email"])                           # e-mails that were only spaces
    .drop("signup_date")                                                     # not needed for the report
    .dropDuplicates())                                                       # remove duplicate rows

silver_customers.write.mode("overwrite").saveAsTable("silver_customers")     # save as a table
print("customers:", customers.count(), "->", silver_customers.count())

# COMMAND ----------

silver_products = (products
    .withColumn("product_id",   upper(trim("product_id")))
    .withColumn("product_name", trim(regexp_replace("product_name", " +", " ")))   # "USB  Cable " -> "USB Cable"
    .withColumn("category",     initcap(trim("category")))                         # ELECTRONICS -> Electronics
    .fillna({"category": "Uncategorized"})                                         # empty category
    .withColumn("unit_price",   col("unit_price").cast("double"))                  # text -> number
    .withColumn("cost_price",   col("cost_price").cast("double"))
    .dropDuplicates())

silver_products.write.mode("overwrite").saveAsTable("silver_products")
print("products:", products.count(), "->", silver_products.count())

# COMMAND ----------

silver_orders = (orders
    .withColumn("order_id",     upper(trim("order_id")))
    .withColumn("order_date",   to_date("order_date"))                 # text -> date
    .withColumn("customer_id",  upper(trim("customer_id")))
    .withColumn("product_id",   upper(trim("product_id")))
    .withColumn("quantity",     col("quantity").cast("int"))           # text -> whole number
    .withColumn("discount_pct", col("discount_pct").cast("double"))    # text -> number
    .withColumn("payment_mode", upper(trim("payment_mode")))           # upi / Upi -> UPI
    .withColumn("order_status", initcap(trim("order_status")))         # DELIVERED -> Delivered
    .fillna({"discount_pct": 0, "payment_mode": "UNKNOWN"})            # empty values
    .dropna(subset=["quantity"])                                       # drop rows with no quantity
    .dropDuplicates())

silver_orders.write.mode("overwrite").saveAsTable("silver_orders")
print("orders:", orders.count(), "->", silver_orders.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## GOLD: join into one table

# COMMAND ----------

gold_sales = (silver_orders
    .join(silver_customers, "customer_id", "left")     # add customer name and city
    .join(silver_products,  "product_id",  "left")     # add product name, category, prices
    .select("order_id", "order_date", "customer_id", "first_name", "last_name", "city",
            "product_id", "product_name", "category", "quantity", "unit_price", "cost_price",
            "discount_pct", "payment_mode", "order_status"))

gold_sales.write.mode("overwrite").saveAsTable("gold_sales")   # Power BI will read this table
print("gold_sales rows:", gold_sales.count())
display(gold_sales.limit(10))

# COMMAND ----------

display(spark.sql("""
    SELECT order_status,
           COUNT(*) AS orders,
           ROUND(SUM(quantity * unit_price * (1 - discount_pct / 100)), 2) AS net_sales
    FROM gold_sales
    GROUP BY order_status
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Done
# MAGIC
# MAGIC `gold_sales` is ready. Next: connect Power BI Desktop to the SQL Warehouse and import this table.
