from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("CovidAnalysis").getOrCreate()
df = spark.read.csv("owid-covid-data.csv", header=True, inferSchema=True)df.show(5)          # Preview first 5 rows
df.printSchema()    # Check column types
df.count()          # Total rows
df.describe().show() # Summary statisticsclean_df = df.dropna()
clean_df = df.dropna()filled
filled_df = df.fillna(0)
pakistan_df = df.filter(df.country == "Pakistan")
pakistan_df.groupBy("country").agg(
    {"total_cases": "max", "total_deaths": "max"}
).show()
global_totals = df.groupBy("country").agg(
    {"total_cases": "max", "total_deaths": "max"}
).orderBy("max(total_cases)", ascending=False)

global_totals.show(10)
df.groupBy("continent").avg("total_cases").show()
df.select("country", "total_cases").show(5)
df.filter(df.total_cases > 1000000).show(5)
df.withColumn("Cases_in_Millions", df.total_cases / 1_000_000).show(5)
df.withColumnRenamed("total_cases", "Cases")
global_totals.coalesce(1).write.mode("overwrite").option("header", True).csv("C:/covid_output")
