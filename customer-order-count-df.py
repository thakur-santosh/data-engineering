from pyspark.sql import SparkSession
from pyspark.sql import functions as func
from pyspark.sql.types import StructType , StructField , StringType , IntegerType , FloatType


spark = SparkSession.builder.appName("MinTemp").getOrCreate()

#build schema as the file dont have header

schema = StructType([
    StructField("customer_id" , StringType(), True),
    StructField("order_id" , IntegerType() , True),
    StructField("amount_spent" , FloatType(),True)
])

df = spark.read.schema(schema).csv("file:///Sparkcourse/customer-orders.csv")
df.printSchema()

customerWithAmount = df.select("customer_id","amount_spent")
# customerWithAmount.show()
cusTotalSpending = customerWithAmount.groupBy("customer_id").sum("amount_spent").withColumnRenamed("sum(amount_spent)", "total_spent")
cusTotalSpendingSorted = cusTotalSpending.sort(func.desc("total_spent"))
# cusTotalSpendingSorted.show(cusTotalSpendingSorted.count())
cusTotalSpendingSorted.show()

spark.stop()