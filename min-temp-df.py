from pyspark.sql import SparkSession
from pyspark.sql import functions as func
from pyspark.sql.types import StructType , StructField , StringType , IntegerType , FloatType


spark = SparkSession.builder.appName("MinTemp").getOrCreate()

#build schema for the table because table dont have header
schema = StructType([
    StructField("StationId",StringType(),True),
    StructField("data" , IntegerType(), True),
    StructField("measureType", StringType(), True),
    StructField("temperature",FloatType(), True)
])

df = spark.read.schema(schema).csv("file:///Sparkcourse/1800.csv")
df.printSchema()

minTemp = df.filter(df.measureType == "TMIN")
# minTemp.show()

stationView = minTemp.select("StationId","temperature")
# stationView.show()

minTempByStation = stationView.groupBy("StationId").min("temperature")
minTempByStation.show()


spark.stop()