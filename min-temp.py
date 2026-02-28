from pyspark import SparkContext , SparkConf

conf  = SparkConf().setMaster("local").setAppName("MinTemperature")
sc = SparkContext(conf = conf)

def parseLine(line):
    field = line.split(',')
    stationId = field[0]
    entryType = field[2]
    temp = float(field[3]) * 0.1 * (9.0/5.0) + 32.0
    return (stationId,entryType,temp)


lines = sc.textFile("file:///Sparkcourse/1800.csv")
#convert to key value format 
parsedLines = lines.map(parseLine)
#filter the parse data based on TMIN for minimum temp
# min_temps = parsedLines.filter(lambda x : "TMIN" in x[1])
min_temps = parsedLines.filter(lambda x : "TMAX" in x[1])
#remove the TMIN because its not needed after filter
station_temps = min_temps.map(lambda x : (x[0], x[2]))
# reduce by key to have the min temp for a single station till now\
# min_temp_per_station = station_temps.reduceByKey(lambda x,y : min(x,y))
min_temp_per_station = station_temps.reduceByKey(lambda x,y : max(x,y))

result = min_temp_per_station.collect()
for line in result:
    print(line[0] + "\t{:.2f}F ".format(line[1]))