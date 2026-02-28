from pyspark import SparkConf,SparkContext

conf = SparkConf().setMaster("local").setAppName("FriendsAge")
sc = SparkContext(conf = conf)

def parseLines(line : any):
    fields = line.split(',')
    age = int(fields[2])
    numFriends = int(fields[3])
    return (age , numFriends)

lines = sc.textFile("file:///Sparkcourse/fakefriends.csv")
rdd = lines.map(parseLines)

totalsByAge = rdd.mapValues(lambda x : (x,1)).reduceByKey(lambda x,y:(x[0]+y[0],x[1]+y[1]))
avgByAge = totalsByAge.mapValues(lambda x : x[0] / x[1])

results = avgByAge.collect()
for res in results:
    print(res)

