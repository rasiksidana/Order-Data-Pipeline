"""Downloads the libraries that let Spark read Kafka and write to PostgreSQL."""
import sys
import urllib.request

MAVEN = "https://repo1.maven.org/maven2"
SPARK = "4.3.0"
JARS = [
    f"org/apache/spark/spark-sql-kafka-0-10_2.13/{SPARK}/spark-sql-kafka-0-10_2.13-{SPARK}.jar",
    f"org/apache/spark/spark-token-provider-kafka-0-10_2.13/{SPARK}/spark-token-provider-kafka-0-10_2.13-{SPARK}.jar",
    "org/apache/kafka/kafka-clients/3.9.2/kafka-clients-3.9.2.jar",
    "org/apache/commons/commons-pool2/2.13.1/commons-pool2-2.13.1.jar",
    "org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar",
]

for jar in JARS:
    target = f"{sys.argv[1]}/{jar.rsplit('/', 1)[1]}"
    urllib.request.urlretrieve(f"{MAVEN}/{jar}", target)
    print("Downloaded", target)
