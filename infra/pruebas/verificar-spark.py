"""Comprueba ejecución distribuida y acceso de Spark a Parquet en HDFS."""

from uuid import uuid4

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


spark = SparkSession.builder.appName("verificacion-cluster").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
configuration = spark.sparkContext._jsc.hadoopConfiguration()
filesystem = spark.sparkContext._jvm.org.apache.hadoop.fs.FileSystem.get(configuration)
path_text = f"/raw/verificacion-spark-{uuid4().hex}"
path = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(path_text)

try:
    assert spark.sparkContext.master == "spark://spark-master:7077"
    assert configuration.get("fs.defaultFS") == "hdfs://namenode:9000"
    assert spark.sparkContext.parallelize([1, 2, 3, 4], 2).map(lambda value: value + 1).sum() == 14
    spark.range(10).write.mode("error").parquet(path_text)
    result = spark.read.parquet(path_text).agg(
        F.count("*").alias("filas"), F.sum("id").alias("suma")
    ).first()
    assert result["filas"] == 10 and result["suma"] == 45
    print("Spark distribuido y Parquet en HDFS verificados: 10 filas, suma 45")
finally:
    filesystem.delete(path, True)
    spark.stop()
