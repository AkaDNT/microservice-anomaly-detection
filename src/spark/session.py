from pyspark.sql import SparkSession


def create_spark(app_name: str = "MicroserviceAnomalyDetection") -> SparkSession:
    """
    Create a local SparkSession for Sprint 1 log preprocessing.

    local[*] uses all available local CPU cores.
    driver.memory=4g is safe for a 16GB RAM machine.
    shuffle.partitions=8 is enough for the current Train-Ticket dataset.
    """
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.default.parallelism", "8")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.ui.showConsoleProgress", "true")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    return spark