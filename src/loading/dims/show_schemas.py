
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("NYC-Taxi-Dimensions-Schema")
    .getOrCreate()
)

BASE_PATH = "NYC-Taxi/gold/facts"

facts = [
    "revenue_fact"
    
]

for dim_name in facts:
    path = f"{BASE_PATH}/{dim_name}"

    print("\n" + "=" * 80)
    print(f"Fact: {dim_name}")
    print(f"PATH: {path}")
    print("=" * 80)

    try:
        df = spark.read.parquet(path)

        print("\n--- Schema (Tree Format) ---")
        df.printSchema()

        print("\n--- Schema (Hive SQL Format) ---")
        for field in df.schema.fields:
            print(f"{field.name} {field.dataType.simpleString()},")

    except Exception as e:
        print(f"ERROR reading {dim_name}: {e}")

spark.stop()
