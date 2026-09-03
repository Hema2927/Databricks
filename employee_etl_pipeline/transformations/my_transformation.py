from pyspark import pipelines as dp

@dp.table
def employee_bronze():
    return spark.read.csv(
        "/mnt/data/employee.csv",
        header=True,
        inferSchema=True
    )