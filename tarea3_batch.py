from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

def main():
    # 1. INICIALIZACIÓN
    spark = SparkSession.builder \
        .appName("Tarea3_Batch_UNAD") \
        .getOrCreate()
    
    # Reducir logs para ver solo resultados
    spark.sparkContext.setLogLevel("ERROR")

    print("\n" + "="*60)
    print(" ANÁLISIS BATCH: VENTAS GLOBALES DE VIDEOJUEGOS ")
    print("="*60)

    # 2. CARGA DE DATOS (Fuente Original: HDFS)
    path_hdfs = "hdfs://localhost:9000/Tarea3/Batch/vgsales.csv"
    df = spark.read.format("csv") \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .load(path_hdfs)
    
    print(f"\n[OK] Datos cargados. Total registros: {df.count()}")

    # 3. LIMPIEZA DE DATOS
    # Eliminamos nulos y corregimos el tipo de dato de la columna 'Year'
    df_limpio = df.dropna() \
        .filter(F.col("Year") != "N/A") \
        .withColumn("Year", F.col("Year").cast(IntegerType()))

    # 4. ANÁLISIS EXPLORATORIO DE DATOS (EDA)
    print("\n--- 1. ESQUEMA DE DATOS ---")
    df_limpio.printSchema()

    print("\n--- 2. ESTADÍSTICAS DESCRIPTIVAS (Ventas Globales en Millones) ---")
    df_limpio.select("Global_Sales").summary().show()

    # 5. TRANSFORMACIONES
    
    # Transformación A: Ventas totales por Género
    print("\n--- 3. TRANSFORMACIÓN: TOP 10 GÉNEROS MÁS VENDIDOS ---")
    df_limpio.groupBy("Genre") \
        .agg(F.round(F.sum("Global_Sales"), 2).alias("Ventas_Totales")) \
        .orderBy(F.desc("Ventas_Totales")) \
        .show(10)

    # Transformación B: Top 10 Plataformas con más títulos lanzados
    print("\n--- 4. TRANSFORMACIÓN: PLATAFORMAS CON MÁS TÍTULOS ---")
    df_limpio.groupBy("Platform") \
        .count() \
        .orderBy(F.desc("count")) \
        .show(10)

    # Transformación C: El juego más vendido de la historia según el dataset
    print("\n--- 5. RESULTADO: TÍTULO LÍDER EN EL MERCADO ---")
    lider = df_limpio.orderBy(F.desc("Global_Sales")).first()
    print(f"Juego: {lider['Name']} | Ventas: {lider['Global_Sales']}M | Año: {lider['Year']}")

    print("\n" + "="*60)
    spark.stop()

if __name__ == "__main__":
    main()