import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType
)
from pyspark.sql.window import Window

# BLOQUE 1: Configuracion
BROKER = "172.27.1.16:9092"
TOPICO = "bicing_abastecimiento_ErikaOsorio1"

CHECKPOINT = "file:///tmp/checkpoint_bicing_ErikaOsorio1"
DATOS = "file:///tmp/bicing_datos_ErikaOsorio1"
RESULTADOS = "file:///tmp/bicing_indicadores_ErikaOsorio1"

spark = (
    SparkSession.builder
    .appName("Evaluacion_Kafka_B_ErikaOsorio1")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "3")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# BLOQUE 2: Esquema explicito
esquema = StructType([
    StructField("station_id", StringType(), True),
    StructField("num_bikes_available", LongType(), True),
    StructField("num_docks_available", LongType(), True),
    StructField("last_reported", LongType(), True)
])


def streaming():

    # BLOQUE 3: Consumo continuo desde Kafka
    entrada = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", BROKER)
        .option("subscribe", TOPICO)
        .option("startingOffsets", "earliest")
        .load()
    )

    # Transformar mensajes JSON
    estaciones = (
        entrada.select(
            F.from_json(
                F.col("value").cast("string"),
                esquema
            ).alias("datos"),
            F.col("partition"),
            F.col("offset")
        )
        .select("datos.*", "partition", "offset")
    )

    # Validar observaciones
    validas = estaciones.filter(
        F.col("station_id").isNotNull() &
        (F.col("num_bikes_available") >= 0) &
        (F.col("num_docks_available") >= 0) &
        (F.col("last_reported") > 0)
    )

    # Controlar observaciones repetidas identicas
    unicas = validas.dropDuplicates([
        "station_id",
        "last_reported",
        "num_bikes_available",
        "num_docks_available"
    ])

    print("=== SPARK STRUCTURED STREAMING ===")
    print("Topico:", TOPICO)
    print("Checkpoint:", CHECKPOINT)
    print("Destino:", DATOS)

    # Persistir datos procesados mediante streaming
    consulta = (
        unicas.writeStream
        .format("json")
        .outputMode("append")
        .option("path", DATOS)
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime="10 seconds")
        .start()
    )

    ultimo_batch = -1

    try:
        while consulta.isActive:

            consulta.awaitTermination(5)

            progreso = consulta.lastProgress

            if progreso:
                batch = progreso["batchId"]

                if batch != ultimo_batch:
                    ultimo_batch = batch

                    print("\n=== MICROBATCH ===")
                    print("Batch:", batch)
                    print("Fecha:", progreso["timestamp"])
                    print(
                        "Registros recibidos:",
                        progreso["numInputRows"]
                    )

    except KeyboardInterrupt:
        print("\nStreaming detenido.")

    finally:
        if consulta.isActive:
            consulta.stop()


def indicadores():

    # BLOQUE 4: Lectura de datos capturados
    registros = spark.read.json(DATOS)

    # Seleccionar la ultima observacion por estacion.
    # En caso de empate, aplicar un orden consistente.
    ventana = Window.partitionBy("station_id").orderBy(
        F.col("last_reported").desc(),
        F.col("partition").desc(),
        F.col("offset").desc()
    )

    ultimas = (
        registros
        .withColumn("fila", F.row_number().over(ventana))
        .filter(F.col("fila") == 1)
        .drop("fila")
    )

    print("=== CONTROL DE OBSERVACIONES ===")
    print("Registros almacenados:", registros.count())
    print("Estaciones unicas:", ultimas.count())

    # BLOQUE 5: Calculo de indicadores
    resultado = ultimas.agg(
        F.count("*").alias("total_estaciones"),

        F.count(
            F.when(F.col("num_bikes_available") == 0, 1)
        ).alias("estaciones_sin_bicicletas"),

        F.count(
            F.when(F.col("num_bikes_available") > 0, 1)
        ).alias("estaciones_con_bicicletas")
    )

    resultado = resultado.withColumn(
        "porcentaje_estaciones_sin_bicicletas",
        F.when(
            F.col("total_estaciones") > 0,
            F.round(
                F.col("estaciones_sin_bicicletas") *
                100.0 / F.col("total_estaciones"),
                2
            )
        ).otherwise(F.lit(None).cast("double"))
    )

    resultado = (
        resultado
        .withColumn(
            "fecha_calculo",
            F.current_timestamp()
        )
        .select(
            "fecha_calculo",
            "total_estaciones",
            "estaciones_sin_bicicletas",
            "estaciones_con_bicicletas",
            "porcentaje_estaciones_sin_bicicletas"
        )
        .cache()
    )

    # BLOQUE 6: Mostrar y exportar resultados
    resultado.count()

    print("\n=== INDICADORES FORMA B ===")
    resultado.show(truncate=False, vertical=True)

    (
        resultado.coalesce(1)
        .write
        .mode("overwrite")
        .json(RESULTADOS)
    )

    print("JSON generado en:", RESULTADOS)

    resultado.unpersist()


# Seleccionar modo de ejecucion
try:
    modo = sys.argv[1] if len(sys.argv) > 1 else "streaming"

    if modo == "streaming":
        streaming()

    elif modo == "indicadores":
        indicadores()

    else:
        print("Modo no reconocido.")

finally:
    spark.stop()
