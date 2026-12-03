# Evaluación Final Big Data — Forma B

## Identificación

- **Estudiante:** Erika Osorio Muñoz
- **Institución:** INACAP
- **Asignatura:** Big Data
- **Fecha:** 03 de diciembre de 2026
- **Usuario GitHub:** ErikaOsorio1

## Descripción

Implementación de una solución de procesamiento Near Real-Time (NRT) para analizar el abastecimiento de bicicletas en las estaciones del sistema Bicing de Barcelona, utilizando CityBikes, Apache Kafka y Apache Spark Structured Streaming.

## Fuente de datos

https://api.citybik.es/gbfs/2/bicing/station_status.json

## Arquitectura

CityBikes → Productor Python → Apache Kafka → Spark Structured Streaming → JSON → Spark Batch → Google Sheets → Looker Studio.

## Configuración de Kafka

- Tópico: `bicing_abastecimiento_ErikaOsorio1`
- Particiones: 3
- Factor de replicación: 1
- Clave de publicación: `station_id`
- Intervalo de consulta: 30 segundos.

## Instrucciones de ejecución

### 1. Activar el entorno Python

```bash
source /root/kafka_usgs/.venv/bin/activate
```

### 2. Ejecutar el productor

```bash
python -u productor_citybikes.py
```

El productor consulta periódicamente la API y publica cada estación como un mensaje JSON independiente, mostrando las confirmaciones de partición y offset.

Se configuró explícitamente el protocolo Kafka 2.4 para resolver problemas de compatibilidad del cliente. La dirección y resolución del nombre del broker corresponden a la infraestructura local utilizada.

### 3. Ejecutar Spark Structured Streaming

Desde otra terminal:

```bash
docker cp procesamiento_spark.py spark-master:/tmp/procesamiento_spark.py

docker exec -it spark-master bash -lc '
/spark/bin/spark-submit \
--master "local[2]" \
--packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 \
/tmp/procesamiento_spark.py streaming
'
```

El programa consume los mensajes, interpreta el JSON mediante un esquema explícito, controla observaciones repetidas y almacena los registros utilizando un checkpoint independiente.

### 4. Calcular los indicadores

Después de detener el productor y finalizar el procesamiento streaming:

```bash
docker exec -it spark-master bash -lc '
/spark/bin/spark-submit \
--master "local[2]" \
/tmp/procesamiento_spark.py indicadores
'
```

Para el cálculo se selecciona la última observación de cada estación según `last_reported`. Los empates se resuelven mediante un orden consistente de partición y offset.

### 5. Recuperar el archivo JSON

```bash
docker exec spark-master bash -lc 'cat /tmp/bicing_indicadores_ErikaOsorio1/part-*.json' > resultados/indicadores.json
```

## Resultados obtenidos

| Indicador | Resultado |
|---|---:|
| Observaciones almacenadas | 5470 |
| Total de estaciones únicas | 547 |
| Estaciones sin bicicletas | 68 |
| Estaciones con bicicletas | 479 |
| Porcentaje de estaciones sin bicicletas | 12,43 % |

Fecha del cálculo: 2026-12-03T18:56:31.611Z (UTC).

Los indicadores fueron calculados mediante Apache Spark y contrastados con el archivo JSON generado.

## Dashboard Looker Studio

[Visualizar dashboard Bicing Barcelona](https://datastudio.google.com/reporting/e5f9338a-047d-491f-83db-914bd7e53872)

La visualización utiliza Google Sheets como fuente de datos y representa un corte analítico manual, no una actualización automática en tiempo real.

## Evidencias

- [Evidencia Apache Kafka](evidencias/kafka.png)
- [Evidencia Apache Spark](evidencias/spark.png)
- [Resultados JSON](resultados/indicadores.json)
