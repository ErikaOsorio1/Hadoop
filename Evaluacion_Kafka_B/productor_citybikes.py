import json
import time
import requests
from datetime import datetime, timezone
from kafka import KafkaProducer

# Configuracion de la API y Kafka
URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
BROKER = "172.27.1.16:9092"
TOPICO = "bicing_abastecimiento_ErikaOsorio1"
INTERVALO = 30

# Configuracion del productor Kafka
productor = KafkaProducer(
    bootstrap_servers=BROKER,
    api_version=(2, 4),
    enable_idempotence=False,
    max_block_ms=10000,
    key_serializer=lambda clave: clave.encode("utf-8"),
    value_serializer=lambda valor: json.dumps(valor).encode("utf-8"),
    acks="all"
)

consulta = 0

try:
    while True:
        consulta += 1

        print("\n=== CONSULTA {} ===".format(consulta))
        print("Fecha UTC:", datetime.now(timezone.utc).isoformat())
        print("Topico:", TOPICO)

        try:
            # Consultar API CityBikes
            respuesta = requests.get(URL, timeout=20)
            respuesta.raise_for_status()

            estaciones = respuesta.json()["data"]["stations"]

            print("HTTP:", respuesta.status_code)
            print("Estaciones recibidas:", len(estaciones))

            publicados = 0
            omitidos = 0

            for estacion in estaciones:

                # Validar los campos requeridos
                campos = [
                    "station_id",
                    "num_bikes_available",
                    "num_docks_available",
                    "last_reported"
                ]

                if any(estacion.get(campo) is None for campo in campos):
                    omitidos += 1
                    continue

                # Construir un mensaje JSON por estacion
                registro = {
                    "station_id": str(estacion["station_id"]),
                    "num_bikes_available": int(
                        estacion["num_bikes_available"]
                    ),
                    "num_docks_available": int(
                        estacion["num_docks_available"]
                    ),
                    "last_reported": int(
                        estacion["last_reported"]
                    )
                }

                # Publicar utilizando station_id como clave
                confirmacion = productor.send(
                    TOPICO,
                    key=registro["station_id"],
                    value=registro
                ).get(timeout=20)

                publicados += 1

                print(
                    "Topico:", confirmacion.topic,
                    "| Estacion:", registro["station_id"],
                    "| Bicicletas:", registro["num_bikes_available"],
                    "| Particion:", confirmacion.partition,
                    "| Offset:", confirmacion.offset
                )

            productor.flush()

            print("\n=== RESUMEN ===")
            print("Estaciones publicadas:", publicados)
            print("Registros omitidos:", omitidos)

        except requests.exceptions.RequestException as error:
            print("Error al consultar CityBikes:", error)

        print("Proxima consulta en", INTERVALO, "segundos")
        time.sleep(INTERVALO)

except KeyboardInterrupt:
    print("\nProductor detenido por el usuario.")

finally:
    productor.flush()
    productor.close()
