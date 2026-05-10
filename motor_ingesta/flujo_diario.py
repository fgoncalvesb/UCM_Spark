import json
from datetime import timedelta
from loguru import logger
from motor_ingesta.motor_ingesta import MotorIngesta
from motor_ingesta.agregaciones import aniade_hora_utc, aniade_intervalos_por_aeropuerto

from pyspark.sql import SparkSession, functions as F

class FlujoDiario:
    """
    Clase que sirve para definir el flujo de procesamiento de distintos ficheros jsons de vuelos, guardándolos
    en una tabla en una tabla externa de spark, según una ruta definida eun un spark-warehouse local.
    """

    def __init__(self, config_file: str):
        """
        Constructor de la clase FlujoDiario. Creará una sesión de Spark, definiendo la ruta del spark-warehouse local y
        guardando la ruta del fichero de configuración que luego utilizará en el método procesa_diario para la carga
        del mismo.

        :param config_file: Ruta del fichero json de configuración, que se lee como diccionario y
                            que luego se utiliza en una instancia de MotorIngesta en el método procesa_diario.
        """

        # spark.sql.legacy.allowNonEmptyLocationInCTAS es Para permitir sobreescribir la ruta de /spark-warehouse
        self.spark = SparkSession.builder\
            .config("spark.sql.warehouse.dir", "../spark-warehouse")\
            .config("spark.sql.legacy.allowNonEmptyLocationInCTAS","true")\
            .enableHiveSupport()\
            .getOrCreate()

        with open(config_file, 'r') as file: self.config = json.load(file)
        file.close()

    def procesa_diario(self, data_file: str):
        """
        Método de la clase FlujoDiario, que según la ruta de un fichero json de vuelos a procesar, crea una instancia
        de MotorIngesta con el diccionario de configuración de la clase FlujoDiario. Llamará a la función auxiliar
        aniade_hora_utc para añadir la hora según la zona horaria de origen y luego le aplicará al set la
        información del siguiente vuelo con ayuda de la función aniade_intervalos_por_aeropuerto, pero sin antes
        haber corregido la información faltante en la información del día anterior, que necesitaba datos del día actual.

        :param data_file: Ruta del fichero json de vuelos a procesar.
        :return: No devuelve nada, ya que la información quedará guardada en la tabla de output señalada en el fichero
                 de configuración utilizado.

        """

        try:

            motor_ingesta = MotorIngesta(self.config)
            self.spark.sql("create database if not exists default")
            flights_df = motor_ingesta.ingesta_fichero(data_file).cache()
            tabla_vuelos = self.config["output_table"]

            # Quiero que sólo escriba la tabla, si no existe.
            if self.spark.catalog.tableExists(self.config["output_table"]):
                pass
            else:
                flights_df \
                    .write \
                    .option("path", "../spark-warehouse") \
                    .option("numPartitions", self.config["output_partitions"]) \
                    .partitionBy("FlightDate").saveAsTable(tabla_vuelos)

            flights_with_utc = aniade_hora_utc(self.spark,flights_df)

            dia_actual = flights_df.first().FlightDate
            dia_previo = dia_actual - timedelta(days=1)
            try:
                flights_previo = self.spark.read.table(tabla_vuelos).where(F.col("FlightDate") == dia_previo)
                logger.info(f"Leída partición del día {dia_previo} con éxito")
            except Exception as e:
                logger.info(f"No se han podido leer datos del día {dia_previo}: {str(e)}")
                flights_previo = None

            if flights_previo and flights_previo.count() > 0:

                flights_with_utc = flights_with_utc.withColumn("FlightTime_next",F.lit(None).cast("timestamp"))
                flights_with_utc = flights_with_utc.withColumn("Airline_next", F.lit(None).cast("string"))
                flights_with_utc = flights_with_utc.withColumn("diff_next", F.lit(None).cast("bigint"))
                flights_with_utc = flights_with_utc.select(flights_previo.columns)

                df_unido = flights_previo.union(flights_with_utc)

                # Spark no permite escribir en la misma tabla de la que estamos leyendo. Por eso salvamos
                df_unido.write.mode("overwrite").saveAsTable("tabla_provisional")
                df_unido = self.spark.read.table("tabla_provisional")

            else:
                df_unido = flights_with_utc           # lo dejamos como está

            df_with_next_flight = aniade_intervalos_por_aeropuerto(df_unido)

            df_with_next_flight\
                .coalesce(self.config["output_partitions"])\
                .write.mode("overwrite").option("partitionOverwriteMode", "dynamic").option("path", "../spark-warehouse")\
                .option("numPartitions", self.config["output_partitions"]) \
                .option("mergeSchema", "true")\
                .saveAsTable(tabla_vuelos)

            self.spark.sql("DROP TABLE IF EXISTS tabla_provisional")

        except Exception as e:
            logger.error(f"No se pudo escribir la tabla del fichero {data_file}")
            raise e


if __name__ == '__main__':
    spark = SparkSession.builder.getOrCreate()   # sólo si lo ejecutas localmente
    #flujo = FlujoDiario("../config/config.json")
    #flujo.procesa_diario("C:/UCM/7.Spark/Workspace/landing/2023-01-01.json" )

    # Recuerda que puedes crear el wheel ejecutando en la línea de comandos: python setup.py bdist_wheel
