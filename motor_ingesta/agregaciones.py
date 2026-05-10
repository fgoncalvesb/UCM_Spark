from pathlib import Path
import pandas as pd

from pyspark.sql import SparkSession, DataFrame as DF, functions as F, Window

def aniade_hora_utc(spark: SparkSession, df: DF) -> DF:
    """
    Función auxiliar que agregará a un DataFrame de Spark de vuelos, una columna nueva llamada "FlightTime", con la hora, minutos y
    segundos del vuelo, adaptados a la zona horaria de origen.

    :param spark: Sesión de Spark que se utilizará para crear un dataframe auxiliar con las zonas horarias y las nomenclaturas IATA.
    :param df: DataFrame de Spark al que se le agregará la columna "FlighTime"
    :return: Devuelve un DataFrame de Spark, basado en el original
             pero con la nueva columna FlightTime con el timestamp de vuelo y adaptada a la zona horaria de origen.
    """

    path_timezones = str(Path(__file__).parent) + "/resources/timezones.csv"
    timezones_pd = pd.read_csv(path_timezones)
    timezones_df = spark.createDataFrame(timezones_pd)

    df_with_tz = df.join(timezones_df, on = (df.Origin == timezones_df.iata_code), how = "left_outer")

    df_with_tz = df_with_tz.withColumn("castedHour", F.lpad(df_with_tz.DepTime.cast("string"), 4, "0"))
    df_with_tz = df_with_tz.withColumn("FlightTime", (F.concat(df_with_tz.FlightDate.cast("string"),
                                                               F.lit(" "),
                                                               df_with_tz.castedHour.substr(1, 2),
                                                               F.lit(":"),
                                                               df_with_tz.castedHour.substr(3, 2),
                                                               F.lit(":00")
                                                               )
                                                      )
                                       .cast("timestamp")
                                       )
    df_with_tz = df_with_tz.withColumn("FlightTime", F.to_utc_timestamp(df_with_tz.FlightTime, df_with_tz.iana_tz)) \
        .drop("iata_code", "iana_tz", "windows_tz", "castedHour")

    df_with_flight_time = df_with_tz

    return df_with_flight_time

def aniade_intervalos_por_aeropuerto(df: DF) -> DF:
    """
    Función auxiliar que agregará a un DataFrame de Spark de vuelos, información del siguiente vuelo que sale del mismo aeropuerto.

    :param df: DataFrame de Spark al que se le agregará la información.
    :return: Devolverá un DataFrame de Spark con 3 nuevas columnas: FlightTime_next, que es la hora del próximo vuelo,
             Airline_next, que es la aerolínea de dicho vuelo y diff_next, que es la diferencia en minutos entre el vuelo de esa
             linea y el siguiente.
    """

    w = Window.partitionBy(F.col("Origin")).orderBy("FlightTime")

    df = df.withColumn("FlightTime_next", F.lag("FlightTime", -1).over(w))
    df = df.withColumn("Airline_next", F.lag("Reporting_Airline", -1).over(w))
    df = df.withColumn("diff_next", F.col("FlightTime_next").cast("long") \
                                       - F.col("FlightTime").cast("long"))

    df_with_next_flight = df

    return df_with_next_flight
