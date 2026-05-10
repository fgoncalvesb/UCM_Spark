
from pyspark.sql import DataFrame as DF, functions as F, SparkSession

class MotorIngesta:
    """
    Clase que utilizará una sesión de Spark para consumir ficheros jsons de vuelos, transformándolos en un DataFrame de Spark
    para adaptarlos según la configuración específica que se señale.
    """
    def __init__(self, config: dict):
        """
        Constructor de la clase MotorIngesta. Guardará un diccionario de configuración y la sesión de Spark a utilizar.

        :param config_file: Diccionario de configuración a utilizar, que señalará estructura de campos, comentarios,
                            tabla de salida, número de particiones y tipo de entorno.
        """
        self.config = config
        self.spark = SparkSession.builder.getOrCreate()

    def ingesta_fichero(self, json_path: str) -> DF:
        """
        Método de la clase MotorIngesta, que lee un fichero json, lo aplana y lee del mismo los campos señalados
        en el fichero de configuración, adaptándolos al tipo definido y agregando el comentario correspondiente.

        :param json_path: La ruta física del fichero json a procesar.
        :return: Devuelve el DataFrame de Spark que da como resultado de la transformación del fichero json.
        """

        flights_day_df = self.spark.read.option("header", "true")\
                                        .option("inferSchema", "true")\
                                        .json(json_path)

        aplanado_df = self.aplana_df(flights_day_df)
        lista_obj_column = [ diccionario["name"] for diccionario in self.config["data_columns"] ]
        resultado_df = aplanado_df.select(lista_obj_column)

        for column in self.config["data_columns"]:
            this_column = column["name"]
            this_type = column["type"]
            this_comment = column["comment"]
            resultado_df = resultado_df.withColumn(this_column,resultado_df[this_column].cast(this_type))\
                                       .withMetadata(this_column, {"comment" : this_comment})

        return resultado_df

    @staticmethod
    def aplana_df(df: DF) -> DF:
        """
        Aplana un DataFrame de Spark que tenga columnas de tipo array y de tipo estructura.

        :param df: DataFrame de Spark que contiene columnas de tipo array o columnas de tipo estructura, incluyendo
                   cualquier nivel de anidamiento y también arrays de estructuras. Asumimos que los nombres de los
                   campos anidados son todos distintos entre sí, y no van a coincidir cuando sean aplanados.
        :return: DataFrame de Spark donde todas las columnas de tipo array han sido explotadas y las estructuras
                 han sido aplanadas recursivamente.
        """
        to_select = []
        schema = df.schema.jsonValue()
        fields = schema["fields"]
        recurse = False

        for f in fields:
            if f["type"].__class__.__name__ != "dict":
                to_select.append(f["name"])
            else:
                if f["type"]["type"] == "array":
                    to_select.append(F.explode(f["name"]).alias(f["name"]))
                    recurse = True
                elif f["type"]["type"] == "struct":
                    to_select.append(f"{f['name']}.*")
                    recurse = True

        new_df = df.select(*to_select)
        return MotorIngesta.aplana_df(new_df) if recurse else new_df
