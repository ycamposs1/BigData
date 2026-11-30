"""Job 2 (v2): silver -> gold.

Agrega por estación y día (hora local de Lima), aplica la regla de promedio válido (R8),
marca el día con dos umbrales y construye las variables del modelo usando solo información
disponible al cierre del día D para predecir el día D+1.
  gold/features_diarias     una fila por estación y día
  gold/reporte_positivos    días sobre cada umbral por estación y año (insumo de 1.4 y 4.1)

Cambios respecto a v1 (contrato gold v2):
  - pm25_media_manana: objetivo CONTINUO (PM2.5 medio del día D+1), lo usa la LSTM.
  - y_alerta_manana: objetivo binario con el umbral operativo (25 µg/m³, INCA "Mala").
  - y_supera_eca_manana se mantiene (50 µg/m³, ECA legal).
  - Rezagos nuevos: anteayer, cambio diario, desviación y días válidos de la ventana de 7 días.
  - La línea base de persistencia se calcula para los dos umbrales y por periodo (2022 / 2023-2024).

Ejecutar:  spark-submit --master yarn src/job2_gold.py
"""
from pyspark.sql import Window, functions as F

import config as C
from comun import ReporteCalidad, crear_spark, cronometro, escribir_parquet, guardar_csv_local


def media_valida(horas, media):
    """R8: el promedio diario solo existe si hay al menos MIN_HORAS_VALIDAS horas medidas."""
    return F.when(F.col(horas) >= C.MIN_HORAS_VALIDAS, F.col(media))


def marca(col, umbral):
    """1 si el promedio diario supera el umbral, 0 si no, nulo si el día no tiene promedio válido."""
    return F.when(F.col(col).isNotNull(), (F.col(col) > umbral).cast("int"))


def traer_dia(diario, columnas, desfase, sufijo):
    """Pega a la fila del día D el valor del día D+desfase, buscándolo por FECHA (no por posición):
    si falta un día en la serie, el valor queda nulo en lugar de tomar el de otro día.
    desfase=+1 -> mañana (objetivo); desfase=-1 -> ayer; desfase=-2 -> anteayer."""
    return diario.select("estacion",
                         F.date_add(F.col("fecha"), -desfase).alias("fecha"),
                         *[F.col(c).alias(f"{c}_{sufijo}") for c in columnas])


def construir_diario(h):
    """Horario (silver) -> una fila por estación y día con promedios válidos (R8) y marcas de umbral.
    Es una función aparte para que la prueba de escalabilidad (3.7) ejecute exactamente este código."""
    return (h.withColumn("fecha", F.to_date("fecha_hora"))
                   .groupBy("estacion", "fecha")
                   .agg(F.count("pm2_5").alias("horas_pm25"), F.avg("pm2_5").alias("_pm25"),
                        F.max("pm2_5").alias("pm25_max_horaria"),
                        F.count("pm10").alias("horas_pm10"), F.avg("pm10").alias("_pm10"),
                        F.count("no2").alias("horas_no2"), F.avg("no2").alias("_no2"),
                        F.count("t2m").alias("horas_meteo"),
                        F.avg("t2m").alias("t2m_media"), F.max("t2m").alias("t2m_max"),
                        F.min("t2m").alias("t2m_min"), F.avg("rh2m").alias("rh2m_media"),
                        F.avg("ws10m").alias("ws10m_media"), F.sum("prectotcorr").alias("precip_dia_mm"),
                        F.avg("ps").alias("ps_media"))
                   .select("estacion", "fecha", "horas_pm25", "pm25_max_horaria", "horas_meteo",
                           media_valida("horas_pm25", "_pm25").alias("pm25_media_24h"),
                           media_valida("horas_pm10", "_pm10").alias("pm10_media_24h"),
                           media_valida("horas_no2", "_no2").alias("no2_media_24h"),
                           "t2m_media", "t2m_max", "t2m_min", "rh2m_media", "ws10m_media",
                           "precip_dia_mm", "ps_media")
                   .withColumn("supera_eca", marca("pm25_media_24h", C.ECA_PM25_24H))
                   .withColumn("supera_umbral", marca("pm25_media_24h", C.UMBRAL_ALERTA_PM25)))


def construir_features(diario):
    """Variables: todo lo que se conoce al cierre del día D. El objetivo es el día D+1."""
    dias = F.datediff(F.col("fecha"), F.lit("1970-01-01"))
    movil7 = Window.partitionBy("estacion").orderBy(dias).rangeBetween(-6, 0)   # D-6 .. D, por fecha
    return (diario
        .join(traer_dia(diario, ["pm25_media_24h", "supera_eca", "supera_umbral"], +1, "manana"),
              ["estacion", "fecha"], "left")
        .join(traer_dia(diario, ["pm25_media_24h", "supera_eca"], -1, "ayer"), ["estacion", "fecha"], "left")
        .join(traer_dia(diario, ["pm25_media_24h"], -2, "anteayer"), ["estacion", "fecha"], "left")
        .withColumn("pm25_media_7d", F.avg("pm25_media_24h").over(movil7))
        .withColumn("pm25_std_7d", F.stddev("pm25_media_24h").over(movil7))
        .withColumn("dias_validos_7d", F.count("pm25_media_24h").over(movil7))
        .withColumn("pm25_cambio_1d", F.col("pm25_media_24h") - F.col("pm25_media_24h_ayer"))
        .withColumn("amplitud_termica", F.col("t2m_max") - F.col("t2m_min"))
        .withColumn("mes", F.month("fecha"))
        .withColumn("dia_semana", F.dayofweek("fecha"))          # 1 = domingo
        .withColumn("anio", F.year("fecha"))
        .withColumnRenamed("pm25_media_24h_manana", "pm25_media_manana")
        .withColumnRenamed("supera_eca_manana", "y_supera_eca_manana")
        .withColumnRenamed("supera_umbral_manana", "y_alerta_manana"))


def main():
    spark = crear_spark("job2_silver_a_gold")
    rep = ReporteCalidad("job2")
    with cronometro("job2_gold"):
        h = spark.read.parquet(f"{C.SILVER}/aire_meteo_horaria")
        diario = construir_diario(h).persist()

        r = diario.agg(F.count("*").alias("dias"),
                       F.sum(F.col("pm25_media_24h").isNull().cast("int")).alias("sin_media")).first()
        rep.agregar("DIARIO", "R8", f"días-estación sin promedio válido de PM2.5 (< {C.MIN_HORAS_VALIDAS} h)",
                    r["sin_media"], r["dias"])

        features = construir_features(diario)
        escribir_parquet(features, f"{C.GOLD}/features_diarias", ["estacion", "fecha"])

        # Reporte de positivos con los dos umbrales: ¿cuántos días hay para entrenar y probar?
        positivos = (diario.groupBy("estacion", F.year("fecha").alias("anio"))
                     .agg(F.count("*").alias("dias_con_datos"),
                          F.count("pm25_media_24h").alias("dias_validos"),
                          F.sum("supera_eca").alias("dias_supera_eca"),
                          F.sum("supera_umbral").alias("dias_supera_umbral"))
                     .withColumn("pct_supera", F.round(100 * F.col("dias_supera_eca") / F.col("dias_validos"), 2))
                     .withColumn("pct_supera_umbral",
                                 F.round(100 * F.col("dias_supera_umbral") / F.col("dias_validos"), 2))
                     .orderBy("estacion", "anio"))
        positivos.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{C.GOLD}/reporte_positivos")
        guardar_csv_local(positivos, "reporte_positivos.csv")

        # Filas evaluables: PM2.5 válido hoy (para predecir) y mañana (para comparar).
        g = spark.read.parquet(f"{C.GOLD}/features_diarias")
        evaluable = g.filter(F.col("pm25_media_24h").isNotNull() & F.col("pm25_media_manana").isNotNull())
        rep.agregar("GOLD", "R11", "días-estación con PM2.5 válido hoy y mañana (filas evaluables)",
                    evaluable.count(), r["dias"])

        # Línea base de persistencia ("mañana será igual que hoy") en prueba, para los dos umbrales.
        # 2022 se separa porque concentra casi todos los días sobre el ECA del periodo de prueba.
        prueba = (evaluable.filter(F.col("anio") >= C.ANIO_INICIO_PRUEBA)
                  .withColumn("periodo", F.when(F.col("anio") == 2022, F.lit("2022"))
                                          .otherwise(F.lit("2023-2024"))))

        def resumen_persistencia(hoy, manana, umbral):
            return (prueba.groupBy("estacion", "periodo")
                    .agg(F.count("*").alias("dias_evaluables"),
                         F.sum(manana).alias("positivos"),
                         F.sum(hoy).alias("alertas"),
                         F.sum(F.col(hoy) * F.col(manana)).alias("aciertos"))
                    .withColumn("umbral", F.lit(umbral)))

        persistencia = (resumen_persistencia("supera_umbral", "y_alerta_manana", C.UMBRAL_ALERTA_PM25)
                        .unionByName(resumen_persistencia("supera_eca", "y_supera_eca_manana", C.ECA_PM25_24H))
                        .select("umbral", "estacion", "periodo", "dias_evaluables",
                                "positivos", "alertas", "aciertos")
                        .orderBy("umbral", "estacion", "periodo"))
        guardar_csv_local(persistencia, "linea_base_persistencia_prueba.csv")
        rep.guardar(spark)
        positivos.show(200, truncate=False)
        persistencia.show(50, truncate=False)
        diario.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
