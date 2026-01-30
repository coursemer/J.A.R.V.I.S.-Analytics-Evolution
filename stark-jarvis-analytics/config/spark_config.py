# spark_config.py
# Configuration centrale pour Spark utilisée par les scripts (valeurs par défaut)

DEFAULTS = {
    "app_name": "stark_jarvis_app",
    "delta_package": "io.delta:delta-core_2.12:2.4.0",
}

# Exemple helper pour construire des configs spark si besoin

def delta_conf():
    return {
        "spark.jars.packages": DEFAULTS["delta_package"],
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    }
