Tarea 3: Procesamiento de Datos con Apache Spark y Kafka

Este repositorio contiene la implementación técnica para el curso de Big Data (202016911) de la UNAD. El proyecto se enfoca en el procesamiento de datos masivos (Batch) y en tiempo real (Streaming).

🚀 Contenido del Proyecto

Procesamiento Batch (tarea3_batch.py): Script en PySpark que realiza ETL y EDA sobre un dataset de ventas de videojuegos almacenado en HDFS.

Análisis Exploratorio (EDA): Estadísticas descriptivas de ventas globales y regionales.

Transformaciones: Agregaciones por género, plataforma y año.

Arquitectura: Documentación sobre la integración de Hadoop, Spark y Kafka.

🛠️ Tecnologías Utilizadas

Hadoop: Sistema de archivos distribuido (HDFS).

Apache Spark: Motor de procesamiento en memoria.

Apache Kafka: Broker de mensajería para streaming.

Python: Lenguaje de programación principal.

📊 Principales Hallazgos (Batch)

A partir del procesamiento de 16,598 registros, se identificaron los siguientes puntos clave:

Género Líder: Acción (Action) con 1,722.88M de ventas.

Producto Estrella: Wii Sports (82.74M).

Plataforma con más títulos: Nintendo DS (2,133 juegos).

⚙️ Cómo ejecutar el proyecto

Asegurarse de tener el clúster Hadoop activo: start-all.sh.

Cargar el dataset a HDFS: hdfs dfs -put vgsales.csv /Tarea3/Batch/.

Ejecutar el script de Spark:

spark-submit tarea3_batch.py