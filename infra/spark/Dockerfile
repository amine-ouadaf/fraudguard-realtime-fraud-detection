# Image Spark commune au master, au worker et aux jobs (spark-submit).
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

# numpy est requis par pyspark.ml (MLlib) ; pandas/pyarrow pour l'exploration ; pymongo pour les scripts utilitaires.
RUN pip3 install --no-cache-dir \
        numpy==1.26.4 \
        pandas==2.2.3 \
        pyarrow==17.0.0 \
        pymongo==4.10.1

# Cache Ivy (connecteurs Kafka et MongoDB téléchargés au premier spark-submit) et dossiers de travail.
RUN mkdir -p /opt/spark/.ivy2 /opt/spark/work /opt/fraudguard \
 && chown -R spark:spark /opt/spark/.ivy2 /opt/spark/work /opt/fraudguard

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

ENV PATH="${PATH}:/opt/spark/bin" \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3

WORKDIR /opt/fraudguard
USER spark
