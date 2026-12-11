# Image Spark commune au master, au worker et aux jobs (spark-submit).
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

# numpy est requis par pyspark.ml (MLlib) ; pandas/pyarrow pour l'exploration ; pymongo pour les scripts utilitaires.
RUN pip3 install --no-cache-dir \
        numpy==1.26.4 \
        pandas==2.2.3 \
        pyarrow==17.0.0 \
        pymongo==4.10.1

# Connecteurs Kafka et MongoDB intégrés à l'image avec des versions exactes : les jobs ne
# téléchargent rien au lancement (démo possible sans Internet). Les autres dépendances
# (lz4, snappy, slf4j, hadoop-client...) sont déjà fournies par Spark.
ARG MAVEN=https://repo1.maven.org/maven2
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/mongodb/spark/mongo-spark-connector_2.12/10.4.0/mongo-spark-connector_2.12-10.4.0.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/mongodb/mongodb-driver-sync/5.1.4/mongodb-driver-sync-5.1.4.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/mongodb/mongodb-driver-core/5.1.4/mongodb-driver-core-5.1.4.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/mongodb/bson/5.1.4/bson-5.1.4.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/mongodb/bson-record-codec/5.1.4/bson-record-codec-5.1.4.jar /opt/spark/jars/

# Dossiers de travail
RUN mkdir -p /opt/spark/work /opt/fraudguard \
 && chown -R spark:spark /opt/spark/work /opt/fraudguard

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

ENV PATH="${PATH}:/opt/spark/bin" \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3

WORKDIR /opt/fraudguard
USER spark
