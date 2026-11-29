FROM eclipse-temurin:17-jdk-noble

ARG HADOOP_VERSION=3.4.1
ARG SPARK_VERSION=4.0.1
ENV HADOOP_HOME=/opt/hadoop SPARK_HOME=/opt/spark HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    PYSPARK_PYTHON=python3 PYSPARK_DRIVER_PYTHON=python3 PYTHONPATH=/app
ENV PATH=$PATH:/opt/hadoop/bin:/opt/hadoop/sbin:/opt/spark/bin

# tarballs baixados antes por docker/download.sh: o archive.apache.org corta downloads longos
ADD dist/hadoop-${HADOOP_VERSION}.tar.gz dist/spark-${SPARK_VERSION}-bin-hadoop3.tgz /opt/
RUN mv /opt/hadoop-${HADOOP_VERSION} /opt/hadoop && rm -rf /opt/hadoop/share/doc \
    && mv /opt/spark-${SPARK_VERSION}-bin-hadoop3 /opt/spark \
    && apt-get update && apt-get install -y --no-install-recommends python3 python3-pip curl procps \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir --break-system-packages pyarrow==21.0.0 pandas==2.3.3 python-dotenv==1.1.1 geopandas==1.1.0 geobr==0.2.2 requests==2.32.5 charset-normalizer==3.5.2 psutil==7.2.2 psycopg[binary]==3.3.6 pymongo==4.20.2

COPY conf/*.xml /opt/hadoop/etc/hadoop/
COPY conf/spark-defaults.conf /opt/spark/conf/
# yarn 3.4 em java 17 usa reflexão que o java bloqueia sem esses opens
RUN echo 'export HADOOP_OPTS="$HADOOP_OPTS --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED"' >> /opt/hadoop/etc/hadoop/hadoop-env.sh
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh
ENTRYPOINT ["/entrypoint.sh"]
