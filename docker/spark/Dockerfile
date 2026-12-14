FROM bitnamilegacy/spark:3.5.1

USER root
COPY spark/jars/mysql-connector-j-8.0.33.jar /opt/spark-jars/mysql-connector-j-8.0.33.jar
COPY spark/jars/mysql-connector-j-8.0.33.jar /opt/bitnami/spark/jars/mysql-connector-j-8.0.33.jar
COPY conf/core-site.xml /opt/bitnami/spark/conf/core-site.xml
COPY conf/hdfs-site.xml /opt/bitnami/spark/conf/hdfs-site.xml
COPY conf/hive-site.xml /opt/bitnami/spark/conf/hive-site.xml
RUN if ! grep -q '^spark:x:1001:' /etc/passwd; then \
      echo 'spark:x:1001:0:Spark runtime user:/home/spark:/bin/bash' >> /etc/passwd; \
    fi \
    && mkdir -p /opt/spark-apps /opt/spark-jars /home/spark/.ivy2 \
    && chown -R 1001:0 /opt/spark-apps /opt/spark-jars /home/spark
ENV HOME=/home/spark
USER 1001
WORKDIR /opt/spark-apps
