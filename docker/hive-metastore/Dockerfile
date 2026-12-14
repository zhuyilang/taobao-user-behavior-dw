FROM apache/hive:3.1.3

USER root
RUN rm -f /opt/hive/lib/postgresql-9.4*.jar
ADD --chmod=0644 https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/hive/lib/postgresql-42.7.4.jar

COPY --chmod=0755 docker/hive-metastore/entrypoint.sh /usr/local/bin/dw-hive-entrypoint.sh
USER hive
