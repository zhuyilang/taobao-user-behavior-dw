FROM apache/superset:3.1.0

USER root
RUN pip install --no-cache-dir 'PyMySQL==1.1.1'
COPY superset/superset_config.py /app/pythonpath/superset_config.py
ENV SUPERSET_CONFIG_PATH=/app/pythonpath/superset_config.py
USER superset
