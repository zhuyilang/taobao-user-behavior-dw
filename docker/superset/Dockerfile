FROM apache/superset:3.1.0

USER root
RUN pip install --no-cache-dir 'PyMySQL==1.1.1'
RUN python3 -c "from babel.messages import pofile, mofile; cat = pofile.read_po(open('/app/superset/translations/zh/LC_MESSAGES/messages.po', 'rb'), locale='zh'); mofile.write_mo(open('/app/superset/translations/zh/LC_MESSAGES/messages.mo', 'wb'), cat)"
COPY superset/superset_config.py /app/pythonpath/superset_config.py
ENV SUPERSET_CONFIG_PATH=/app/pythonpath/superset_config.py
USER superset
