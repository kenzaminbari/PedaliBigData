FROM apache/spark:3.5.3-python3
USER root
ENV PIP_DEFAULT_TIMEOUT=300
RUN pip install --no-cache-dir --retries 10 --timeout 300 jupyterlab pandas matplotlib
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
ENV PYSPARK_PYTHON=python3
RUN mkdir -p /home/spark/work && chown -R spark:spark /home/spark
USER spark
WORKDIR /home/spark/work
CMD ["jupyter","lab","--ip=0.0.0.0","--port=8888","--no-browser","--ServerApp.token=","--ServerApp.password="]