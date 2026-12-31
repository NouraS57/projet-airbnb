FROM apache/spark:4.1.3-scala2.13-java17-python3-ubuntu

USER root

COPY requirements-jupyter.txt /tmp/requirements-jupyter.txt

RUN set -ex; \
    python3 -m pip install --no-cache-dir -r /tmp/requirements-jupyter.txt; \
    ln -s "$(ls /opt/spark/python/lib/py4j-*-src.zip | head -n 1)" /opt/spark/python/lib/py4j-src.zip; \
    mkdir -p /home/spark /opt/kit; \
    chown -R spark:spark /home/spark /opt/kit

ENV HOME=/home/spark \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-src.zip \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    PATH=/opt/spark/bin:/opt/spark/sbin:${PATH}

WORKDIR /opt/kit

USER spark
