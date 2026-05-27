FROM idatabugs/pyflink:1.18.1

WORKDIR /opt/flink

COPY requirements.txt /tmp/requirements.txt

RUN python3 -m pip install --no-cache-dir -r /tmp/requirements.txt
