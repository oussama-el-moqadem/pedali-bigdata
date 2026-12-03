ARG SPARK_VERSION=3.5.9

FROM apache/spark:${SPARK_VERSION}-scala2.12-java17-python3-ubuntu

USER root

# Variables d'environnement
ENV PYTHONUNBUFFERED=1
ENV PYSPARK_PYTHON=python3
ENV SPARK_HOME=/opt/spark
ENV HOME=/home/pedali

# Installation des dépendances Python
COPY requirements.txt /tmp/requirements.txt

RUN python3 -m pip install --no-cache-dir \
    -r /tmp/requirements.txt

# Création des dossiers de travail
RUN mkdir -p /workspace/notebooks \
             /workspace/data \
             /workspace/src \
             /home/pedali \
    && chown -R 185:0 /workspace /home/pedali

WORKDIR /workspace

# Exécution avec un utilisateur non-root
USER 185

EXPOSE 8888 4040

CMD ["jupyter", "lab", \
     "--ip=0.0.0.0", \
     "--port=8888", \
     "--no-browser", \
     "--ServerApp.root_dir=/workspace"]