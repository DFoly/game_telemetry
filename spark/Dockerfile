FROM spark:4.1.4-scala2.13-java17-python3-ubuntu

USER root
RUN mkdir -p /ivy /opt/jobs && chown -R spark:spark /ivy /opt/jobs
USER spark