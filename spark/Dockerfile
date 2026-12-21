FROM spark:4.1.4-scala2.13-java17-python3-ubuntu

USER root
ENV UV_PYTHON_INSTALL_DIR=/opt/python
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv
RUN uv python install 3.12 \
 && ln -s "$(uv python find 3.12)" /usr/local/bin/python3.12 \
 && chmod -R a+rX /opt/python

RUN mkdir -p /ivy /opt/jobs && chown -R spark:spark /ivy /opt/jobs
ENV PYSPARK_PYTHON=/usr/local/bin/python3.12
USER spark