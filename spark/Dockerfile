FROM spark:4.1.4-scala2.13-java17-python3-ubuntu

USER root
ENV UV_PYTHON_INSTALL_DIR=/opt/python
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

# Both the driver and Python workers use this environment. Pydantic is pinned
# to the same version as the generator's uv.lock.
RUN uv python install 3.12 \
 && uv venv --python 3.12 /opt/venv \
 && uv pip install --python /opt/venv/bin/python "pydantic==2.14.4" "psycopg[binary]==3.3.10" \
 && chmod -R a+rX /opt/python /opt/venv

# The application code is baked into the image so driver and executors run the
# same parser and contracts. The worker does not share the driver's bind mount.
COPY spark /opt/app/spark
COPY generators/__init__.py /opt/app/generators/__init__.py
COPY generators/contracts.py /opt/app/generators/contracts.py
COPY generators/dimension_contract.py /opt/app/generators/dimension_contract.py
COPY scripts/postgres_serving_schema.sql /opt/app/scripts/postgres_serving_schema.sql
RUN /opt/venv/bin/python -c \
      "import pathlib, site; pathlib.Path(site.getsitepackages()[0], 'game_telemetry.pth').write_text('/opt/app\n')" \
 && chmod -R a+rX /opt/app

RUN mkdir -p /ivy /opt/jobs && chown -R spark:spark /ivy /opt/jobs
ENV PYSPARK_PYTHON=/opt/venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/opt/venv/bin/python \
    PYTHONDONTWRITEBYTECODE=1
USER spark
