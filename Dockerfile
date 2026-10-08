# create a builder image to build the project
FROM python:3.14 AS builder-base

# set POETRY_HOME
ENV POETRY_HOME=/opt/poetry

# set workdir
WORKDIR /app

# install poetry into POETRY_HOME 
RUN python3 -m venv $POETRY_HOME && $POETRY_HOME/bin/pip install poetry==2.5.0 

# copy files poetry needs to install deps
COPY pyproject.toml poetry.lock ./

# create a venv for the app
ENV VIRTUAL_ENV=/venv
RUN python3 -m venv $VIRTUAL_ENV
ENV PATH="$VIRTUAL_ENV/bin:$PATH"

FROM builder-base AS builder
# install only main dependencies
RUN $POETRY_HOME/bin/poetry install --only main --no-root --no-directory
COPY . .
RUN $POETRY_HOME/bin/poetry install --only main

# create a docker image for running tests
FROM builder-base AS test
# install all dependencies
RUN $POETRY_HOME/bin/poetry install --no-root --no-directory
COPY . .
RUN $POETRY_HOME/bin/poetry install
CMD ["/venv/bin/pytest", "-v"]

# copy the built venv into a clean image
# used as the base for the ingester and analyzer images
FROM python:3.14 AS common
WORKDIR /app
COPY --from=builder /venv /venv
COPY . .

# only difference between these 2 is the module that is executed
FROM common AS ingester
CMD ["/venv/bin/python3", "-m", "bluestream42.ingester"]

FROM common AS analyzer
# Spark requires a JVM. Keep Java out of the Ingester image.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless \
    && rm -rf /var/lib/apt/lists/*
CMD ["/venv/bin/python3", "-m", "bluestream42.analyzer"]
