# create a builder image to build the project
FROM python:3.14 AS builder

# set POETRY_HOME
ENV POETRY_HOME=/opt/poetry

# set workdir
WORKDIR /app

# install poetry into POETRY_HOME 
RUN python3 -m venv $POETRY_HOME && $POETRY_HOME/bin/pip install poetry==2.5.0 

# copy files poetry needs to install deps
COPY pyproject.toml poetry.lock ./

# createa venv for the app
ENV VIRTUAL_ENV=/venv
RUN python3 -m venv $VIRTUAL_ENV
ENV PATH="$VIRTUAL_ENV/bin:$PATH"

# install dependencies with poetry
RUN $POETRY_HOME/bin/poetry install --only main --no-root --no-directory
COPY . .
RUN $POETRY_HOME/bin/poetry install --only main

# copy the built venv into a clean image
# used as the base for the ingester and analyzer images
FROM python:3.14 AS common
WORKDIR /app
COPY --from=builder /venv /venv
COPY . .

# only difference between these 2 is the module that is executed
FROM common AS ingester
CMD ["/venv/bin/python3", "-m", "ingester"]

FROM common AS analyzer
CMD ["/venv/bin/python3", "-m", "analyzer"]
