import logging

import click

logger = logging.getLogger(__name__)


@click.command()
def analyzer():
    print("Hello World!")
