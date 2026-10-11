import logging

import click

from bluestream42.analyzer import analyzer
from bluestream42.ingester import ingester


@click.group()
@click.option(
    "--log-level",
    type=click.Choice(
        ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"], case_sensitive=False
    ),
    default="WARNING",
    envvar=["LOG_LEVEL"],
)
def cli(log_level: str):
    logging.basicConfig(level=log_level)
    print("Starting")


cli.add_command(analyzer)
cli.add_command(ingester)
