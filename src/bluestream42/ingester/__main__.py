import argparse
import logging
import os
from dataclasses import dataclass

from bluestream42.ingester import LogEvent, LogProducer

logging = logging.getLogger(__name__)


@dataclass
class CliOptions:
    bootstrap_servers: list[str]

    @staticmethod
    def parse() -> CliOptions:
        parser = argparse.ArgumentParser(prog="ingester")
        parser.add_argument(
            "--bootstrap-server",
            action="append",
            default=os.environ.get("BOOTSTRAP_SERVER", "localhost:9092"),
        )
        args = parser.parse_args()
        return CliOptions(args.bootstrap_server)


def main():
    logging.info("Starting")
    opts = CliOptions.parse()

    log_producer = LogProducer(opts.bootstrap_servers)

    log_event = LogEvent.from_json('{"time": "2026-10-03T10:33:18Z"}')

    log_producer.send(log_event)
    log_producer.flush()
    log_producer.close()
    logging.info("Stopped")


if __name__ == "__main__":
    main()
