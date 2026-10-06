import logging

logging = logging.getLogger(__name__)


def main():
    logging.info("Starting")
    print("Hello World!")
    logging.info("Stopped")


if __name__ == "__main__":
    main()
