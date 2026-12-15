import logging

def setup_logging() -> None:

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


if __name__ == "__main__":
    setup_logging()

    logger = logging.getLogger(__name__)

    logger.info("Logging configuration initialized.")
    logger.warning("This is a warning message.")
    logger.error("This is an error message")
