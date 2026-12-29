"""Entrypoint for submitting Spark Structured Streaming job via spark-submit."""

import logging
import signal
from types import FrameType
from typing import Optional

from src.streaming.stream_processor import ClickstreamStreamProcessor

logger = logging.getLogger(__name__)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    processor = ClickstreamStreamProcessor()

    def _handle_shutdown(signum: int, _frame: Optional[FrameType]) -> None:
        logger.info("Received signal %d — stopping Spark Structured Streaming queries cleanly...", signum)
        processor.stop_active_streams()

    signal.signal(signal.SIGINT, _handle_shutdown)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_shutdown)

    try:
        processor.start_spark_structured_streaming()
    finally:
        processor.stop_active_streams()


if __name__ == "__main__":
    main()

