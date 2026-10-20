"""Entry point: uvicorn main:app --port 8003"""
import logging
import os

from app.api import create_app

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"),
                    format="%(asctime)s level=%(levelname)s logger=%(name)s %(message)s")
app = create_app()
