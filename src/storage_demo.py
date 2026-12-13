import asyncio
import logging

from src.crawler_demo import storage_demo


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO, format='%(message)s')
    asyncio.run(storage_demo())
