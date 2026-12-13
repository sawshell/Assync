import argparse
import asyncio
import json
import logging
import re
from logging.handlers import RotatingFileHandler
from pathlib import Path

from src.async_crawler import AdvancedCrawler, CrawlerStats, SitemapParser

__all__ = ['AdvancedCrawler', 'CrawlerStats', 'SitemapParser']


class LogFormatter(logging.Formatter):
    def format(self, record):
        return json.dumps({'time': self.formatTime(record), 'level': record.levelname,
                           'source': record.name, 'message': record.getMessage()}, ensure_ascii=False)


def configure_logging(filename, level):
    path = Path(filename)
    path.parent.mkdir(parents=True, exist_ok=True)
    file = RotatingFileHandler(path, maxBytes=1_000_000, backupCount=3, encoding='utf-8')
    file.setFormatter(LogFormatter())
    console = logging.StreamHandler()
    console.setFormatter(logging.Formatter('%(asctime)s %(levelname)s %(message)s', '%H:%M:%S'))
    logging.basicConfig(level=level, handlers=[console, file], force=True)


async def run(client, stats, report):
    try:
        await client.crawl()
    finally:
        await client.close()
    await asyncio.to_thread(client.export_to_json, stats)
    await asyncio.to_thread(client.export_to_html_report, report)
    result = client.get_stats()
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return int(bool(client.storage_errors or result.get('sitemap_errors') or result['failed']))


def main():
    parser = argparse.ArgumentParser(description='Crawl pages and export statistics',
                                     argument_default=argparse.SUPPRESS)
    parser.add_argument('--config', metavar='FILE', help='JSON configuration')
    parser.add_argument('--urls', nargs='+', dest='start_urls', metavar='URL')
    parser.add_argument('--sitemap', dest='sitemap_url', metavar='URL')
    parser.add_argument('--max-pages', type=int)
    parser.add_argument('--max-depth', type=int)
    parser.add_argument('--max-concurrent', type=int)
    parser.add_argument('--rate-limit', type=float, help='Requests per second')
    parser.add_argument('--respect-robots', action=argparse.BooleanOptionalAction)
    parser.add_argument('--output', help='Pages: .json, .jsonl, .csv, .db or .sqlite')
    parser.add_argument('--stats', default='reports/day7/stats.json')
    parser.add_argument('--report', default='reports/day7/report.html')
    parser.add_argument('--log-file', default='logs/crawler.log')
    parser.add_argument('--log-level', choices=['DEBUG', 'INFO', 'WARNING', 'ERROR'], default='INFO')
    options = vars(parser.parse_args())
    config = options.pop('config', None)
    stats, report = options.pop('stats'), options.pop('report')
    log, level = options.pop('log_file'), options.pop('log_level')
    try:
        client = AdvancedCrawler.from_config(config, **options) if config else AdvancedCrawler(**options)
        paths = [stats, report, log] + [s.path for s in client._stores]
        if config:
            paths.append(config)
        if len({Path(p).resolve() for p in paths}) != len(paths):
            parser.error('Choose separate paths for config, pages, logs and reports')
        configure_logging(log, level)
        return asyncio.run(run(client, stats, report))
    except (ValueError, TypeError, OSError, re.error) as error:
        parser.error(str(error))


if __name__ == '__main__':
    raise SystemExit(main())
