import unittest
from unittest.mock import patch

from aiohttp import web
from aiohttp.test_utils import TestServer
from bs4 import BeautifulSoup, ParserRejectedMarkup

from src.async_crawler import AsyncCrawler, HTMLParser


class HTMLParserTests(unittest.IsolatedAsyncioTestCase):
    URL = "https://example.com/catalog/index.html"

    async def test_extracts_page_data(self) -> None:
        html = """
        <title>Book Shop</title>
        <meta name="Description" content="A catalog">
        <meta name="keywords" content="books, python">
        <nav>Menu</nav>
        <main>
            <h1>Books</h1><h2>Topics</h2><h3>Python</h3><h4>Notes</h4>
            <p class="intro">Learn <b>Python</b>.</p>
            <img src="cover.jpg" alt="Book cover"><img src="logo.png">
            <table><tr><th>Title</th></tr><tr><td>Python Basics</td></tr></table>
            <ul><li>Free <strong>sample</strong><ol><li>Chapter 1</li></ol></li></ul>
        </main>
        <footer>Contact</footer>
        """
        result = await HTMLParser().parse_html(html, self.URL)
        self.assertEqual(result["url"], self.URL)
        self.assertEqual(result["title"], "Book Shop")
        self.assertEqual(result["metadata"], {
            "title": "Book Shop", "description": "A catalog", "keywords": "books, python",
        })
        self.assertIn("Learn Python", result["text"])
        self.assertNotIn("Menu", result["text"])
        self.assertNotIn("Contact", result["text"])
        self.assertEqual(result["images"], [
            {"src": "cover.jpg", "alt": "Book cover"}, {"src": "logo.png", "alt": ""},
        ])
        self.assertEqual(result["headings"], [
            {"level": "h1", "text": "Books"},
            {"level": "h2", "text": "Topics"},
            {"level": "h3", "text": "Python"},
        ])
        self.assertEqual(result["tables"], [[['Title'], ['Python Basics']]])
        self.assertEqual(result["lists"], [
            {"type": "ul", "items": ["Free sample"]},
            {"type": "ol", "items": ["Chapter 1"]},
        ])

    async def test_resolves_and_validates_links(self) -> None:
        html = """
        <a href="item">Item</a><a href="../help">Help</a><a href="/about">About</a>
        <a href="//other.example/">Other site</a><a href="#details">Details</a>
        <a href="https://example.com/about">Duplicate</a><a href=" ">Empty</a>
        <a href="mailto:hi@example.com">Mail</a><a href="javascript:void(0)">Script</a>
        <a href="https:///no-host">No host</a><a href="https://example.com:bad">Bad port</a>
        <a href="https://[bad">Invalid IPv6</a><a href="/bad path">Unescaped space</a>
        """
        expected = [
            "https://example.com/catalog/item", "https://example.com/help",
            "https://example.com/about", "https://other.example/",
            f"{self.URL}#details",
        ]
        result = await HTMLParser().parse_html(html, self.URL)
        self.assertEqual(result["links"], expected)
        internal = await HTMLParser(same_host_only=True).parse_html(html, self.URL)
        self.assertEqual(internal["links"], [url for url in expected if "other.example" not in url])

    async def test_resolves_links_using_base_tag(self) -> None:
        result = await HTMLParser().parse_html(
            '<base href="/docs/"><a href="intro">Intro</a>', self.URL,
        )
        self.assertEqual(result["links"], ["https://example.com/docs/intro"])

    def test_extracts_text_for_selector(self) -> None:
        soup = BeautifulSoup('<p class="note">One</p><p>Skip</p><p class="note">Two</p>', "lxml")
        self.assertEqual(HTMLParser().extract_text(soup, ".note"), "One Two")
        self.assertEqual(HTMLParser().extract_text(soup, "h1"), "")

    async def test_recovers_unclosed_tags(self) -> None:
        result = await HTMLParser().parse_html('<main><h1>Books</h1><a href="/help">Help', self.URL)
        self.assertIn("Books", result["text"])
        self.assertEqual(result["headings"], [{"level": "h1", "text": "Books"}])
        self.assertEqual(result["links"], ["https://example.com/help"])

    async def test_uses_fallback_when_lxml_rejects_markup(self) -> None:
        fallback = BeautifulSoup("<title>Recovered</title>", "html.parser")
        with patch("src.async_crawler.BeautifulSoup", side_effect=[ParserRejectedMarkup("bad HTML"), fallback]):
            with self.assertLogs("src.async_crawler", level="WARNING") as logs:
                result = await HTMLParser().parse_html("<title>Recovered</title>", self.URL)
        self.assertEqual(result["title"], "Recovered")
        self.assertIn("trying html.parser", logs.output[0])

    async def test_keeps_other_data_if_an_extractor_fails(self) -> None:
        parser = HTMLParser()
        with patch.object(parser, "extract_tables", side_effect=ValueError):
            with self.assertLogs("src.async_crawler", level="WARNING") as logs:
                result = await parser.parse_html('<main><a href="/help">Help</a></main>', self.URL)
        self.assertEqual(result["text"], "Help")
        self.assertEqual(result["links"], ["https://example.com/help"])
        self.assertEqual(result["tables"], [])
        self.assertIn(f"Cannot extract tables from {self.URL}", logs.output[0])

    async def test_returns_empty_fields_for_blank_html(self) -> None:
        with self.assertLogs("src.async_crawler", level="WARNING") as logs:
            result = await HTMLParser().parse_html(" \n", self.URL)
        self.assertEqual(result["url"], self.URL)
        self.assertEqual(result["text"], "")
        self.assertEqual(result["links"], [])
        self.assertIn("empty HTML", logs.output[0])

    async def test_crawler_uses_final_address_to_resolve_links(self) -> None:
        async def redirect(request: web.Request) -> web.Response:
            raise web.HTTPFound("/docs/index.html")

        async def page(request: web.Request) -> web.Response:
            return web.Response(text='<title>Docs</title><a href="intro">Intro</a>', content_type="text/html")

        app = web.Application()
        app.router.add_get("/start", redirect)
        app.router.add_get("/docs/index.html", page)
        server = TestServer(app)
        await server.start_server()
        self.addAsyncCleanup(server.close)
        crawler = AsyncCrawler()
        self.addAsyncCleanup(crawler.close)

        requested_url = str(server.make_url("/start"))
        result = await crawler.fetch_and_parse(requested_url)
        self.assertEqual(result["url"], requested_url)
        self.assertEqual(result["title"], "Docs")
        self.assertEqual(result["links"], [str(server.make_url("/docs/intro"))])
