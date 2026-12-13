"""Request handling of EntsoeClient against a local HTTP server.

Covers the fall-through to the second host, the 401 path, and that the
security token never reaches the log or an exception message.
"""

import asyncio
import logging
import unittest
from datetime import datetime, timezone
from unittest import mock

from aiohttp import web
from aiohttp.test_utils import TestServer

from custom_components.entsoe import api_client
from custom_components.entsoe.api_client import (
    EntsoeAuthError,
    EntsoeClient,
    EntsoeException,
    describe_error,
)

TOKEN = "11111111-2222-3333-4444-555555555555"

# One day at PT15M where ENTSO-e left out every repeat, also the last one.
DOCUMENT = """<?xml version="1.0" encoding="UTF-8"?>
<Publication_MarketDocument xmlns="urn:iec62325.351:tc57wg16:451-3:publicationdocument:7:3">
  <TimeSeries>
    <Period>
      <timeInterval><start>2026-08-10T22:00Z</start><end>2026-08-11T22:00Z</end></timeInterval>
      <resolution>PT15M</resolution>
      <Point><position>1</position><price.amount>10</price.amount></Point>
      <Point><position>95</position><price.amount>20</price.amount></Point>
    </Period>
  </TimeSeries>
</Publication_MarketDocument>
"""


class TestTrailingOmittedPoints(unittest.TestCase):
    """Upstream #319: positions left out at the end of a period."""

    def test_15m_keeps_the_last_quarter(self):
        prices = EntsoeClient(TOKEN, period="PT15M").parse_price_document(DOCUMENT)
        self.assertEqual(len(prices), 96)
        last = datetime(2026, 8, 11, 21, 45, tzinfo=timezone.utc)
        self.assertEqual(prices[last], 20)

    def test_60m_keeps_the_last_hour(self):
        prices = EntsoeClient(TOKEN, period="PT60M").parse_price_document(DOCUMENT)
        self.assertEqual(len(prices), 24)
        last = datetime(2026, 8, 11, 21, 0, tzinfo=timezone.utc)
        self.assertEqual(prices[last], 15)  # 10, 10, 20, 20


class TestDescribeError(unittest.TestCase):
    def test_timeout_is_named(self):
        self.assertEqual(describe_error(TimeoutError()), "TimeoutError")

    def test_token_is_masked(self):
        text = describe_error(
            Exception(f"503, url='https://x/api?a=1&securityToken={TOKEN}&b=2'"),
            TOKEN,
        )
        self.assertNotIn(TOKEN, text)
        self.assertIn("securityToken=***&b=2", text)


class TestRequests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.calls = []

        async def hang(request):
            self.calls.append("hang")
            await asyncio.sleep(5)
            return web.Response(text=DOCUMENT)

        async def fail(request):
            self.calls.append("fail")
            return web.Response(status=503)

        async def unauthorized(request):
            self.calls.append("401")
            return web.Response(status=401)

        async def ok(request):
            self.calls.append("ok")
            return web.Response(text=DOCUMENT)

        app = web.Application()
        app.router.add_get("/hang", hang)
        app.router.add_get("/fail", fail)
        app.router.add_get("/401", unauthorized)
        app.router.add_get("/ok", ok)
        self.server = TestServer(app)
        await self.server.start_server()

        for name, value in (
            ("API_TIMEOUT_TOTAL", 0.5),
            ("API_RETRY_BACKOFF", 0),
        ):
            patcher = mock.patch.object(api_client, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    async def asyncTearDown(self):
        await self.server.close()

    def use_hosts(self, *paths):
        patcher = mock.patch.object(
            api_client, "API_URLS", [str(self.server.make_url(p)) for p in paths]
        )
        patcher.start()
        self.addCleanup(patcher.stop)

    async def query(self):
        return await EntsoeClient(TOKEN).query_day_ahead_prices(
            "NL",
            datetime(2026, 8, 10, 22, tzinfo=timezone.utc),
            datetime(2026, 8, 11, 22, tzinfo=timezone.utc),
        )

    def assert_no_token(self, logs, *texts):
        for text in [*logs, *texts]:
            self.assertNotIn(TOKEN, text)

    async def test_hanging_host_falls_through_to_the_next(self):
        self.use_hosts("/hang", "/ok")
        with self.assertLogs(api_client._LOGGER, logging.DEBUG) as logs:
            prices = await self.query()
        self.assertEqual(len(prices), 24)
        # A host that timed out is not tried a second time.
        self.assertEqual(self.calls, ["hang", "ok"])
        self.assert_no_token(logs.output)

    async def test_failing_host_is_retried_then_skipped(self):
        self.use_hosts("/fail", "/ok")
        with self.assertLogs(api_client._LOGGER, logging.DEBUG) as logs:
            prices = await self.query()
        self.assertEqual(len(prices), 24)
        self.assertEqual(self.calls, ["fail", "fail", "ok"])
        self.assertTrue(any("securityToken=***" in line for line in logs.output))
        self.assert_no_token(logs.output)

    async def test_all_hosts_failing_names_the_last_error(self):
        self.use_hosts("/fail", "/hang")
        with self.assertLogs(api_client._LOGGER, logging.DEBUG) as logs:
            with self.assertRaises(EntsoeException) as caught:
                await self.query()
        self.assertIn("TimeoutError", str(caught.exception))
        self.assert_no_token(logs.output, str(caught.exception))

    async def test_401_stops_at_once_without_the_url(self):
        self.use_hosts("/401", "/ok")
        with self.assertRaises(EntsoeAuthError) as caught:
            await self.query()
        self.assertEqual(self.calls, ["401"])
        self.assertIsNone(caught.exception.__cause__)
        self.assertTrue(caught.exception.__suppress_context__)
        self.assert_no_token([], str(caught.exception))


if __name__ == "__main__":
    unittest.main()
