import unittest
from unittest import mock

import research


class CrawlerHelperTests(unittest.TestCase):
    def setUp(self):
        with research.visited_lock:
            research.visited_urls.clear()

    def test_normalize_accepts_http_and_removes_fragment(self):
        self.assertEqual(research.normalize_url("HTTPS://Example.COM/path#section"), "https://example.com/path")

    def test_normalize_rejects_non_http(self):
        self.assertIsNone(research.normalize_url("file:///etc/passwd"))
        self.assertIsNone(research.normalize_url("javascript:alert(1)"))

    def test_normalize_rejects_embedded_credentials(self):
        self.assertIsNone(research.normalize_url("https://user:pass@example.com"))

    def test_public_host_rejects_private_ip(self):
        with mock.patch.object(research.socket, "getaddrinfo", return_value=[(None, None, None, None, ("127.0.0.1", 0))]):
            self.assertFalse(research.is_public_host("localhost"))

    def test_public_host_rejects_mixed_public_and_private_dns_answers(self):
        answers = [(None, None, None, None, ("8.8.8.8", 0)), (None, None, None, None, ("10.0.0.1", 0))]
        with mock.patch.object(research.socket, "getaddrinfo", return_value=answers):
            self.assertFalse(research.is_public_host("mixed.example"))

    def test_public_host_rejects_ipv6_loopback(self):
        with mock.patch.object(research.socket, "getaddrinfo", return_value=[(None, None, None, None, ("::1", 0, 0, 0))]):
            self.assertFalse(research.is_public_host("localhost"))

    def test_public_host_accepts_public_ip(self):
        with mock.patch.object(research.socket, "getaddrinfo", return_value=[(None, None, None, None, ("8.8.8.8", 0))]):
            self.assertTrue(research.is_public_host("dns.google"))

    def test_queue_deduplicates_and_respects_cap(self):
        self.assertTrue(research.enqueue_url("https://example.com/a", 0, 2))
        self.assertFalse(research.enqueue_url("https://example.com/a#fragment", 1, 2))
        self.assertTrue(research.enqueue_url("https://example.com/b", 0, 2))
        self.assertFalse(research.enqueue_url("https://example.com/c", 0, 2))
        self.assertEqual(research.visited_urls, {"https://example.com/a", "https://example.com/b"})
        while not research.task_queue.empty():
            research.task_queue.get_nowait()
            research.task_queue.task_done()

    def test_fetch_stops_after_redirect_limit_and_closes_responses(self):
        redirect = mock.Mock()
        redirect.is_redirect = True
        redirect.headers = {"Location": "/next"}
        redirect.close = mock.Mock()
        with mock.patch.object(research, "is_public_host", return_value=True), \
             mock.patch.object(research.requests, "get", return_value=redirect) as get:
            data, content_type = research.fetch("https://example.com/start")
        self.assertIsNone(data)
        self.assertIsNone(content_type)
        self.assertEqual(get.call_count, 6)
        self.assertEqual(redirect.close.call_count, 6)

    def test_fetch_revalidates_redirect_target_and_does_not_follow_automatically(self):
        redirect = mock.Mock()
        redirect.is_redirect = True
        redirect.headers = {"Location": "http://127.0.0.1/private"}
        redirect.close = mock.Mock()
        with mock.patch.object(research, "is_public_host", side_effect=lambda host: host != "127.0.0.1"), \
             mock.patch.object(research.requests, "get", return_value=redirect) as get:
            data, content_type = research.fetch("https://example.com/start")
        self.assertIsNone(data)
        self.assertIsNone(content_type)
        get.assert_called_once()
        self.assertFalse(get.call_args.kwargs["allow_redirects"])
        redirect.close.assert_called_once()

    def test_fetch_rejects_declared_oversize_and_closes_response(self):
        response = mock.Mock()
        response.is_redirect = False
        response.headers = {"Content-Length": str(research.MAX_RESPONSE_BYTES + 1)}
        response.raise_for_status = mock.Mock()
        response.close = mock.Mock()
        with mock.patch.object(research, "is_public_host", return_value=True), \
             mock.patch.object(research.requests, "get", return_value=response):
            data, content_type = research.fetch("https://example.com/large")
        self.assertIsNone(data)
        self.assertIsNone(content_type)
        response.raise_for_status.assert_called_once()
        response.close.assert_called_once()

    def test_fetch_rejects_negative_or_malformed_declared_length_and_closes_response(self):
        for length in ("-1", "invalid"):
            response = mock.Mock()
            response.is_redirect = False
            response.headers = {"Content-Length": length}
            response.raise_for_status = mock.Mock()
            response.close = mock.Mock()
            with self.subTest(length=length), \
                 mock.patch.object(research, "is_public_host", return_value=True), \
                 mock.patch.object(research.requests, "get", return_value=response):
                data, content_type = research.fetch("https://example.com/invalid-length")
            self.assertIsNone(data)
            self.assertIsNone(content_type)
            response.iter_content.assert_not_called()
            response.close.assert_called_once()

    def test_fetch_rejects_streamed_oversize_and_closes_response(self):
        response = mock.Mock()
        response.is_redirect = False
        response.headers = {"Content-Type": "text/plain"}
        response.raise_for_status = mock.Mock()
        response.close = mock.Mock()
        response.iter_content.return_value = [b"12345", b"67890", b"x"]
        with mock.patch.object(research, "MAX_RESPONSE_BYTES", 10), \
             mock.patch.object(research, "DOWNLOAD_CHUNK_BYTES", 4), \
             mock.patch.object(research, "is_public_host", return_value=True), \
             mock.patch.object(research.requests, "get", return_value=response):
            data, content_type = research.fetch("https://example.com/stream")
        self.assertIsNone(data)
        self.assertIsNone(content_type)
        response.iter_content.assert_called_once_with(chunk_size=4)
        response.close.assert_called_once()

    def test_run_crawler_rejects_invalid_limits_before_opening_archive(self):
        invalid_cases = [
            (["https://example.com"], True, 10), (["https://example.com"], -1, 10),
            (["https://example.com"], 1.5, 10), (["https://example.com"], 1, True),
            (["https://example.com"], 1, 0), (["https://example.com"], 1, "10"),
            ([], 1, 10), ("https://example.com", 1, 10),
        ]
        for seeds, depth, pages in invalid_cases:
            with self.subTest(seeds=seeds, depth=depth, pages=pages), \
                 mock.patch.object(research, "open", create=True) as archive:
                with self.assertRaises(ValueError):
                    research.run_crawler(seeds, depth, pages)
                archive.assert_not_called()

    def test_run_crawler_rejects_invalid_seed_before_opening_archive(self):
        for seeds in ([None], [""], ["file:///etc/passwd"], ["https://user:pass@example.com"]):
            with self.subTest(seeds=seeds), \
                 mock.patch.object(research, "open", create=True) as archive:
                with self.assertRaisesRegex(ValueError, "every seed"):
                    research.run_crawler(seeds, 1, 10)
                archive.assert_not_called()

    def test_normalize_brackets_ipv6_literal(self):
        self.assertEqual(research.normalize_url("https://[2001:4860:4860::8888]/path#fragment"), "https://[2001:4860:4860::8888]/path")

    def test_normalize_strips_matching_default_port(self):
        self.assertEqual(research.normalize_url("http://Example.com:80/a"), "http://example.com/a")
        self.assertEqual(research.normalize_url("https://Example.com:443/a"), "https://example.com/a")

    def test_normalize_rejects_wrong_scheme_port_pair(self):
        self.assertIsNone(research.normalize_url("http://example.com:443/a"))
        self.assertIsNone(research.normalize_url("https://example.com:80/a"))


if __name__ == "__main__":
    unittest.main()
