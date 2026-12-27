import unittest
from unittest import mock
import research
import urllib3


class CrawlerHelperTests(unittest.TestCase):
    def setUp(self):
        with research.visited_lock:
            research.visited_urls.clear()

    def test_normalize_accepts_http_and_removes_fragment(self):
        self.assertEqual(research.normalize_url("HTTPS://Example.COM/path#section"), "https://example.com/path")

    def test_normalize_rejects_non_http_credentials_and_nonstandard_ports(self):
        for url in ("file:///etc/passwd", "javascript:alert(1)", "https://user:pass@example.com",
                    "http://example.com:443", "https://example.com:80"):
            self.assertIsNone(research.normalize_url(url))

    def test_normalize_brackets_ipv6_literal(self):
        self.assertEqual(research.normalize_url("https://[2001:4860:4860::8888]/path#fragment"),
                         "https://[2001:4860:4860::8888]/path")

    def test_normalize_converts_idn_hostname_to_ascii(self):
        self.assertEqual(research.normalize_url("https://пример.рф/путь"),
                         "https://xn--e1afmkfd.xn--p1ai/путь")

    def test_normalize_rejects_scoped_ipv6_and_invalid_dns_labels(self):
        for url in ("http://[fe80::1%25eth0]/", "https://-invalid.example/",
                    "https://invalid-.example/"):
            self.assertIsNone(research.normalize_url(url))

    def test_normalize_rejects_ambiguous_or_malformed_authorities(self):
        for url in ("http://exa mple.com/", "http://example\\\\.com/",
                    "http://example..com/", "http://example.com\\n.evil/"):
            self.assertIsNone(research.normalize_url(url))

    def test_resolver_rejects_private_or_mixed_answers(self):
        cases = [
            [("127.0.0.1", 0)],
            [("8.8.8.8", 0), ("10.0.0.1", 0)],
            [("::1", 0, 0, 0)],
        ]
        for sockaddr in cases:
            with self.subTest(sockaddr=sockaddr), mock.patch.object(
                research.socket, "getaddrinfo",
                return_value=[(None, None, None, None, item) for item in sockaddr]
            ):
                self.assertEqual(research.resolve_public_host("example.test", 443), [])

    def test_resolver_returns_validated_public_ip(self):
        with mock.patch.object(research.socket, "getaddrinfo",
                               return_value=[(None, None, None, None, ("8.8.8.8", 443))]) as dns:
            self.assertEqual(research.resolve_public_host("dns.google", 443), ["8.8.8.8"])
            dns.assert_called_once_with("dns.google", 443, type=research.socket.SOCK_STREAM)

    def test_https_connects_to_ip_and_preserves_tls_hostname(self):
        response = mock.Mock(status=200, headers={"Content-Type": "text/plain", "Content-Length": "2"})
        response.stream.return_value = [b"ok"]
        pool = mock.Mock()
        pool.urlopen.return_value = response
        with mock.patch.object(research, "resolve_public_host", return_value=["8.8.8.8"]), \
             mock.patch.object(research.urllib3, "HTTPSConnectionPool", return_value=pool) as ctor:
            data, ctype = research.fetch("https://example.com/test")
        self.assertEqual((data, ctype), (b"ok", "text/plain"))
        kwargs = ctor.call_args.kwargs
        self.assertEqual(kwargs["host"], "8.8.8.8")
        self.assertEqual(kwargs["server_hostname"], "example.com")
        self.assertEqual(kwargs["assert_hostname"], "example.com")
        self.assertEqual(kwargs["cert_reqs"], "CERT_REQUIRED")
        self.assertEqual(pool.urlopen.call_args.args[1], "/test")
        self.assertEqual(pool.urlopen.call_args.kwargs["headers"]["Host"], "example.com")
        response.release_conn.assert_called_once()
        pool.close.assert_called_once()

    def test_preserves_query_string_when_requesting_pinned_ip(self):
        response = mock.Mock(status=200, headers={"Content-Type": "text/plain"})
        response.stream.return_value = [b"ok"]
        pool = mock.Mock()
        pool.urlopen.return_value = response
        with mock.patch.object(research, "resolve_public_host", return_value=["8.8.8.8"]), \
             mock.patch.object(research.urllib3, "HTTPConnectionPool", return_value=pool):
            research.fetch("http://example.com/search?q=alpha%20beta&page=2")
        self.assertEqual(pool.urlopen.call_args.args[1], "/search?q=alpha%20beta&page=2")

    def test_unicode_path_and_query_are_percent_encoded_once(self):
        response = mock.Mock(status=200, headers={"Content-Type": "text/plain"})
        response.stream.return_value = [b"ok"]
        pool = mock.Mock()
        pool.urlopen.return_value = response
        with mock.patch.object(research, "resolve_public_host", return_value=["8.8.8.8"]), \
             mock.patch.object(research.urllib3, "HTTPConnectionPool", return_value=pool):
            research.fetch("http://example.com/пут&x=1?q=čaj&next=%20")
        self.assertEqual(pool.urlopen.call_args.args[1],
                         "/%D0%BF%D1%83%D1%82&x=1?q=%C4%8Daj&next=%20")

    def test_ipv6_target_uses_bracketed_host_header_and_pinned_address(self):
        response = mock.Mock(status=200, headers={"Content-Type": "text/plain"})
        response.stream.return_value = [b"ok"]
        pool = mock.Mock()
        pool.urlopen.return_value = response
        with mock.patch.object(research, "resolve_public_host", return_value=["2001:4860:4860::8888"]), \
             mock.patch.object(research.urllib3, "HTTPSConnectionPool", return_value=pool) as ctor:
            self.assertEqual(research.fetch("https://[2001:4860:4860::8888]/")[0], b"ok")
        self.assertEqual(ctor.call_args.kwargs["host"], "2001:4860:4860::8888")
        self.assertEqual(pool.urlopen.call_args.kwargs["headers"]["Host"], "[2001:4860:4860::8888]")

    def test_http_connects_to_validated_ipv4(self):
        response = mock.Mock(status=200, headers={"Content-Type": "text/plain"})
        response.stream.return_value = [b"ok"]
        pool = mock.Mock()
        pool.urlopen.return_value = response
        with mock.patch.object(research, "resolve_public_host", return_value=["8.8.4.4"]), \
             mock.patch.object(research.urllib3, "HTTPConnectionPool", return_value=pool) as ctor:
            self.assertEqual(research.fetch("http://example.com/")[0], b"ok")
        self.assertEqual(ctor.call_args.kwargs["host"], "8.8.4.4")

    def test_redirect_is_re_resolved_and_private_target_blocked(self):
        response = mock.Mock(status=302, headers={"Location": "http://127.0.0.1/private"})
        pool = mock.Mock()
        pool.urlopen.return_value = response
        with mock.patch.object(research, "resolve_public_host", side_effect=[["8.8.8.8"], []]) as dns, \
             mock.patch.object(research.urllib3, "HTTPConnectionPool", return_value=pool):
            self.assertEqual(research.fetch("http://example.com/start"), (None, None))
        self.assertEqual(dns.call_count, 2)
        pool.close.assert_called_once()
        response.release_conn.assert_called_once()

    def test_rejects_declared_and_streamed_oversize(self):
        response = mock.Mock(status=200, headers={"Content-Length": str(research.MAX_RESPONSE_BYTES + 1)})
        pool = mock.Mock()
        pool.urlopen.return_value = response
        with mock.patch.object(research, "resolve_public_host", return_value=["8.8.8.8"]), \
             mock.patch.object(research.urllib3, "HTTPConnectionPool", return_value=pool):
            self.assertEqual(research.fetch("http://example.com/large"), (None, None))
        response.stream.assert_not_called()
        response.release_conn.assert_called_once()

    def test_stream_cap_and_response_cleanup(self):
        response = mock.Mock(status=200, headers={"Content-Type": "text/plain"})
        response.stream.return_value = [b"12345", b"67890", b"x"]
        pool = mock.Mock()
        pool.urlopen.return_value = response
        with mock.patch.object(research, "MAX_RESPONSE_BYTES", 10), \
             mock.patch.object(research, "resolve_public_host", return_value=["8.8.8.8"]), \
             mock.patch.object(research.urllib3, "HTTPConnectionPool", return_value=pool):
            self.assertEqual(research.fetch("http://example.com/stream"), (None, None))
        response.release_conn.assert_called_once()
        pool.close.assert_called_once()

    def test_queue_deduplicates_and_respects_cap(self):
        self.assertTrue(research.enqueue_url("https://example.com/a", 0, 2))
        self.assertFalse(research.enqueue_url("https://example.com/a#fragment", 1, 2))
        self.assertTrue(research.enqueue_url("https://example.com/b", 0, 2))
        self.assertFalse(research.enqueue_url("https://example.com/c", 0, 2))
        self.assertEqual(research.visited_urls, {"https://example.com/a", "https://example.com/b"})
        while not research.task_queue.empty():
            research.task_queue.get_nowait()
            research.task_queue.task_done()

    def test_run_crawler_rejects_invalid_limits_before_opening_archive(self):
        cases = [([], 1, 10), ("https://example.com", 1, 10),
                 (["https://example.com"], True, 10), (["https://example.com"], -1, 10),
                 (["https://example.com"], 1.5, 10), (["https://example.com"], 1, True),
                 (["https://example.com"], 1, 0), (["https://example.com"], 1, "10")]
        for seeds, depth, pages in cases:
            with self.subTest(seeds=seeds, depth=depth, pages=pages), \
                 mock.patch.object(research, "open", create=True) as archive:
                with self.assertRaises(ValueError):
                    research.run_crawler(seeds, depth, pages)
                archive.assert_not_called()

    def test_run_crawler_rejects_invalid_seed_before_opening_archive(self):
        for seeds in ([None], [""], ["file:///etc/passwd"], ["https://user:pass@example.com"]):
            with self.subTest(seeds=seeds), \
                 mock.patch.object(research, "open", create=True) as archive:
                with self.assertRaises(ValueError):
                    research.run_crawler(seeds, 1, 10)
                archive.assert_not_called()


if __name__ == "__main__":
    unittest.main()
