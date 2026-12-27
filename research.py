# =============================================
# Istrazivac Research Platform
# Streamlit Web Interface + Crawler
# Finalna verzija
# =============================================

import os
import time
import json
import base64
import queue
import threading
import hashlib
import requests
import urllib3
import warnings
import socket
import ipaddress
from datetime import datetime
from urllib.parse import urljoin, quote
from io import BytesIO

import streamlit as st
from bs4 import BeautifulSoup
from warcio.warcwriter import WARCWriter


# =============================================
# CONFIG
# =============================================

ROOT = os.getcwd()
PAYLOAD_DIR = os.path.join(ROOT, "payloads")
WARC_PATH = os.path.join(ROOT, "archive.warc.gz")

SEED_URLS_DEFAULT = ["https://www.gov.rs/"]
MAX_DEPTH_DEFAULT = 2
THREADS = 4
TIMEOUT = 20
USER_AGENT = "GarbageMan/1.0 (archival crawler; TLS verified)"

GITHUB_API = "https://api.github.com"
STORAGE_PATH = "data/storage.json"

os.makedirs(PAYLOAD_DIR, exist_ok=True)


# =============================================
# =============================================
# AUTHENTICATION
# =============================================

def authenticate(password):
    expected = os.environ.get("ISTRAZIVAC_ADMIN_PASSWORD", "")
    if not expected or len(expected) < 16:
        st.error("Admin authentication is not configured (password minimum 16 characters).")
        return False
    import hmac
    if not hmac.compare_digest(password, expected):
        st.error("Invalid password.")
        return False
    st.session_state.user = "admin"
    st.session_state.role = "admin"
    return True


# CRAWLER CORE
# =============================================

session = requests.Session()
session.headers.update({"User-Agent": USER_AGENT})
task_queue = queue.Queue()
warc_lock = threading.Lock()
visited_lock = threading.Lock()
visited_urls = set()
MAX_PAGES_DEFAULT = 100
MAX_RESPONSE_BYTES = 25 * 1024 * 1024
DOWNLOAD_CHUNK_BYTES = 64 * 1024


def normalize_url(url):
    try:
        if not isinstance(url, str) or any(ord(char) < 32 or ord(char) == 127 for char in url):
            return None
        url = url.strip()
        parsed = requests.utils.urlparse(url)
        # Backslashes and whitespace in the authority can be interpreted
        # differently by URL parsers and HTTP clients; reject them outright.
        authority = parsed.netloc
        if any(char.isspace() for char in authority) or "\\\\" in authority:
            return None
        if parsed.scheme.lower() not in ("http", "https") or not parsed.hostname or parsed.username or parsed.password:
            return None
        if parsed.port is not None and parsed.port != (80 if parsed.scheme == "http" else 443):
            return None
        host = parsed.hostname[:-1] if parsed.hostname.endswith(".") else parsed.hostname
        if not host or "%" in host:
            return None
        # Canonicalize DNS names to ASCII IDNA before DNS resolution and HTTP.
        try:
            ip_literal = ipaddress.ip_address(host)
            host = ip_literal.compressed.lower()
        except ValueError:
            host = host.encode("idna").decode("ascii").lower()
            if len(host) > 253 or any(
                not label or len(label) > 63 or label.startswith("-") or label.endswith("-") or
                any(char not in "abcdefghijklmnopqrstuvwxyz0123456789-" for char in label)
                for label in host.split(".")
            ):
                return None
        # Preserve valid IPv6 authority syntax when normalizing hostnames.
        authority_host = f"[{host}]" if ":" in host else host
        normalized = parsed._replace(fragment="", netloc=authority_host)
        return requests.utils.urlunparse(normalized)
    except (ValueError, AttributeError):
        return None


def resolve_public_host(hostname, port):
    """Resolve once and return only a fully validated public address set."""
    try:
        answers = socket.getaddrinfo(hostname, port, type=socket.SOCK_STREAM)
        addresses = []
        for item in answers:
            address = item[4][0].split("%", 1)[0]
            ip = ipaddress.ip_address(address)
            if (not ip.is_global or ip.is_private or ip.is_loopback or
                    ip.is_link_local or ip.is_reserved or ip.is_multicast):
                return []
            if address not in addresses:
                addresses.append(address)
        return addresses
    except (OSError, ValueError):
        return []


def is_public_host(hostname):
    return bool(resolve_public_host(hostname, 443))


def _pinned_request(current, hostname, address):
    parsed = requests.utils.urlparse(current)
    port = 443 if parsed.scheme == "https" else 80
    pool_type = urllib3.HTTPSConnectionPool if parsed.scheme == "https" else urllib3.HTTPConnectionPool
    pool_args = {"host": address, "port": port, "timeout": TIMEOUT,
                 "maxsize": 1, "retries": False}
    if parsed.scheme == "https":
        pool_args.update(server_hostname=hostname, assert_hostname=hostname,
                         cert_reqs="CERT_REQUIRED")
    pool = pool_type(**pool_args)
    try:
        request_target = quote(parsed.path or "/", safe="/%:@!$&'()*+,;=-._~")
        if parsed.query:
            request_target += "?" + quote(parsed.query, safe="/?%:@!$&'()*+,;=-._~")
        host_header = f"[{hostname}]" if ":" in hostname else hostname
        response = pool.urlopen(
            "GET", request_target, headers={"Host": host_header, "User-Agent": USER_AGENT},
            redirect=False, retries=False, preload_content=False,
            timeout=TIMEOUT,
        )
        return pool, response
    except Exception:
        pool.close()
        raise


def enqueue_url(url, depth, max_pages):
    normalized = normalize_url(url)
    if not normalized:
        return False
    with visited_lock:
        if normalized in visited_urls or len(visited_urls) >= max_pages:
            return False
        visited_urls.add(normalized)
        task_queue.put((normalized, depth))
    return True


def fetch(url):
    current = normalize_url(url)
    if not current:
        return None, None
    for _ in range(6):
        parsed = requests.utils.urlparse(current)
        host = parsed.hostname
        port = 443 if parsed.scheme == "https" else 80
        addresses = resolve_public_host(host, port) if host else []
        if not addresses:
            return None, None
        pool = response = None
        try:
            # Connect to the exact IP validated above; urllib3 performs no DNS lookup.
            pool, response = _pinned_request(current, host, addresses[0])
            if response.status in (301, 302, 303, 307, 308):
                location = response.headers.get("Location")
                if not location:
                    return None, None
                current = normalize_url(urljoin(current, location))
                if not current:
                    return None, None
                continue
            if response.status < 200 or response.status >= 300:
                return None, None
            declared_length = response.headers.get("Content-Length")
            if declared_length is not None:
                try:
                    declared_length = int(declared_length)
                except (TypeError, ValueError):
                    return None, None
                if declared_length < 0 or declared_length > MAX_RESPONSE_BYTES:
                    return None, None
            chunks = []
            total = 0
            for chunk in response.stream(DOWNLOAD_CHUNK_BYTES):
                if not chunk:
                    continue
                total += len(chunk)
                if total > MAX_RESPONSE_BYTES:
                    return None, None
                chunks.append(chunk)
            return b"".join(chunks), response.headers.get("Content-Type", "")
        except (urllib3.exceptions.HTTPError, OSError, ValueError):
            return None, None
        finally:
            if response is not None:
                response.release_conn()
            if pool is not None:
                pool.close()
    return None, None


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()



def process_url(url, depth, max_depth, max_pages, warc_writer):
    data, ctype = fetch(url)
    if not data:
        return
    h = sha256(data)
    payload_path = os.path.join(PAYLOAD_DIR, h)
    if not os.path.exists(payload_path):
        with open(payload_path, "wb") as f:
            f.write(data)
    with warc_lock:
        record = warc_writer.create_warc_record(url, "resource", payload=BytesIO(data))
        warc_writer.write_record(record)
    if depth >= max_depth or "html" not in (ctype or "").lower():
        return
    soup = BeautifulSoup(data, "lxml")
    for anchor in soup.find_all("a", href=True):
        link = urljoin(url, anchor["href"])
        enqueue_url(link, depth + 1, max_pages)


def worker(max_depth, max_pages, warc_writer):
    while True:
        try:
            url, depth = task_queue.get(timeout=2)
        except queue.Empty:
            break
        try:
            process_url(url, depth, max_depth, max_pages, warc_writer)
        finally:
            task_queue.task_done()


def run_crawler(seeds, max_depth, max_pages=MAX_PAGES_DEFAULT):
    if not isinstance(seeds, (list, tuple)) or not seeds:
        raise ValueError("seeds must be a non-empty list or tuple")
    if isinstance(max_depth, bool) or not isinstance(max_depth, int) or max_depth < 0:
        raise ValueError("max_depth must be a non-negative integer")
    if isinstance(max_pages, bool) or not isinstance(max_pages, int) or max_pages <= 0:
        raise ValueError("max_pages must be a positive integer")
    if any(not isinstance(seed, str) or normalize_url(seed) is None for seed in seeds):
        raise ValueError("every seed must be a valid HTTP/HTTPS URL without embedded credentials")
    with visited_lock:
        visited_urls.clear()
    while not task_queue.empty():
        try:
            task_queue.get_nowait()
            task_queue.task_done()
        except queue.Empty:
            break
    with open(WARC_PATH, "ab") as wf:
        warc_writer = WARCWriter(wf, gzip=True)
        for seed in seeds:
            enqueue_url(seed, 0, max_pages)
        threads = []
        for _ in range(min(THREADS, max_pages)):
            t = threading.Thread(target=worker, args=(max_depth, max_pages, warc_writer), daemon=True)
            t.start()
            threads.append(t)
        task_queue.join()
        for t in threads:
            t.join(timeout=3)
# STREAMLIT UI
# =============================================


def main():
    st.set_page_config(page_title="GarbageMan Web Crawler")
    st.title("GarbageMan Web Crawler")
    
    # Admin-only password authentication; no username-only access.
    if "user" not in st.session_state:
        password = st.text_input("Admin password", type="password")
        if st.button("Login") and password:
            authenticate(password)

    if "user" in st.session_state:
        st.success(f"Logged in as {st.session_state.user} ({st.session_state.role})")
        
        seed_url = st.text_input("Seed URL", SEED_URLS_DEFAULT[0])
        max_depth = st.slider("Max depth", 1, 5, MAX_DEPTH_DEFAULT)
        max_pages = st.slider("Maximum pages", 10, 500, MAX_PAGES_DEFAULT, step=10)
        
        if st.button("Start Crawl"):
            if not normalize_url(seed_url):
                st.error("Seed URL must be a valid HTTP/HTTPS URL without embedded credentials.")
            else:
                run_crawler([seed_url], max_depth, max_pages)
                st.success("Crawl complete")
        

if __name__ == "__main__":
    main()
