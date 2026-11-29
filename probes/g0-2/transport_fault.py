"""One-shot loopback proxy for local lost-request/lost-response experiments."""

import http.client
import http.server
import socket
import threading


class _LoopbackServer(http.server.HTTPServer):
    def get_request(self):
        connection, address = super().get_request()
        connection.settimeout(5)
        return connection, address


class SingleFaultProxy:
    def __init__(self, upstream_port, path, drop_response):
        self.upstream_port = upstream_port
        self.path = path
        self.drop_response = drop_response
        self.result = None
        self.done = threading.Event()
        self.server = _LoopbackServer(("127.0.0.1", 0), self._handler())
        self.server.timeout = 10
        self.thread = threading.Thread(target=self.server.handle_request, daemon=True)

    def _handler(self):
        proxy = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_PUT(self):
                try:
                    if self.path != proxy.path or "If-Match" not in self.headers:
                        raise ValueError("unexpected request")
                    length = int(self.headers["Content-Length"])
                    if not 0 <= length <= 65536:
                        raise ValueError("unexpected request size")
                    body = self.rfile.read(length)
                    if len(body) != length:
                        raise ValueError("incomplete request")
                    if proxy.drop_response:
                        connection = http.client.HTTPConnection("127.0.0.1", proxy.upstream_port, timeout=5)
                        try:
                            connection.request("PUT", self.path, body, dict(self.headers))
                            response = connection.getresponse()
                            response.read()
                            proxy.result = ("response", response.status)
                        finally:
                            connection.close()
                    else:
                        proxy.result = ("request", None)
                except Exception as error:
                    proxy.result = ("error", str(error))
                finally:
                    proxy.done.set()
                    self.close_connection = True
                    try:
                        self.connection.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass

        return Handler

    def __enter__(self):
        self.thread.start()
        return f"http://127.0.0.1:{self.server.server_port}"

    def __exit__(self, *_):
        self.thread.join(timeout=12)
        self.server.server_close()
        if self.thread.is_alive():
            raise RuntimeError("fault proxy did not stop")
        if not self.done.is_set():
            raise RuntimeError("fault proxy received no request")
