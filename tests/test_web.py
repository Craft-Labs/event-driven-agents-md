import json
import threading
import unittest
import urllib.error
import urllib.request

from triage.web import Handler, Hub, QuietServer, Simulator


class WebSmokeTests(unittest.TestCase):
    """Boots the real HTTP server: catches wiring mistakes the unit tests can't see."""

    @classmethod
    def setUpClass(cls):
        hub = Hub()
        Handler.hub = hub
        Handler.sim = Simulator(hub)
        cls.server = QuietServer(("127.0.0.1", 0), Handler)
        cls.port = cls.server.server_address[1]
        Handler.allowed_hosts = {f"127.0.0.1:{cls.port}"}
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def url(self, path):
        return f"http://127.0.0.1:{self.port}{path}"

    def post(self, path, body, content_type="application/json"):
        req = urllib.request.Request(self.url(path), data=json.dumps(body).encode(), method="POST",
                                     headers={"Content-Type": content_type})
        return urllib.request.urlopen(req, timeout=10)

    def test_ui_assets_are_served(self):
        for path in ("/", "/app.js", "/app.css"):
            with urllib.request.urlopen(self.url(path), timeout=10) as resp:
                self.assertEqual(resp.status, 200)
                self.assertIn("default-src 'self'", resp.headers["Content-Security-Policy"])

    def test_event_stream_sends_the_current_state(self):
        with urllib.request.urlopen(self.url("/stream"), timeout=10) as resp:
            self.assertEqual(resp.headers["Content-Type"], "text/event-stream")
            self.assertTrue(resp.readline().startswith(b"data: "))

    def test_api_requires_json_and_live_webhook_is_off(self):
        self.assertEqual(self.post("/api/settings", {"speed": 60}).status, 200)
        with self.assertRaises(urllib.error.HTTPError) as err:
            self.post("/api/settings", {"speed": 60}, content_type="text/plain")
        self.assertEqual(err.exception.code, 415)
        with self.assertRaises(urllib.error.HTTPError) as err:
            self.post("/webhook/github", {})
        self.assertEqual(err.exception.code, 404)


if __name__ == "__main__":
    unittest.main()
