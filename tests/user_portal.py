"""Local user portal browser acceptance; set SLUICE_TEST_CHROME to a Chrome executable."""
import json
import os
import unittest

from playwright.sync_api import expect, sync_playwright
import usage_persistence as fixture

CALLER_A, CALLER_B = fixture.CALLER_A, fixture.CALLER_B


class PortalUpstream(fixture.Upstream):
    def do_POST(self):
        if self.server.hold_portal_stream:
            return super().do_POST()
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with self.server.lock:
            self.server.calls.append((self.path, self.headers.get("Authorization"), body))
        if body.get("stream"):
            data = (b'data: {"id":"local","object":"chat.completion.chunk","created":1,"model":"real-model",'
                    b'"choices":[{"index":0,"delta":{"content":"streamed-hello"},"finish_reason":null}]}\n\n'
                    b'data: {"id":"local","object":"chat.completion.chunk","created":1,"model":"real-model",'
                    b'"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n'
                    b'data: [DONE]\n\n')
            mime = "text/event-stream"
        else:
            data = json.dumps({"id": "local", "object": "chat.completion", "created": 1, "model": body["model"],
                               "choices": [{"index": 0, "message": {"role": "assistant", "content": "ordinary-hello"},
                                            "finish_reason": "stop"}]}).encode()
            mime = "application/json"
        self.send_response(200)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


class UserPortal(unittest.TestCase):
    stop_server = fixture.UsagePersistence.stop_server
    stop_process = fixture.UsagePersistence.stop_process
    start_process = fixture.UsagePersistence.start_process
    request = fixture.UsagePersistence.request
    chat = fixture.UsagePersistence.chat
    usage = fixture.UsagePersistence.usage
    wait_row = fixture.UsagePersistence.wait_row

    def setUp(self):
        fixture.UsagePersistence.setUp(self)
        self.server.RequestHandlerClass = PortalUpstream
        self.server.hold_portal_stream = False

    def browser(self, viewport=None):
        playwright = sync_playwright().start()
        self.addCleanup(playwright.stop)
        chrome = os.environ.get("SLUICE_TEST_CHROME")
        browser = playwright.chromium.launch(headless=True, **({"executable_path": chrome} if chrome else {}))
        self.addCleanup(browser.close)
        page = browser.new_page(viewport=viewport or {"width": 1280, "height": 900})
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        page.on("console", lambda message: errors.append(message.text)
                if message.type == "error" and "Failed to load resource" not in message.text else None)
        page.goto(f"http://127.0.0.1:{self.port}/portal", wait_until="networkidle")
        expect(page.locator("#signin")).to_be_visible()
        return page, errors

    def login(self, page, key=CALLER_A):
        page.locator("#api-key").fill(key)
        with page.expect_response(lambda response: "/v1/marketplace" in response.url) as pending:
            page.get_by_role("button", name="进入门户", exact=True).click()
        self.assertEqual(pending.value.status, 200)
        expect(page.locator("#model-list")).to_be_visible()

    def assert_no_saved_secret(self, page, secret):
        storage = page.evaluate("""() => JSON.stringify({local: {...localStorage}, session: {...sessionStorage}, cookies: document.cookie})""")
        self.assertNotIn(secret, storage)

    def test_marketplace_playground_json_and_stream_with_local_upstream(self):
        page, errors = self.browser()
        self.login(page)
        page.locator("#model-search").fill("chat")
        expect(page.locator("#model-list")).to_contain_text("chat")
        page.locator('#model-list button[data-model="chat"]').click()
        expect(page.locator("#play-model")).to_have_value("chat")
        page.locator("#prompt").fill("ordinary prompt")
        page.locator("#play-stream").uncheck()
        with page.expect_response(lambda response: response.url.endswith("/v1/chat/completions")) as pending:
            page.get_by_role("button", name="发送", exact=True).click()
        self.assertEqual(pending.value.status, 200)
        expect(page.locator("#answer")).to_contain_text("ordinary-hello")
        page.locator("#prompt").fill("stream prompt")
        page.locator("#play-stream").check()
        with page.expect_response(lambda response: response.url.endswith("/v1/chat/completions")) as pending:
            page.get_by_role("button", name="发送", exact=True).click()
        self.assertEqual(pending.value.status, 200)
        expect(page.locator("#answer")).to_contain_text("streamed-hello")
        with self.server.lock:
            calls = list(self.server.calls)
        self.assertEqual(len(calls), 2)
        self.assertEqual([call[2]["model"] for call in calls], ["real-model", "real-model"])
        self.assertEqual([call[2].get("stream", False) for call in calls], [False, True])
        self.server.hold_portal_stream = True
        page.locator("#prompt").fill("stop this stream")
        page.get_by_role("button", name="发送", exact=True).click()
        expect(page.locator("#answer")).to_have_text("hello")
        page.locator("#stop-request").click()
        expect(page.locator("#play-result")).to_have_text("已停止。")
        self.assertTrue(self.server.disconnected.wait(5))
        self.assert_no_saved_secret(page, CALLER_A)
        page.locator("#signout").click()
        expect(page.locator("#signin")).to_be_visible()
        self.assert_no_saved_secret(page, CALLER_A)
        page.reload(wait_until="networkidle")
        expect(page.locator("#api-key")).to_have_value("")
        self.assertEqual(errors, [])

    def test_settings_saved_per_caller_and_survive_restart(self):
        page, errors = self.browser()
        self.login(page, CALLER_A)
        page.locator('[data-view="settings"]').click()
        page.locator("#display-name").fill("测试用户")
        page.locator("#default-model").select_option("chat")
        page.locator("#settings-stream").check()
        page.locator("#theme").select_option("dark")
        with page.expect_response(lambda response: response.url.endswith("/v1/settings") and response.request.method == "PUT") as pending:
            page.get_by_role("button", name="保存设置", exact=True).click()
        self.assertEqual(pending.value.status, 200)
        status, _, raw = self.request("GET", "/v1/settings", key=CALLER_A)
        self.assertEqual(status, 200, raw)
        settings = json.loads(raw)
        self.assertEqual((settings["display_name"], settings["default_model"], settings["streaming"], settings["theme"], settings["persistent"]),
                         ("测试用户", "chat", True, "dark", True))
        status, _, raw = self.request("GET", "/v1/settings", key=CALLER_B)
        self.assertEqual(status, 200, raw)
        self.assertNotEqual(json.loads(raw)["display_name"], "测试用户")
        self.stop_process()
        self.start_process()
        status, _, raw = self.request("GET", "/v1/settings", key=CALLER_A)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw), settings)
        page.reload(wait_until="networkidle")
        expect(page.locator("#api-key")).to_have_value("")
        self.login(page, CALLER_A)
        page.locator('[data-view="settings"]').click()
        expect(page.locator("#display-name")).to_have_value("测试用户")
        expect(page.locator("#default-model")).to_have_value("chat")
        expect(page.locator("#settings-stream")).to_be_checked()
        expect(page.locator("#theme")).to_have_value("dark")
        self.assert_no_saved_secret(page, CALLER_A)
        self.assertEqual(errors, [])

    def test_marketplace_is_sanitized_mobile_and_xss_data_remains_text(self):
        status, _, raw = self.request("GET", "/v1/marketplace", key=CALLER_A)
        self.assertEqual(status, 200, raw)
        market = json.loads(raw)
        self.assertIn("caller", market)
        self.assertIn("models", market)
        for private in ("provider", "real-model", "upstream_cost_micros", "costs", fixture.CALLER_A, fixture.ACCOUNT_A):
            self.assertNotIn(private, raw.decode())
        page, errors = self.browser({"width": 375, "height": 812})
        payload = '<img src=x onerror="window.__portal_xss=1">'
        def inject_market(route):
            response = route.fetch()
            data = response.json()
            self.assertTrue(data["models"])
            model = data["models"][0]
            if "id" in model:
                model["id"] = payload
            if "alias" in model:
                model["alias"] = payload
            route.fulfill(response=response, json=data)
        page.route("**/v1/marketplace", inject_market)
        self.login(page, CALLER_A)
        expect(page.locator("#model-list")).to_contain_text(payload)
        self.assertIsNone(page.evaluate("window.__portal_xss"))
        self.assertEqual(page.locator("#model-list img").count(), 0)
        dimensions = page.evaluate("""() => ({scroll: document.documentElement.scrollWidth, viewport: document.documentElement.clientWidth})""")
        self.assertLessEqual(dimensions["scroll"], dimensions["viewport"])
        self.assert_no_saved_secret(page, CALLER_A)
        self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
