"""Local browser acceptance: /tmp/sluice-openai-sdk-venv/bin/python tests/admin_console.py"""
import json
import os
import unittest

import admin_api as fixture

OPERATOR, VIEWER = fixture.OPERATOR, fixture.VIEWER
from playwright.sync_api import sync_playwright, expect


class AdminConsole(unittest.TestCase):
    setUp = fixture.AdminAPI.setUp
    stop_server = fixture.AdminAPI.stop_server
    stop_process = fixture.AdminAPI.stop_process
    start_process = fixture.AdminAPI.start_process
    request = fixture.AdminAPI.request
    chat = fixture.AdminAPI.chat
    usage = fixture.AdminAPI.usage
    wait_row = fixture.AdminAPI.wait_row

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
        page.goto(f"http://127.0.0.1:{self.port}/admin", wait_until="domcontentloaded")
        expect(page).to_have_title("Sluice 运维台")
        return page, errors

    def login(self, page, key, expected=200):
        page.locator("#admin-key").fill(key)
        with page.expect_response(lambda r: "/admin/v1/status" in r.url) as pending:
            page.get_by_role("button", name="连接", exact=True).click()
        self.assertEqual(pending.value.status, expected)
        if expected == 200:
            expect(page.locator("#accounts")).to_be_visible()

    def assert_no_saved_secret(self, page, secret):
        storage = page.evaluate("""() => JSON.stringify({local: {...localStorage}, session: {...sessionStorage}, cookies: document.cookie})""")
        self.assertNotIn(secret, storage)

    def test_invalid_viewer_usage_signout_and_no_persisted_key(self):
        page, errors = self.browser()
        self.login(page, "incorrect-test-key", 401)
        self.assert_no_saved_secret(page, "incorrect-test-key")
        self.login(page, VIEWER)
        expect(page.locator("#accounts")).to_contain_text("provider")
        status, headers, _ = self.chat()
        self.assertEqual(status, 200)
        self.wait_row(headers["x-request-id"])
        page.locator("#usage-caller").select_option("a")
        with page.expect_response(lambda r: "/admin/v1/usage" in r.url) as pending:
            page.locator("#usage-query").click()
        self.assertEqual(pending.value.status, 200)
        expect(page.locator("#usage-table")).to_contain_text(headers["x-request-id"])
        cells = page.locator("#usage-table tbody tr").first.locator("td")
        expect(cells.nth(2)).to_have_text("3")
        expect(cells.nth(3)).to_have_text("2")
        for selector in ("#config-preview", "#config-apply", "#config-rollback"):
            expect(page.locator(selector)).not_to_be_visible()
        self.assert_no_saved_secret(page, VIEWER)
        page.locator("#signout").click()
        expect(page.locator("#admin-key")).to_be_visible()
        self.assert_no_saved_secret(page, VIEWER)
        page.reload(wait_until="domcontentloaded")
        expect(page.locator("#admin-key")).to_have_value("")
        self.assertEqual(errors, [])

    def test_operator_preview_apply_confirm_and_rollback(self):
        page, errors = self.browser()
        self.login(page, OPERATOR)
        original = self.path.read_text()
        changed = original.replace('a = "USAGE_ACCOUNT_A"', 'b = "USAGE_ACCOUNT_B"')
        self.assertNotEqual(original, changed)
        page.locator("#config-toml").fill(changed)
        with page.expect_response(lambda r: r.url.endswith("/admin/v1/config/preview")) as pending:
            page.locator("#config-preview").click()
        self.assertEqual(pending.value.status, 200)
        self.assertEqual(self.path.read_text(), original)
        dialog = page.locator("#confirm")
        page.locator("#config-apply").click()
        expect(dialog).to_be_visible()
        dialog.get_by_role("button", name="取消").click()
        expect(dialog).not_to_be_visible()
        self.assertEqual(self.path.read_text(), original)
        page.locator("#config-apply").click()
        expect(dialog).to_be_visible()
        page.keyboard.press("Escape")
        expect(dialog).not_to_be_visible()
        self.assertEqual(self.path.read_text(), original)
        page.locator("#config-apply").click()
        expect(dialog).to_be_visible()
        with page.expect_response(lambda r: r.url.endswith("/admin/v1/config/apply")) as pending:
            dialog.get_by_role("button", name="确认").click()
        self.assertEqual(pending.value.status, 200)
        expect(page.locator("#config-result")).to_have_text("配置已应用。")
        self.assertEqual(self.path.read_text(), changed)
        page.locator("#config-rollback").click()
        expect(dialog).to_be_visible()
        with page.expect_response(lambda r: r.url.endswith("/admin/v1/config/rollback")) as pending:
            dialog.get_by_role("button", name="确认").click()
        self.assertEqual(pending.value.status, 200)
        expect(page.locator("#config-result")).to_have_text("配置已回滚。")
        self.assertEqual(self.path.read_text(), original)
        self.assert_no_saved_secret(page, OPERATOR)
        self.assertEqual(errors, [])

    def test_operator_stages_route_with_separate_active_revision(self):
        page, errors = self.browser()
        self.login(page, OPERATOR)
        original = self.path.read_text()
        staged = original.replace('model = "real-model"', 'model = "changed-model"').replace(
            "[upstreams.provider.models.real-model]", "[upstreams.provider.models.changed-model]"
        )
        active = page.locator("#revision").inner_text()
        page.locator("#config-toml").fill(staged)
        with page.expect_response(lambda r: r.url.endswith("/admin/v1/config/preview")):
            page.locator("#config-preview").click()
        stage = page.get_by_role("button", name="保存待生效配置", exact=True)
        expect(stage).to_be_enabled()
        stage.click()
        dialog = page.locator("#confirm")
        expect(dialog).to_be_visible()
        with page.expect_response(lambda r: r.url.endswith("/admin/v1/config/stage")) as pending:
            dialog.get_by_role("button", name="确认").click()
        self.assertEqual(pending.value.status, 200)
        expect(page.locator("#config-result")).to_have_text("已保存，等待重启生效。")
        expect(page.locator("#revision")).to_have_text(active)
        expect(page.locator("#staged-revision")).to_have_text(pending.value.json()["revision"])
        expect(page.locator("#models")).to_contain_text("real-model")
        self.assertEqual(self.path.read_text(), staged)
        self.assertEqual(errors, [])

    def test_mobile_shows_model_discovery_and_remaining_quota(self):
        page, errors = self.browser({"width": 390, "height": 844})

        def status_route(route):
            response = route.fetch()
            data = response.json()
            data["accounts"][0]["quota_remaining"] = 2.5
            data["model_discovery"] = [{
                "upstream": "provider", "account": "a", "state": "stale",
                "sample_age_seconds": 98,
                "discovered_only": ["new-model"], "configured_only": ["real-model"],
            }]
            route.fulfill(response=response, json=data)

        page.route("**/admin/v1/status", status_route)
        self.login(page, VIEWER)
        expect(page.locator("#accounts")).to_contain_text("2.5")
        discovery = page.locator("#model-discovery")
        expect(discovery).to_be_visible()
        expect(discovery.get_by_role("rowheader", name="provider / a")).to_be_visible()
        expect(discovery.get_by_role("cell", name="上次样本")).to_be_visible()
        expect(discovery).to_contain_text("new-model")
        expect(discovery).to_contain_text("real-model")
        self.assertEqual(errors, [])

    def test_cluster_nodes_and_config_drift_with_viewer_credentials(self):
        page, errors = self.browser()
        headers = {}
        def status_route(route):
            headers["status"] = route.request.headers.get("authorization")
            response = route.fetch()
            data = response.json()
            data["cluster_enabled"] = True
            route.fulfill(response=response, json=data)
        desired = {"generation": 0, "revision": None}
        def cluster_route(route):
            headers["cluster"] = route.request.headers.get("authorization")
            route.fulfill(status=200, json={"nodes": [
                {"node_id": "node-a", "instance": "instance-a", "revision": "revision-a", "last_seen_unix_ms": 1760000000000},
                {"node_id": "node-b", "instance": "instance-b", "revision": "revision-b", "last_seen_unix_ms": 1760000001000},
            ], "config_drift": True, "desired": desired, "nodes_pending_revision": 1})
        page.route("**/admin/v1/status", status_route)
        page.route("**/admin/v1/cluster", cluster_route)
        self.login(page, VIEWER)
        expect(page.locator("#cluster")).to_be_visible()
        expect(page.locator("#cluster-publish")).not_to_be_visible()
        for value in ("node-a", "node-b", "revision-a", "revision-b"):
            expect(page.locator("#cluster")).to_contain_text(value)
        expect(page.locator("#cluster-result")).to_have_text("各节点已应用的配置版本不一致。")
        desired.update(generation=1, revision="revision-b")
        page.get_by_role("button", name="刷新").click()
        expect(page.locator("#cluster-result")).to_have_text("期望版本 revision-b。活跃节点 2 个，待同步 1 个。")
        self.assertEqual(headers, {"status": "Bearer " + VIEWER, "cluster": "Bearer " + VIEWER})
        self.assertEqual(errors, [])

    def test_operator_publishes_saved_cluster_revision(self):
        page, errors = self.browser()
        revision = "a" * 64
        old = "b" * 64
        desired = {"generation": 7, "revision": old}
        requests = []

        def status_route(route):
            response = route.fetch()
            data = response.json()
            data.update(cluster_enabled=True, file_cluster_revision=revision)
            route.fulfill(response=response, json=data)

        def cluster_route(route):
            route.fulfill(json={
                "nodes": [{"node_id": "node-a", "revision": old, "last_seen_unix_ms": 1760000000000}],
                "config_drift": desired["revision"] != old,
                "desired": desired,
                "nodes_pending_revision": int(desired["revision"] != old),
            })

        def publish_route(route):
            body = route.request.post_data_json
            requests.append((route.request.headers["authorization"], body))
            desired.update(generation=8, revision=body["revision"])
            route.fulfill(json=desired)

        page.route("**/admin/v1/status", status_route)
        page.route("**/admin/v1/cluster", cluster_route)
        page.route("**/admin/v1/cluster/desired-revision", publish_route)
        self.login(page, OPERATOR)
        button = page.get_by_role("button", name="发布期望版本")
        expect(button).to_be_enabled()
        button.click()
        dialog = page.locator("#confirm")
        expect(dialog).to_contain_text(revision)
        dialog.get_by_role("button", name="确认").click()
        expect(page.locator("#cluster-publish-result")).to_have_text("期望版本已发布。")
        expect(page.locator("#cluster-result")).to_contain_text("待同步 1 个")
        expect(button).to_be_disabled()
        self.assertEqual(requests, [("Bearer " + OPERATOR, {"revision": revision, "expected_generation": 7})])
        self.assertEqual(errors, [])

    def test_mobile_and_xss_in_account_data(self):
        page, errors = self.browser({"width": 375, "height": 812})
        payload = '<img src=x onerror="window.__sluice_xss=1">'
        def replace_account(route):
            response = route.fetch()
            data = response.json()
            data["accounts"][0]["account"] = payload
            route.fulfill(response=response, body=json.dumps(data), headers={**response.headers, "content-type": "application/json"})
        page.route("**/admin/v1/status", replace_account)
        self.login(page, VIEWER)
        expect(page.locator("#accounts")).to_contain_text(payload)
        self.assertIsNone(page.evaluate("window.__sluice_xss"))
        self.assertEqual(page.locator("#accounts img").count(), 0)
        dimensions = page.evaluate("""() => ({scroll: document.documentElement.scrollWidth, viewport: document.documentElement.clientWidth})""")
        self.assertLessEqual(dimensions["scroll"], dimensions["viewport"])
        self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
