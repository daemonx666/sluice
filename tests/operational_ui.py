"""Operations console and member portal acceptance in Chrome. Build first.

Set SLUICE_TEST_CHROME to a Chrome executable when Playwright's bundled browser is absent.
All identities and keys are synthetic and stay inside a temporary database.
"""
import os
import re
import unittest

from playwright.sync_api import expect, sync_playwright

import admin_api as fixture
import local_authentication as local


class OperationalUI(local.LocalFixture, unittest.TestCase):
    stop_server = fixture.AdminAPI.stop_server
    stop_process = fixture.AdminAPI.stop_process
    request = fixture.AdminAPI.request
    chat = fixture.AdminAPI.chat

    def setUp(self):
        fixture.AdminAPI.setUp(self)
        playwright = sync_playwright().start()
        self.addCleanup(playwright.stop)
        chrome = os.environ.get("SLUICE_TEST_CHROME")
        self.browser = playwright.chromium.launch(headless=True, **({"executable_path": chrome} if chrome else {}))
        self.addCleanup(self.browser.close)

    def page(self, path, viewport=None, cookie=None):
        context = self.browser.new_context(viewport=viewport or {"width": 1280, "height": 900})
        self.addCleanup(context.close)
        if cookie:
            name, value = cookie.split("=", 1)
            context.add_cookies([{"name": name, "value": value, "url": self.origin()}])
        page = context.new_page()
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        page.on("console", lambda message: errors.append(message.text)
                if message.type == "error" and "Failed to load resource" not in message.text else None)
        page.goto(self.origin() + path, wait_until="domcontentloaded")
        return page, errors

    def console(self, key, viewport=None):
        page, errors = self.page("/admin", viewport)
        page.locator("#admin-key").fill(key)
        page.get_by_role("button", name="连接", exact=True).click()
        expect(page.locator("#console")).to_be_visible()
        return page, errors

    def seed(self):
        for path in ("/admin/v1/identity/teams/alpha", "/admin/v1/identity/teams/alpha/members/alice"):
            self.assertEqual(self.http("PUT", path, key=fixture.OPERATOR, origin=False)[0], 204)

    def confirm(self, page, accept=True):
        dialog = page.locator("dialog#confirm")
        expect(dialog).to_be_visible()
        self.assertEqual(page.evaluate("() => document.activeElement.textContent"), "取消")
        dialog.get_by_role("button", name="确认" if accept else "取消", exact=True).click()
        expect(dialog).to_be_hidden()

    def test_console_identity_lifecycle_runtime_and_one_time_secrets(self):
        page, errors = self.console(fixture.OPERATOR)
        expect(page.locator("#admin-scopes")).to_have_text("写入范围：全部")
        expect(page.locator("#identity-admin")).to_be_visible()
        expect(page.locator("#runtime-summary dt")).to_have_count(5)
        expect(page.locator("#runtime")).to_contain_text("当前连接的网关节点")
        expect(page.locator("#local-stats-title")).to_have_text("本节点运行统计")
        expect(page.locator("#runtime-stats")).to_contain_text("精确响应缓存")
        page.locator("#team-new").fill("alpha")
        page.get_by_role("button", name="创建团队", exact=True).click()
        expect(page.locator("#identity-result")).to_have_text("团队 alpha 已创建。")
        expect(page.locator("#teams tbody th")).to_have_text(["alpha"])
        page.get_by_role("button", name="查看成员 alpha", exact=True).click()
        expect(page.locator("#team-detail-title")).to_have_text("团队 alpha")
        expect(page.locator("#team-detail-title")).to_be_focused()
        page.locator("#member-new").fill("alice")
        page.get_by_role("button", name="创建成员", exact=True).click()
        expect(page.locator("#members tbody th")).to_have_text(["alice"])
        page.locator("#member-new").fill("bad id")
        page.get_by_role("button", name="创建成员", exact=True).click()
        self.assertFalse(page.locator("#member-new").evaluate("node => node.validity.valid"))
        page.locator("#binding-caller").select_option("a")
        page.get_by_role("button", name="绑定调用方 Key", exact=True).click()
        expect(page.locator("#members tbody tr").first).to_contain_text("a（有效）")
        self.assertEqual(self.chat(fixture.CALLER_A)[0], 200)
        page.get_by_role("button", name="设为经理 alice", exact=True).click()
        expect(page.locator("#members tbody tr").first.locator("td").first).to_have_text("经理")
        page.get_by_role("button", name="为成员 alice 签发邀请", exact=True).click()
        expect(page.locator("#one-time")).to_be_visible()
        invitation = page.locator("#one-time-value").inner_text()
        self.assertRegex(invitation, r"^[0-9a-f]{64}$")
        visible = page.evaluate("() => JSON.stringify({url: location.href, local: {...localStorage}, session: {...sessionStorage},"
                                " attributes: [...document.querySelectorAll('*')].flatMap((node) => [...node.attributes].map((a) => a.value))})")
        self.assertNotIn(invitation, visible)
        page.get_by_role("button", name="已保存，关闭", exact=True).click()
        expect(page.locator("#one-time")).to_be_hidden()
        self.assertEqual(page.locator("#one-time-value").inner_text(), "")
        page.get_by_role("button", name="为成员 alice 签发恢复令牌", exact=True).click()
        self.confirm(page)
        expect(page.locator("#member-result")).to_have_text(re.compile("尚无本地登录凭据"))
        expect(page.locator("#one-time")).to_be_hidden()
        page.get_by_role("button", name="撤销调用方 a", exact=True).click()
        self.confirm(page, accept=False)
        self.assertEqual(self.chat(fixture.CALLER_A)[0], 200)
        page.get_by_role("button", name="撤销调用方 a", exact=True).click()
        self.confirm(page)
        expect(page.locator("#members tbody tr").first).to_contain_text("a（已撤销）")
        self.assertNotEqual(self.chat(fixture.CALLER_A)[0], 200)
        page.get_by_role("button", name="撤销成员 alice", exact=True).click()
        self.confirm(page)
        expect(page.locator("#members tbody tr").first.locator("td").nth(1)).to_have_text("已撤销")
        expect(page.get_by_role("button", name="撤销成员 alice", exact=True)).to_have_count(0)
        _, carol = self.member("alpha", "carol")
        page.get_by_role("button", name="刷新", exact=True).click()
        page.get_by_role("button", name="为成员 carol 签发恢复令牌", exact=True).click()
        self.confirm(page)
        expect(page.locator("#one-time")).to_be_visible()
        recovery = page.locator("#one-time-value").inner_text()
        self.assertRegex(recovery, r"^[0-9a-f]{64}$")
        self.assertEqual(self.session_status(carol), 200)
        page.get_by_role("button", name="撤销团队 alpha", exact=True).click()
        self.confirm(page)
        expect(page.locator("#team-detail-title")).to_have_text("团队 alpha（已撤销）")
        expect(page.locator("#member-form")).to_be_hidden()
        expect(page.locator("#binding-form")).to_be_hidden()
        self.assertEqual(self.session_status(carol), 401)
        page.get_by_role("button", name="退出", exact=True).click()
        self.assertNotIn(recovery, page.content())
        self.assertNotIn(invitation, page.content())
        expect(page.locator("#login")).to_be_visible()
        expect(page.locator("#teams tbody tr")).to_have_count(0)
        self.assertEqual(errors, [])

    def test_scoped_operator_and_viewer_see_only_permitted_actions(self):
        self.seed()
        page, errors = self.console(local.RECOVERY_ADMIN)
        expect(page.locator("#admin-scopes")).to_have_text("写入范围：identity_recovery")
        expect(page.locator("#identity-admin")).to_be_visible()
        expect(page.locator("#teams tbody th")).to_have_text(["alpha"])
        expect(page.locator("#team-form")).to_be_hidden()
        page.get_by_role("button", name="查看成员 alpha", exact=True).click()
        expect(page.locator("#member-form")).to_be_hidden()
        expect(page.locator("#binding-form")).to_be_hidden()
        expect(page.get_by_role("button", name="为成员 alice 签发恢复令牌", exact=True)).to_be_enabled()
        for name in ("撤销成员 alice", "为成员 alice 签发邀请", "设为经理 alice", "撤销团队 alpha"):
            expect(page.get_by_role("button", name=name, exact=True)).to_be_disabled()
        expect(page.locator("#configuration")).to_be_hidden()
        page, _ = self.console(fixture.VIEWER)
        expect(page.locator("#admin-scopes")).to_have_text("只读管理员")
        expect(page.locator("#teams tbody th")).to_have_text(["alpha"])
        expect(page.locator("#team-form")).to_be_hidden()
        page.get_by_role("button", name="查看成员 alpha", exact=True).click()
        expect(page.locator("#members tbody th")).to_have_text(["alice"])
        expect(page.get_by_role("button", name="撤销成员 alice", exact=True)).to_be_hidden()
        expect(page.locator("#configuration")).to_be_hidden()
        page, _ = self.console(local.READONLY_ADMIN)
        expect(page.locator("#admin-scopes")).to_have_text("写入范围：无（只读）")
        expect(page.locator("#teams tbody th")).to_have_text(["alpha"])
        expect(page.locator("#team-form")).to_be_hidden()
        expect(page.locator("#configuration")).to_be_hidden()
        page, _ = self.console(local.UMBRELLA_ADMIN)
        expect(page.locator("#teams tbody th")).to_have_text(["alpha"])
        expect(page.locator("#team-form")).to_be_visible()
        expect(page.locator("#configuration")).to_be_hidden()
        self.assertEqual(errors, [])

    def test_portal_manager_manages_only_ordinary_team_members(self):
        _, manager = self.member("alpha", "alice")
        self.assertEqual(self.http("PUT", "/admin/v1/identity/teams/alpha/members/alice/role", {"role": "manager"},
                                   key=fixture.OPERATOR, origin=False)[0], 204)
        page, errors = self.page("/portal", cookie=manager)
        expect(page.locator("#team-manage")).to_be_visible()
        expect(page.locator("#manage-list li")).to_have_text(["alice · 经理"])
        page.locator("#manage-member").fill("bob")
        page.get_by_role("button", name="创建成员", exact=True).click()
        expect(page.locator("#team-result")).to_have_text("成员 bob 已创建。")
        expect(page.locator("#manage-list li span")).to_have_text(["alice · 经理", "bob · 成员"])
        page.get_by_role("button", name="为 bob 签发邀请", exact=True).click()
        expect(page.locator("#manage-invite")).to_be_visible()
        invitation = page.locator("#manage-invite-value").inner_text()
        self.assertRegex(invitation, r"^[0-9a-f]{64}$")
        page.get_by_role("button", name="已保存", exact=True).click()
        expect(page.locator("#manage-invite")).to_be_hidden()
        page.get_by_role("button", name="撤销成员 bob", exact=True).click()
        dialog = page.locator("#manage-confirm")
        expect(dialog).to_be_visible()
        dialog.get_by_role("button", name="取消", exact=True).click()
        expect(page.locator("#manage-list li span")).to_have_text(["alice · 经理", "bob · 成员"])
        page.get_by_role("button", name="撤销成员 bob", exact=True).click()
        dialog.get_by_role("button", name="撤销", exact=True).click()
        expect(page.locator("#manage-list li span")).to_have_text(["alice · 经理", "bob · 已撤销"])
        self.assertEqual(self.http("POST", "/v1/auth/local/register", {"invitation": invitation, "password": local.PASSWORD})[0], 401)
        _, member = self.member("alpha", "carol")
        page, _ = self.page("/portal", cookie=member)
        requests = []
        page.on("request", lambda request: requests.append(request.url))
        page.reload(wait_until="networkidle")
        expect(page.locator("#team-session")).to_be_visible()
        expect(page.locator("#key-list")).to_be_attached()
        expect(page.locator("#team-manage")).to_be_hidden()
        self.assertFalse([url for url in requests if url.endswith("/v1/auth/team/members")])
        self.assertEqual(self.http("GET", "/v1/auth/team/members", cookie=member, origin=False)[0], 403)
        self.assertEqual(errors, [])

    def test_narrow_viewports_do_not_scroll_horizontally(self):
        self.seed()
        long_id = "member-" + "x" * 100
        self.assertEqual(self.http("PUT", "/admin/v1/identity/teams/alpha/members/" + long_id, key=fixture.OPERATOR, origin=False)[0], 204)
        _, session = self.member("beta", "dan")
        self.assertEqual(self.http("PUT", "/admin/v1/identity/teams/beta/members/dan/role", {"role": "manager"},
                                   key=fixture.OPERATOR, origin=False)[0], 204)
        self.assertEqual(self.http("PUT", "/admin/v1/identity/teams/beta/members/" + long_id, key=fixture.OPERATOR, origin=False)[0], 204)
        for path, page in (("/admin", self.console(fixture.OPERATOR, {"width": 375, "height": 812})[0]),
                           ("/portal", self.page("/portal", {"width": 375, "height": 812}, session)[0])):
            with self.subTest(path=path):
                if path == "/admin":
                    page.get_by_role("button", name="查看成员 alpha", exact=True).click()
                    expect(page.locator("#members tbody th")).to_have_text(["alice", long_id])
                    page.get_by_role("button", name=f"为成员 {long_id} 签发邀请", exact=True).click()
                    expect(page.locator("#one-time")).to_be_visible()
                else:
                    expect(page.locator("#manage-list li")).to_have_count(2)
                    page.get_by_role("button", name=f"为 {long_id} 签发邀请", exact=True).click()
                    expect(page.locator("#manage-invite")).to_be_visible()
                overflow = page.evaluate("() => document.documentElement.scrollWidth - document.documentElement.clientWidth")
                self.assertLessEqual(overflow, 1)


if __name__ == "__main__":
    unittest.main()
