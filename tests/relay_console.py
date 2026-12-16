"""Browser acceptance for relay site accounts: the setup wizard page creates the
first root with a password, a TOTP factor and recovery codes, then closes; the
admin console signs the root in with username, password and TOTP code and
signs out again. Needs Playwright with Chromium (see README).

Build first. Every credential, key, identity and database here is a synthetic test value.
"""
import json
import os
import unittest

import relay_users
from local_authentication import PASSWORD

from playwright.sync_api import expect, sync_playwright


class RelayConsole(relay_users.RelayUsers):
    test_operator_created_user_calls_within_group_wallet_and_limits = None

    def setup_token(self):
        for line in self.log_text().splitlines():
            if line.startswith("{"):
                fields = json.loads(line).get("fields", {})
                if fields.get("event") == "relay_setup_token":
                    return fields["token"]
        self.fail("no setup token in the log")

    def test_setup_page_then_console_account_sign_in(self):
        base = f"http://localhost:{self.port}"
        chrome = os.environ.get("SLUICE_CHROME")
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(headless=True, **({"executable_path": chrome} if chrome else {}))
            try:
                self.run_flow(browser.new_page(), base)
            finally:
                browser.close()

    def run_flow(self, page, base):
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))

        page.goto(base + "/setup", wait_until="domcontentloaded")
        page.fill("#setup-token", self.setup_token())
        page.fill("#setup-username", "Root")
        page.fill("#setup-email", "root@example.com")
        page.fill("#setup-password", PASSWORD)
        page.fill("#setup-confirm", PASSWORD + "x")
        page.click("#account-step button[type=submit]")
        expect(page.locator("#setup-result")).to_have_text("两次输入的密码不一致。")
        page.fill("#setup-confirm", PASSWORD)
        page.click("#account-step button[type=submit]")
        expect(page.locator("#totp-step")).to_be_visible()
        secret = page.input_value("#totp-secret")
        page.fill("#totp-code", self.clock.code(secret))
        page.click("#totp-step button[type=submit]")
        expect(page.locator("#done-step")).to_be_visible()
        codes = page.input_value("#recovery-codes").split("\n")
        self.assertEqual(len(codes), 10)
        self.assertEqual(page.goto(base + "/setup").status, 404)

        page.goto(base + "/admin", wait_until="domcontentloaded")
        page.fill("#account-login", "root@example.com")
        page.fill("#account-password", "wrong-password-0000")
        page.click("#account-form button[type=submit]")
        expect(page.locator("#login-result")).to_have_text("用户名、密码或验证码不正确。")
        page.fill("#account-password", PASSWORD)
        page.click("#account-form button[type=submit]")
        expect(page.locator("#account-code-form")).to_be_visible()
        page.fill("#account-code", self.clock.code(secret))
        page.click("#account-code-form button[type=submit]")
        expect(page.locator("#console")).to_be_visible()
        expect(page.locator("#identity")).to_contain_text("超级管理员")
        self.assertNotIn("root@example.com", page.locator("#identity").inner_text())

        page.click("#signout")
        expect(page.locator("#login")).to_be_visible()
        # Signing out ends the session cookie too, not just the page state.
        page.wait_for_function(
            "fetch('/admin/v1/status', {cache: 'no-store'}).then(r => r.status === 401)", polling=250, timeout=5000)
        self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
