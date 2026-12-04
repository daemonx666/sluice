"""Chrome WebAuthn acceptance through a CDP virtual authenticator. Build first.

Set SLUICE_TEST_CHROME to a Chrome executable when Playwright's bundled browser is absent.
Every identity and credential is synthetic and stays inside a temporary database.
"""
import base64
import json
import os
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from playwright.sync_api import expect, sync_playwright

import admin_api as fixture
import local_authentication as local

GET = """async ({options, uv}) => {
  const publicKey = {...options.publicKey};
  if (uv) publicKey.userVerification = uv;
  try {
    const credential = await navigator.credentials.get({publicKey: PublicKeyCredential.parseRequestOptionsFromJSON(publicKey)});
    return {json: credential.toJSON(), flags: new Uint8Array(credential.response.authenticatorData)[32]};
  } catch (error) {
    return {error: error.name};
  }
}"""

REGISTER = """async ({uv, strip}) => {
  const start = await fetch("/v1/auth/local/passkey/register/start", {method: "POST"});
  if (!start.ok) return {start: start.status};
  const options = await start.json();
  if (strip) {
    delete options.publicKey.extensions;
    options.publicKey.excludeCredentials = [];
  }
  if (uv) options.publicKey.authenticatorSelection.userVerification = uv;
  let credential;
  try {
    credential = await navigator.credentials.create({publicKey: PublicKeyCredential.parseCreationOptionsFromJSON(options.publicKey)});
  } catch (error) {
    return {error: error.name};
  }
  const flags = new Uint8Array(credential.response.getAuthenticatorData())[32];
  const finish = await fetch("/v1/auth/local/passkey/register/finish", {
    method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(credential.toJSON())});
  return {status: finish.status, flags};
}"""


class Blank(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_GET(self):
        body = b"<!doctype html><meta charset=utf-8><title>other origin</title><p>other origin</p>"
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class LocalAuthBrowser(local.LocalFixture, unittest.TestCase):
    stop_server = fixture.AdminAPI.stop_server
    stop_process = fixture.AdminAPI.stop_process
    request = fixture.AdminAPI.request
    chat = fixture.AdminAPI.chat

    def setUp(self):
        fixture.AdminAPI.setUp(self)
        self.other = ThreadingHTTPServer(("127.0.0.1", 0), Blank)
        self.other.daemon_threads = True
        threading.Thread(target=self.other.serve_forever, daemon=True).start()
        self.addCleanup(self.other.server_close)
        self.addCleanup(self.other.shutdown)
        playwright = sync_playwright().start()
        self.addCleanup(playwright.stop)
        chrome = os.environ.get("SLUICE_TEST_CHROME")
        browser = playwright.chromium.launch(headless=True, **({"executable_path": chrome} if chrome else {}))
        self.addCleanup(browser.close)
        self.context = browser.new_context()
        self.page = self.context.new_page()
        self.errors = []
        self.page.on("pageerror", lambda error: self.errors.append(str(error)))
        self.page.on("console", lambda message: self.errors.append(message.text)
                     if message.type == "error" and "Failed to load resource" not in message.text else None)
        self.page.goto(self.origin() + "/portal", wait_until="domcontentloaded")
        self.cdp = self.context.new_cdp_session(self.page)
        self.cdp.send("WebAuthn.enable", {"enableUI": False})
        self.authenticator = self.cdp.send("WebAuthn.addVirtualAuthenticator", {"options": {
            "protocol": "ctap2", "ctap2Version": "ctap2_1", "transport": "internal", "hasResidentKey": True,
            "hasUserVerification": True, "isUserVerified": True, "automaticPresenceSimulation": True}})["authenticatorId"]

    def other_origin(self):
        return f"http://localhost:{self.other.server_address[1]}"

    def user_verified(self, value):
        self.cdp.send("WebAuthn.setUserVerified", {"authenticatorId": self.authenticator, "isUserVerified": value})

    def credentials(self):
        return self.cdp.send("WebAuthn.getCredentials", {"authenticatorId": self.authenticator})["credentials"]

    def use_session(self, session):
        name, value = session.split("=", 1)
        self.context.clear_cookies()
        self.context.add_cookies([{"name": name, "value": value, "url": self.origin()}])

    def browser_register(self, session, uv=None, strip=False):
        self.use_session(session)
        self.page.goto(self.origin() + "/portal", wait_until="domcontentloaded")
        return self.page.evaluate(REGISTER, {"uv": uv, "strip": strip})

    def browser_assertion(self, options, uv=None, origin=None):
        self.page.goto((origin or self.origin()) + ("/portal" if origin is None else "/"), wait_until="domcontentloaded")
        return self.page.evaluate(GET, {"options": options, "uv": uv})

    @staticmethod
    def signed_origin(credential):
        return json.loads(local.unb64url(credential["response"]["clientDataJSON"]))["origin"]

    def test_portal_registration_passkey_recovery_and_removal(self):
        page = self.page
        invitation = self.invite()
        page.reload(wait_until="domcontentloaded")
        expect(page.locator("#local-access")).to_be_visible()
        expect(page.locator("#team-signin")).to_be_hidden()
        page.locator("summary", has_text="使用邀请设置密码").click()
        page.locator("#local-invite").fill(invitation)
        page.locator("#local-new-password").fill(local.PASSWORD)
        page.get_by_role("button", name="设置密码并继续").click()
        expect(page.locator("#local-mfa")).to_be_visible()
        page.locator("#totp-setup").click()
        expect(page.locator("#totp-secret")).to_be_visible()
        secret = page.locator("#totp-secret-value").inner_text().strip()
        self.assertTrue(page.locator("#totp-link").get_attribute("href").startswith("otpauth://totp/Sluice:alpha%2Falice?"))
        page.locator("#totp-code").fill(self.clock.code(secret))
        page.get_by_role("button", name="验证并登录").click()
        expect(page.locator("#team-session")).to_be_visible()
        expect(page.locator("#team-identity")).to_have_text("alpha · alice")
        expect(page.locator("#totp-secret")).to_be_hidden()
        expect(page.locator("#local-factors")).to_be_visible()
        expect(page.locator("#passkeys-empty")).to_be_visible()
        expect(page.locator("#totp-remove")).to_be_visible()
        expect(page.locator("#totp-add")).to_be_hidden()
        page.locator("#passkey-register").click()
        expect(page.locator("#team-result")).to_have_text("Passkey 已添加，请重新登录。")
        expect(page.locator("#local-access")).to_be_visible()
        stored = self.credentials()
        self.assertEqual(len(stored), 1)
        page.locator("#local-team").fill("alpha")
        page.locator("#local-member").fill("alice")
        page.locator("#passkey-login").click()
        expect(page.locator("#team-session")).to_be_visible()
        expect(page.locator("#passkey-list li")).to_have_count(1)
        with self.database() as db:
            saved = json.loads(db.execute("SELECT credential_json FROM identity_local_passkeys").fetchone()[0])
        self.assertEqual(saved["cred"]["counter"], self.credentials()[0]["signCount"])
        self.assertEqual(base64.b64decode(self.credentials()[0]["credentialId"]), local.unb64url(saved["cred"]["cred_id"]))
        page.locator("#passkey-register").click()
        expect(page.locator("#team-result")).to_have_text("此 Passkey 已添加到当前账号。")
        expect(page.locator("#team-session")).to_be_visible()
        page.locator("#recovery-reset").click()
        expect(page.locator("#recovery-codes")).to_be_visible()
        codes = page.locator("#recovery-code-values").inner_text().split()
        self.assertEqual(len(codes), 10)
        expect(page.locator("#local-access")).to_be_visible()
        page.locator("#recovery-hide").click()
        expect(page.locator("#recovery-codes")).to_be_hidden()
        page.locator("#local-password").fill(local.PASSWORD)
        page.get_by_role("button", name="登录", exact=True).click()
        expect(page.locator("#local-mfa")).to_be_visible()
        page.locator("summary", has_text="改用恢复码").click()
        page.locator("#recovery-code").fill(codes[0])
        page.get_by_role("button", name="使用恢复码登录").click()
        expect(page.locator("#team-session")).to_be_visible()
        page.locator("#passkey-list button").click()
        expect(page.locator("#team-result")).to_have_text("Passkey 已移除，请重新登录。")
        with self.database() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM identity_local_passkeys").fetchone()[0], 0)
        storage = page.evaluate("() => JSON.stringify({local: {...localStorage}, session: {...sessionStorage}, cookie: document.cookie})")
        for value in [local.PASSWORD, secret, *codes]:
            self.assertNotIn(value, storage)
        self.assertEqual(self.errors, [])

    def test_user_verification_downgrade_is_rejected_by_server(self):
        _, session = self.member()
        # Chrome performs UV whenever the authenticator can, so the downgraded
        # registration uses a second authenticator without UV, like a security
        # key with no PIN, to obtain a genuine UV=false attestation.
        no_uv = self.cdp.send("WebAuthn.addVirtualAuthenticator", {"options": {
            "protocol": "ctap2", "ctap2Version": "ctap2_1", "transport": "usb", "hasResidentKey": False,
            "hasUserVerification": False, "automaticPresenceSimulation": True}})["authenticatorId"]
        result = self.browser_register(session, uv="discouraged", strip=True)
        self.cdp.send("WebAuthn.removeVirtualAuthenticator", {"authenticatorId": no_uv})
        self.assertNotIn("error", result, result)
        self.assertFalse(result["flags"] & 0x04, "the browser did not produce a UV=false attestation")
        self.assertEqual(result["status"], 401)
        with self.database() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM identity_local_passkeys").fetchone()[0], 0)
        self.assertEqual(self.session_status(session), 200)
        # The tampered client also drops credProtect so the authenticator may later sign without UV.
        result = self.browser_register(session, strip=True)
        self.assertEqual(result.get("status"), 204, result)
        self.assertTrue(result["flags"] & 0x04)
        self.user_verified(False)
        for downgrade in ("preferred", "discouraged"):
            options, pending = self.passkey_start()
            result = self.browser_assertion(options, uv=downgrade)
            if "error" not in result and not result["flags"] & 0x04:
                break
        self.assertNotIn("error", result, result)
        self.assertFalse(result["flags"] & 0x04, "the browser did not produce a UV=false assertion")
        status, cookie, raw = self.passkey_finish(pending, result["json"])
        self.assertEqual((status, cookie), (401, None), raw)
        self.user_verified(True)
        options, pending = self.passkey_start()
        result = self.browser_assertion(options)
        self.assertTrue(result["flags"] & 0x04)
        status, cookie, raw = self.passkey_finish(pending, result["json"])
        self.assertEqual(status, 200, raw)
        self.assertEqual(self.session_status(cookie), 200)

    def test_signed_origin_and_http_origin_are_checked_separately(self):
        _, session = self.member()
        self.assertEqual(self.browser_register(session).get("status"), 204)
        options, pending = self.passkey_start()
        result = self.browser_assertion(options, origin=self.other_origin())
        self.assertNotIn("error", result, result)
        self.assertEqual(self.signed_origin(result["json"]), self.other_origin())
        status, cookie, raw = self.passkey_finish(pending, result["json"])
        self.assertEqual((status, cookie), (401, None), raw)
        options, pending = self.passkey_start()
        result = self.browser_assertion(options)
        self.assertEqual(self.signed_origin(result["json"]), self.origin())
        for outer in ("http://evil.example", self.other_origin(), False):
            status, cookie, raw = self.passkey_finish(pending, result["json"], origin=outer)
            self.assertEqual((status, self.code(raw)), (403, "invalid_login_origin"), outer)
        status, cookie, raw = self.passkey_finish(pending, result["json"])
        self.assertEqual(status, 200, raw)
        self.assertEqual(self.session_status(cookie), 200)
        self.assertEqual(self.passkey_finish(pending, result["json"])[0], 401)


if __name__ == "__main__":
    unittest.main()
