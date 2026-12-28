import type { APIRequestContext } from '@playwright/test';
import { currentTotpCode, secretFromOtpauthUrl } from './totp';

// First-run account creation (`/setup`) plus the mandatory TOTP enrollment
// every claude-run account requires (src/auth.rs totp_setup_submit; there is
// no bypass). On return, `context`'s cookie jar holds a session for an
// enrolled, signed-in account (export it with `context.storageState()` for
// reuse by the browser projects) and the function returns the account's
// base32 TOTP secret, for a spec that needs to drive a *fresh* login
// (e.g. the redirect-back-to-requested-page check, which must start signed
// out).
export async function bootstrapAdmin(
  context: APIRequestContext,
  username: string,
  password: string,
): Promise<string> {
  // `/setup` redirects straight to `/account/2fa/setup` (a fresh account has
  // no TOTP yet) and APIRequestContext follows that redirect, so this
  // response body is the enrollment page.
  const setupResp = await context.post('/setup', {
    form: { username, password, confirm: password },
  });
  if (!setupResp.ok()) {
    throw new Error(`POST /setup failed: ${setupResp.status()} ${await setupResp.text()}`);
  }
  const setupHtml = await setupResp.text();
  const urlMatch = setupHtml.match(/<div class="url">([^<]+)<\/div>/);
  if (!urlMatch) {
    throw new Error(`could not find the otpauth URL on the TOTP enrollment page:\n${setupHtml}`);
  }
  const secret = secretFromOtpauthUrl(urlMatch[1]);

  const confirmResp = await context.post('/account/2fa/setup', {
    form: { code: currentTotpCode(secret) },
  });
  if (!confirmResp.ok()) {
    throw new Error(
      `POST /account/2fa/setup failed: ${confirmResp.status()} ${await confirmResp.text()}`,
    );
  }
  return secret;
}
