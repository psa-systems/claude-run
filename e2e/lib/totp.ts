import { generateSync } from 'otplib';

// The `/account/2fa/setup` page (templates/totp_setup.html) prints the
// enrollment URI in plain text inside `.url` as a fallback for "cannot scan
// the QR code"; the suite reads that text instead of decoding the QR image.
export function secretFromOtpauthUrl(otpauthUrl: string): string {
  const match = otpauthUrl.match(/[?&]secret=([^&\s]+)/);
  if (!match) {
    throw new Error(`no "secret" param in otpauth URL: ${otpauthUrl}`);
  }
  return match[1];
}

export function currentTotpCode(secret: string): string {
  return generateSync({ secret });
}

// Login-time verification refuses a TOTP step it has already seen
// (src/web_admin.rs verify_totp_or_recovery), and enrollment
// (lib/bootstrap.ts) consumes a step from this same secret moments earlier,
// so a login driven right after enrollment can be handed the exact code the
// server already spent. Waiting out the rest of the current 30s step
// guarantees the next `currentTotpCode` call returns a fresh one.
export function msUntilNextTotpStep(periodSeconds = 30): number {
  const intoStep = (Date.now() / 1000) % periodSeconds;
  return Math.ceil((periodSeconds - intoStep) * 1000) + 500;
}
