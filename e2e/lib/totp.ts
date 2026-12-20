import { authenticator } from 'otplib';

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
  return authenticator.generate(secret);
}
