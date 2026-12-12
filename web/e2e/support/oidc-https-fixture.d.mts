export const fixtureSubject: string;
export interface OidcHttpsFixture {
  origin: string;
  issuer: string;
  chromiumHome: string;
  ca: string;
  receipts: Array<{ path: string; method: string }>;
  environment: Record<string, string>;
  close(): Promise<void>;
}
export function startOidcHttpsFixture(options: {
  directory: string;
  controlPort: number;
  operatorPort?: number;
  issuerPort?: number;
}): Promise<OidcHttpsFixture>;
export function seedOidcIdentity(options: {
  controlOrigin: string;
  bootstrapToken: string;
  tenant: string;
}): Promise<{ subject: string; tenant: string }>;
