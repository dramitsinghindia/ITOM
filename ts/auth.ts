// ts/auth.ts - Enterprise JWT (HS256 + RS256/OIDC JWKS) and API-key / dev authentication resolver.

import * as crypto from 'crypto';
import * as http from 'http';
import { Principal } from './orchestrator/orchestrator';

export interface AuthContext {
  tenantId: string;
  principal?: Principal;
  scopes?: string[];
  viaJwt: boolean;
  isInternalWebhook: boolean;
}

export interface JWTClaims {
  sub?: string;
  tenant_id?: string;
  tid?: string;
  roles?: string[];
  scopes?: string[];
  scope?: string;
  exp?: number;
  nbf?: number;
}

const WEAK_SECRETS = new Set([
  'dev-secret',
  'dev-secret-change-in-production',
  'itom-dev-signing-secret',
  'changeme',
  'secret',
  'password',
  'test-secret',
]);

export function isWeakSecret(secret: string | undefined): boolean {
  const s = (secret ?? '').trim();
  if (s.length < 16) return true;
  return WEAK_SECRETS.has(s.toLowerCase());
}

export function hasScope(ctx: AuthContext, scope: string): boolean {
  if (!ctx.viaJwt) return true;
  const roles = (ctx.principal?.roles ?? []).map((r) => r.toLowerCase());
  if (roles.includes('admin') || roles.includes('tenant_admin') || roles.includes('sre_lead') || roles.includes('itom_admin')) {
    return true;
  }
  const scopes = ctx.scopes ?? [];
  if (scopes.includes('*') || scopes.includes('itom:*') || scopes.includes(scope)) {
    return true;
  }
  // Operator / engineer role grants operational writes except freeze/admin governance
  if (roles.includes('operator') || roles.includes('tier2_specialist') || roles.includes('change_manager')) {
    return scope !== 'audit:admin';
  }
  return false;
}

export interface JWK {
  kty: string;
  kid?: string;
  alg?: string;
  n?: string;
  e?: string;
}

export class JWKSStore {
  private keys: Map<string, crypto.KeyObject> = new Map();
  private readonly url?: string;
  private fetchedAt = 0;

  constructor(opts: { url?: string; staticJson?: string } = {}) {
    this.url = opts.url;
    if (opts.staticJson) {
      this.loadJson(opts.staticJson);
      this.fetchedAt = Date.now();
    }
  }

  loadJson(raw: string): void {
    const parsed = JSON.parse(raw) as { keys?: JWK[] };
    const next = new Map<string, crypto.KeyObject>();
    for (const jwk of parsed.keys ?? []) {
      if (jwk.kty === 'RSA' && jwk.n && jwk.e) {
        try {
          const keyObj = crypto.createPublicKey({ key: jwk as unknown as crypto.JsonWebKey, format: 'jwk' });
          next.set(jwk.kid ?? '', keyObj);
        } catch {
          // Ignore malformed JWK entry
        }
      }
    }
    this.keys = next;
    this.fetchedAt = Date.now();
  }

  async getKey(kid = ''): Promise<crypto.KeyObject | null> {
    const stale = this.url && Date.now() - this.fetchedAt > 300_000;
    if ((!this.keys.has(kid) || stale) && this.url) {
      try {
        const res = await fetch(this.url);
        if (res.ok) {
          this.loadJson(await res.text());
        }
      } catch {
        // Fallback to cached keys
      }
    }
    const found = this.keys.get(kid);
    if (found) return found;
    if (!kid && this.keys.size === 1) {
      return Array.from(this.keys.values())[0];
    }
    return null;
  }
}

export function verifyHS256JWT(
  token: string,
  secret: string | undefined,
  nowSec = Math.floor(Date.now() / 1000),
  secretsByKid?: Record<string, string>,
): JWTClaims | null {
  const parts = token.split('.');
  if (parts.length !== 3) return null;
  try {
    const hdr = JSON.parse(Buffer.from(parts[0], 'base64url').toString('utf8')) as { alg?: string; kid?: string };
    if (hdr.alg !== 'HS256') return null;
    const key = (hdr.kid && secretsByKid?.[hdr.kid]) || secret;
    if (!key) return null;
    const expected = crypto.createHmac('sha256', key).update(`${parts[0]}.${parts[1]}`).digest();
    const got = Buffer.from(parts[2], 'base64url');
    if (expected.length !== got.length || !crypto.timingSafeEqual(expected, got)) {
      return null;
    }
    return validateClaims(parts[1], nowSec);
  } catch {
    return null;
  }
}

export async function verifyRS256JWT(
  token: string,
  jwks: JWKSStore,
  nowSec = Math.floor(Date.now() / 1000),
): Promise<JWTClaims | null> {
  const parts = token.split('.');
  if (parts.length !== 3) return null;
  try {
    const hdr = JSON.parse(Buffer.from(parts[0], 'base64url').toString('utf8')) as { alg?: string; kid?: string };
    if (hdr.alg !== 'RS256') return null;
    const pubKey = await jwks.getKey(hdr.kid ?? '');
    if (!pubKey) return null;
    const verifier = crypto.createVerify('RSA-SHA256');
    verifier.update(`${parts[0]}.${parts[1]}`);
    const sig = Buffer.from(parts[2], 'base64url');
    if (!verifier.verify(pubKey, sig)) {
      return null;
    }
    return validateClaims(parts[1], nowSec);
  } catch {
    return null;
  }
}

function validateClaims(payloadB64: string, nowSec: number): JWTClaims | null {
  const claims = JSON.parse(Buffer.from(payloadB64, 'base64url').toString('utf8')) as JWTClaims;
  if (claims.exp !== undefined && nowSec >= claims.exp) return null;
  if (claims.nbf !== undefined && nowSec < claims.nbf) return null;
  if (!claims.tenant_id && claims.tid) {
    claims.tenant_id = claims.tid;
  }
  if (!claims.tenant_id) return null;
  return claims;
}

export interface AuthConfig {
  jwtSecret?: string;
  jwtSecretsByKid?: Record<string, string>;
  jwks?: JWKSStore;
  apiKeys: Record<string, string>;
  requireAuth: boolean;
  internalWebhookKey?: string;
  defaultTenant: string;
}

export async function authenticateRequest(req: http.IncomingMessage, cfg: AuthConfig): Promise<AuthContext | null> {
  const hdrTenant = String(req.headers['x-tenant-id'] ?? '').trim();
  const authHeader = String(req.headers['authorization'] ?? '').trim();
  let token = String(req.headers['x-api-key'] ?? '').trim();
  if (!token && authHeader.toLowerCase().startsWith('bearer ')) {
    token = authHeader.slice(7).trim();
  }

  // 1. JWT Bearer authentication (HS256 with optional kid rotation or RS256 OIDC JWKS)
  if ((cfg.jwtSecret || cfg.jwtSecretsByKid || cfg.jwks) && token && token.split('.').length === 3) {
    let claims: JWTClaims | null = null;
    if (cfg.jwtSecret || cfg.jwtSecretsByKid) {
      claims = verifyHS256JWT(token, cfg.jwtSecret, undefined, cfg.jwtSecretsByKid);
    }
    if (!claims && cfg.jwks) {
      claims = await verifyRS256JWT(token, cfg.jwks);
    }
    if (!claims || !claims.tenant_id) {
      return null;
    }
    const scopes = Array.isArray(claims.scopes)
      ? claims.scopes
      : typeof claims.scope === 'string'
        ? claims.scope.trim().split(/\s+/).filter(Boolean)
        : [];
    return {
      tenantId: claims.tenant_id,
      viaJwt: true,
      isInternalWebhook: false,
      scopes,
      principal: {
        id: claims.sub ?? 'jwt-user',
        tenantId: claims.tenant_id,
        roles: Array.isArray(claims.roles) ? claims.roles : [],
      },
    };
  }

  // 2. API Key / Internal Webhook authentication
  const authRequired =
    cfg.requireAuth ||
    Object.keys(cfg.apiKeys).length > 0 ||
    Boolean(cfg.jwtSecret) ||
    Boolean(cfg.jwtSecretsByKid && Object.keys(cfg.jwtSecretsByKid).length > 0) ||
    Boolean(cfg.jwks);
  if (authRequired) {
    if (!token) return null;
    if (
      cfg.internalWebhookKey &&
      token.length === cfg.internalWebhookKey.length &&
      crypto.timingSafeEqual(Buffer.from(token), Buffer.from(cfg.internalWebhookKey))
    ) {
      return {
        tenantId: hdrTenant || cfg.defaultTenant,
        viaJwt: false,
        isInternalWebhook: true,
      };
    }
    for (const [k, t] of Object.entries(cfg.apiKeys)) {
      if (k.length === token.length && crypto.timingSafeEqual(Buffer.from(k), Buffer.from(token))) {
        return {
          tenantId: t,
          viaJwt: false,
          isInternalWebhook: false,
        };
      }
    }
    return null;
  }

  // 3. Dev mode (auth disabled)
  let queryTenant = '';
  if (req.method === 'GET' && req.url) {
    try {
      const u = new URL(req.url, 'http://localhost');
      queryTenant = (u.searchParams.get('tenant_id') ?? '').trim();
    } catch {
      queryTenant = '';
    }
  }
  return {
    tenantId: hdrTenant || queryTenant || cfg.defaultTenant,
    viaJwt: false,
    isInternalWebhook: false,
  };
}
