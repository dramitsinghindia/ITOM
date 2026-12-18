// ts/auth.ts - Enterprise JWT (HS256) and API-key / dev authentication resolver.

import * as crypto from 'crypto';
import * as http from 'http';
import { Principal } from './orchestrator/orchestrator';

export interface AuthContext {
  tenantId: string;
  principal?: Principal;
  viaJwt: boolean;
  isInternalWebhook: boolean;
}

export interface JWTClaims {
  sub?: string;
  tenant_id?: string;
  tid?: string;
  roles?: string[];
  exp?: number;
  nbf?: number;
}

export function verifyHS256JWT(token: string, secret: string, nowSec = Math.floor(Date.now() / 1000)): JWTClaims | null {
  const parts = token.split('.');
  if (parts.length !== 3) return null;
  try {
    const hdr = JSON.parse(Buffer.from(parts[0], 'base64url').toString('utf8')) as { alg?: string };
    if (hdr.alg !== 'HS256') return null;
    const expected = crypto.createHmac('sha256', secret).update(`${parts[0]}.${parts[1]}`).digest();
    const got = Buffer.from(parts[2], 'base64url');
    if (expected.length !== got.length || !crypto.timingSafeEqual(expected, got)) {
      return null;
    }
    const claims = JSON.parse(Buffer.from(parts[1], 'base64url').toString('utf8')) as JWTClaims;
    if (claims.exp !== undefined && nowSec >= claims.exp) return null;
    if (claims.nbf !== undefined && nowSec < claims.nbf) return null;
    if (!claims.tenant_id && claims.tid) {
      claims.tenant_id = claims.tid;
    }
    if (!claims.tenant_id) return null;
    return claims;
  } catch {
    return null;
  }
}

export interface AuthConfig {
  jwtSecret?: string;
  apiKeys: Record<string, string>;
  requireAuth: boolean;
  internalWebhookKey?: string;
  defaultTenant: string;
}

export function authenticateRequest(req: http.IncomingMessage, cfg: AuthConfig): AuthContext | null {
  const hdrTenant = String(req.headers['x-tenant-id'] ?? '').trim();
  const authHeader = String(req.headers['authorization'] ?? '').trim();
  let token = String(req.headers['x-api-key'] ?? '').trim();
  if (!token && authHeader.toLowerCase().startsWith('bearer ')) {
    token = authHeader.slice(7).trim();
  }

  // 1. JWT Bearer authentication (extracts verified tenant + principal roles)
  if (cfg.jwtSecret && token && token.split('.').length === 3) {
    const claims = verifyHS256JWT(token, cfg.jwtSecret);
    if (!claims || !claims.tenant_id) {
      return null;
    }
    return {
      tenantId: claims.tenant_id,
      viaJwt: true,
      isInternalWebhook: false,
      principal: {
        id: claims.sub ?? 'jwt-user',
        tenantId: claims.tenant_id,
        roles: Array.isArray(claims.roles) ? claims.roles : [],
      },
    };
  }

  // 2. API Key / Internal Webhook authentication
  const authRequired = cfg.requireAuth || Object.keys(cfg.apiKeys).length > 0 || Boolean(cfg.jwtSecret);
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
  return {
    tenantId: hdrTenant || cfg.defaultTenant,
    viaJwt: false,
    isInternalWebhook: false,
  };
}
