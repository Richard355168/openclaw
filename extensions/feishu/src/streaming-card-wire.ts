/**
 * Wire-level helpers for the Feishu streaming card: CardKit token lifecycle,
 * API base/host policy resolution, response auditing, and streaming text
 * merging. Split from streaming-card.ts to respect the repo's max-lines
 * budget without a suppression.
 */

import type { Client } from "@larksuiteoapi/node-sdk";
import { resolveExpiresAtMsFromDurationSeconds } from "openclaw/plugin-sdk/number-runtime";
import { readProviderJsonResponse } from "openclaw/plugin-sdk/provider-http";
import { fetchWithSsrFGuard, type LookupFn } from "openclaw/plugin-sdk/ssrf-runtime";
import { sliceUtf16Safe } from "openclaw/plugin-sdk/text-utility-runtime";
import { FEISHU_HTTP_TIMEOUT_MS } from "./client-timeout.js";
import { getFeishuUserAgent } from "./client.js";
import { getFeishuCredentialOwner } from "./tenant-token.js";
import type { FeishuDomain } from "./types.js";

export type Credentials = {
  appId: string;
  appSecret: string;
  domain?: FeishuDomain;
  httpTimeoutMs?: number;
};

export type FeishuStreamingFetch = typeof fetch;

export type FeishuStreamingDeps = {
  /** Override fetch for tests while preserving the real SSRF guard path. */
  fetchImpl?: FeishuStreamingFetch;
  /** Override hostname lookup for hermetic SSRF-guard tests. */
  lookupFn?: LookupFn;
};

export type CardKitResponse = { code?: number; msg?: string; data?: { card_id?: string } };
export type TenantToken = { token: string; expiresAt: number };

export const STREAMING_UPDATE_THROTTLE_MS = 160;
const STREAMING_SIGNIFICANT_DELTA_CHARS = 18;
const FEISHU_STREAMING_TOKEN_DEFAULT_LIFETIME_SECONDS = 7200;

function createCardTokens(deps?: FeishuStreamingDeps) {
  let cached: TenantToken | undefined;
  let pending: Promise<TenantToken> | undefined;
  return (creds: Credentials, rejected?: TenantToken) => {
    if (rejected && cached === rejected) {
      cached = undefined;
    }
    if (cached && cached.expiresAt > Date.now() + 60_000) {
      return Promise.resolve(cached);
    }
    return (pending ??= fetchToken(creds, deps)
      .then((next) => (cached = next))
      .finally(() => {
        pending = undefined;
      }));
  };
}

// Tokens are cached per credential owner (a managed client's owner, else the
// client itself) so accounts sharing a process never mix tenant tokens.
const cardTokens = new WeakMap<
  object,
  { creds: Credentials; get: ReturnType<typeof createCardTokens> }
>();
export function getCardTokens(client: Client, creds: Credentials, deps?: FeishuStreamingDeps) {
  const owner = getFeishuCredentialOwner(client);
  const existing = cardTokens.get(owner);
  if (
    existing &&
    existing.creds.appId === creds.appId &&
    existing.creds.appSecret === creds.appSecret &&
    existing.creds.domain === creds.domain
  ) {
    return existing.get;
  }
  const get = createCardTokens(deps);
  cardTokens.set(owner, { creds, get });
  return get;
}

function resolveStreamingTokenExpiresAt(value: unknown, nowMs = Date.now()): number {
  if (typeof value === "number" && Number.isFinite(value) && value <= 0) {
    return nowMs;
  }
  return (
    resolveExpiresAtMsFromDurationSeconds(value, { nowMs }) ??
    nowMs + FEISHU_STREAMING_TOKEN_DEFAULT_LIFETIME_SECONDS * 1000
  );
}

export function resolveApiBase(domain?: FeishuDomain): string {
  if (domain === "lark") {
    return "https://open.larksuite.com/open-apis";
  }
  if (domain && domain !== "feishu" && domain.startsWith("http")) {
    return `${domain.replace(/\/+$/, "")}/open-apis`;
  }
  return "https://open.feishu.cn/open-apis";
}

export function resolveAllowedHostnames(domain?: FeishuDomain): string[] {
  if (domain === "lark") {
    return ["open.larksuite.com"];
  }
  if (domain && domain !== "feishu" && domain.startsWith("http")) {
    try {
      return [new URL(domain).hostname];
    } catch {
      return [];
    }
  }
  return ["open.feishu.cn"];
}

export function cancelUnreadResponseBody(response: Response): void {
  // A rejected response leaves its body unread; start cancellation before the
  // guarded dispatcher is released so the connection is not leaked. Do not
  // await: debug capture can tee the stream and deadlock a waiter.
  if (!response.bodyUsed) {
    void response.body?.cancel().catch(() => undefined);
  }
}

async function fetchToken(creds: Credentials, deps?: FeishuStreamingDeps): Promise<TenantToken> {
  const now = Date.now();
  const { response, release } = await fetchWithSsrFGuard({
    url: `${resolveApiBase(creds.domain)}/auth/v3/tenant_access_token/internal`,
    init: {
      method: "POST",
      headers: { "Content-Type": "application/json", "User-Agent": getFeishuUserAgent() },
      body: JSON.stringify({ app_id: creds.appId, app_secret: creds.appSecret }),
    },
    fetchImpl: deps?.fetchImpl,
    lookupFn: deps?.lookupFn,
    policy: { allowedHostnames: resolveAllowedHostnames(creds.domain) },
    auditContext: "feishu.streaming-card.token",
    timeoutMs: creds.httpTimeoutMs ?? FEISHU_HTTP_TIMEOUT_MS,
  });
  let data: {
    code: number;
    msg: string;
    tenant_access_token?: string;
    expire?: number;
  };
  try {
    if (!response.ok) {
      cancelUnreadResponseBody(response);
      throw new Error(`Token request failed with HTTP ${response.status}`);
    }
    data = await readProviderJsonResponse(response, "feishu.streaming-card.token");
  } finally {
    await release();
  }
  if (data.code !== 0 || !data.tenant_access_token) {
    throw new Error(`Token error: ${data.msg}`);
  }
  return {
    token: data.tenant_access_token,
    expiresAt: resolveStreamingTokenExpiresAt(data.expire, now),
  };
}

export function truncateSummary(text: string, max = 50): string {
  const clean = text.replace(/\n/g, " ").trim();
  // Slice on a code-point boundary so CardKit never receives a lone surrogate at the limit.
  return clean.length <= max ? clean : sliceUtf16Safe(clean, 0, max - 3) + "...";
}

export function shouldPushStreamingUpdate(previousText: string, nextText: string): boolean {
  return (
    !previousText ||
    /[\n。！？!?；;：:]$/.test(nextText) ||
    nextText.length - previousText.length >= STREAMING_SIGNIFICANT_DELTA_CHARS
  );
}
