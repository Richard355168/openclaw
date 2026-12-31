import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { createDeferred } from "openclaw/plugin-sdk/concurrency-runtime";
import type { LookupFn } from "openclaw/plugin-sdk/ssrf-runtime";
import { jsonResponse, withFetchPreconnect } from "openclaw/plugin-sdk/test-env";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { listenOnLoopback } from "../../test-support/hanging-loopback-server.js";
import { readRequestBody, stripDispatcher, writeOversizedJson } from "./http.test-support.js";
import { withFeishuSendContext } from "./send-context.js";
import { FeishuStreamingSession } from "./streaming-card.js";
import {
  createStreamingSession,
  createStreamingTokenPayload,
  type StreamingFetchDeps,
} from "./streaming-card.test-support.js";

const FEISHU_JSON_MAX_BYTES = 16 * 1024 * 1024;
type FeishuStreamingFetch = typeof fetch;

type StreamingSessionState = {
  cardId: string;
  messageId: string;
  sequence: number;
  currentText: string;
  sentText: string;
  hasNote: boolean;
};

type StreamingRequest = {
  url: URL;
  body: string;
  req: IncomingMessage;
  res: ServerResponse;
};

const serverStops: Array<() => Promise<void>> = [];
const hermeticPublicLookup: LookupFn = async () => [{ address: "93.184.216.34", family: 4 }];

async function createStreamingFetch(
  handler: (request: StreamingRequest) => void | Promise<void>,
): Promise<StreamingFetchDeps> {
  const server = createServer((req, res) => {
    void (async () => {
      const url = new URL(req.url ?? "/", "http://127.0.0.1");
      const body = await readRequestBody(req);
      await handler({ url, body, req, res });
    })().catch((error: unknown) => {
      if (!res.headersSent) {
        res.writeHead(500, { "content-type": "text/plain" });
      }
      res.end(String(error));
    });
  });
  const port = await listenOnLoopback(server);
  serverStops.push(async () => {
    await new Promise<void>((resolve, reject) => {
      server.close((err) => (err ? reject(err) : resolve()));
    });
  });
  return { fetchImpl: createLocalRedirectFetch(port), lookupFn: hermeticPublicLookup };
}

function createLocalRedirectFetch(port: number): FeishuStreamingFetch {
  const realFetch = globalThis.fetch.bind(globalThis);
  return withFetchPreconnect(async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(input instanceof Request ? input.url : input.toString());
    if (url.hostname === "open.feishu.cn" || url.hostname === "open.larksuite.com") {
      const loopback = new URL(`${url.pathname}${url.search}`, `http://127.0.0.1:${port}`);
      return await realFetch(loopback, stripDispatcher(init));
    }
    return await realFetch(input, init);
  });
}

function createMemoryFetch(
  handler: (url: URL, body: string, init?: RequestInit) => Response | Promise<Response>,
): StreamingFetchDeps {
  return {
    fetchImpl: withFetchPreconnect(
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = new URL(input instanceof Request ? input.url : input.toString());
        const body = typeof init?.body === "string" ? init.body : "";
        return await handler(url, body, init);
      }),
    ) as FeishuStreamingFetch,
    lookupFn: hermeticPublicLookup,
  };
}

function writeJson(res: ServerResponse, payload: unknown, status = 200): void {
  res.writeHead(status, { "content-type": "application/json" });
  res.end(JSON.stringify(payload));
}

function jsonResponse(payload: unknown, status = 200): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { "content-type": "application/json" },
  });
}

function setStreamingSessionInternals(
  session: FeishuStreamingSession,
  values: {
    state?: StreamingSessionState;
    lastUpdateTime?: number;
    startedAtMs?: number;
  },
): void {
  const internals = session as unknown as {
    state: StreamingSessionState | null;
    lastUpdateTime: number;
    startedAtMs: number | null;
  };
  if (values.state !== undefined) {
    internals.state = values.state;
  }
  if (values.lastUpdateTime !== undefined) {
    internals.lastUpdateTime = values.lastUpdateTime;
  }
  if (values.startedAtMs !== undefined) {
    internals.startedAtMs = values.startedAtMs;
  }
}

function createActiveSession(
  deps: StreamingFetchDeps,
  options: {
    cardId: string;
    messageId?: string;
    text?: string;
    hasNote?: boolean;
    lastUpdateTime?: number;
    log?: (message: string) => void;
  },
): FeishuStreamingSession {
  const session = createStreamingSession(
    {} as never,
    { appId: options.cardId, appSecret: "secret" },
    options.log,
    deps,
  );
  const internals = session as unknown as {
    state: StreamingSessionState;
    lastUpdateTime: number;
  };
  internals.state = {
    cardId: options.cardId,
    messageId: options.messageId ?? options.cardId.replace(/^card/, "om"),
    sequence: 1,
    currentText: options.text ?? "",
    sentText: options.text ?? "",
    hasNote: options.hasNote ?? false,
  };
  internals.lastUpdateTime = options.lastUpdateTime ?? 0;
  return session;
}

function partialDelivery(content: string, details: Record<string, unknown> = {}) {
  return {
    code: "CHANNEL_PARTIAL_DELIVERY",
    deliveryResult: { visibleReplySent: true, content, ...details },
  };
}

function readSummary(body: string | undefined): string {
  return JSON.parse(JSON.parse(body ?? "{}").settings ?? "{}").config?.summary?.content ?? "";
}

describe("FeishuStreamingSession", () => {
  beforeEach(() => {
    vi.useRealTimers();
  });

  afterEach(async () => {
    vi.restoreAllMocks();
    vi.useRealTimers();
    while (serverStops.length > 0) {
      await serverStops.pop()?.();
    }
  });

  function mockActiveSession(
    options: Omit<Parameters<typeof createActiveSession>[1], "log">,
    failures: {
      updateIndexes?: ReadonlySet<number>;
      updateStatuses?: ReadonlyMap<number, number>;
      replaceStatuses?: ReadonlyMap<number, number>;
      bodyErrors?: Record<string, { code: number; msg: string }>;
      onSettings?: (session: FeishuStreamingSession) => void;
    } = {},
  ) {
    const updateBodies: string[] = [];
    const replaceBodies: string[] = [];
    const noteBodies: string[] = [];
    const settingsBodies: string[] = [];
    const log = vi.fn();
    const deps = createMemoryFetch((url, body) => {
      let status = 200;
      if (url.pathname.includes("/auth/")) {
        return jsonResponse(createStreamingTokenPayload());
      }
      if (url.pathname.includes("/elements/content/content")) {
        const updateIndex = updateBodies.length;
        updateBodies.push(body);
        if (failures.updateIndexes?.has(updateIndex)) {
          throw new Error(`content update ${updateIndex} failed`);
        }
        const failedStatus = failures.updateStatuses?.get(updateIndex);
        if (failedStatus !== undefined) {
          status = failedStatus;
        }
      } else if (url.pathname.includes("/elements/content")) {
        const replaceIndex = replaceBodies.length;
        replaceBodies.push(body);
        const failedStatus = failures.replaceStatuses?.get(replaceIndex);
        if (failedStatus !== undefined) {
          status = failedStatus;
        }
      } else if (url.pathname.includes("/elements/note/content")) {
        noteBodies.push(body);
      } else if (url.pathname.includes("/settings")) {
        settingsBodies.push(body);
        failures.onSettings?.(session);
      }
      const error = Object.entries(failures.bodyErrors ?? {}).find(([path]) =>
        url.pathname.endsWith(path),
      )?.[1];
      return jsonResponse(error ?? { code: 0, msg: "ok" }, status);
    });
    const session = createActiveSession(deps, { ...options, log });
    return {
      session,
      updateBodies,
      replaceBodies,
      noteBodies,
      settingsBodies,
      log,
    };
  }

  function mockFetches(
    updateBodies: string[],
    failedContentUpdateIndexes: ReadonlySet<number> = new Set<number>(),
    replaceBodies: string[] = [],
    failedContentUpdateStatuses: ReadonlyMap<number, number> = new Map<number, number>(),
    failedReplaceStatuses: ReadonlyMap<number, number> = new Map<number, number>(),
  ): StreamingFetchDeps {
    return createMemoryFetch((url, body) => {
      let status = 200;
      if (url.pathname.includes("/auth/")) {
        return jsonResponse(createStreamingTokenPayload());
      }
      if (url.pathname.includes("/elements/content/content")) {
        const updateIndex = updateBodies.length;
        updateBodies.push(body);
        if (failedContentUpdateIndexes.has(updateIndex)) {
          throw new Error(`content update ${updateIndex} failed`);
        }
        const failedStatus = failedContentUpdateStatuses.get(updateIndex);
        if (failedStatus !== undefined) {
          status = failedStatus;
        }
      } else if (url.pathname.includes("/elements/content")) {
        const replaceIndex = replaceBodies.length;
        replaceBodies.push(body);
        const failedStatus = failedReplaceStatuses.get(replaceIndex);
        if (failedStatus !== undefined) {
          status = failedStatus;
        }
      }
      return jsonResponse({ code: 0, msg: "ok" }, status);
    });
  }

  function mockAcceptedStreamingCard(params: {
    accountId: string;
    response?: { code: number; msg: string; data?: { message_id?: string } };
    rejectClose?: boolean;
    rejectClear?: boolean;
    tokenExpiry?: number;
  }) {
    const authTokens: string[] = [];
    const requests: Array<{ path: string; body: Record<string, unknown> }> = [];
    const deps = createMemoryFetch((url, body) => {
      if (url.pathname.includes("/auth/")) {
        const token = `token-${authTokens.length + 1}`;
        authTokens.push(token);
        return jsonResponse({
          ...createStreamingTokenPayload(),
          ...(params.tokenExpiry !== undefined
            ? { tenant_access_token: token, expire: params.tokenExpiry }
            : {}),
        });
      }
      if (url.pathname.endsWith("/cardkit/v1/cards")) {
        return jsonResponse({ code: 0, msg: "ok", data: { card_id: "card_accepted" } });
      }
      requests.push({ path: url.pathname, body: JSON.parse(body) as Record<string, unknown> });
      return jsonResponse(
        params.rejectClose && url.pathname.endsWith("/settings")
          ? { code: 91400, msg: "close rejected" }
          : params.rejectClear &&
              url.pathname.endsWith("/elements/content/content") &&
              (JSON.parse(body) as { content?: string }).content === ""
            ? { code: 19002, msg: "clear rejected" }
            : { code: 0, msg: "ok" },
      );
    });
    const response = params.response ?? { code: 0, msg: "ok", data: {} };
    const create = vi.fn(async () => response);
    const reply = vi.fn(async () => response);
    const remove = vi.fn(async () => ({ code: 0, msg: "ok" }));
    const client = {
      im: {
        message: params.tokenExpiry === undefined ? { create, reply, delete: remove } : { create },
      },
    } as unknown as ConstructorParameters<typeof FeishuStreamingSession>[0];
    const newSession = () =>
      createStreamingSession(
        client,
        { appId: params.accountId, appSecret: "test-secret" },
        undefined,
        deps,
      );
    return { session: newSession(), newSession, authTokens, requests, create, reply, remove };
  }

  it.each([
    {
      mode: "create",
      options: undefined,
      method: "create",
      data: expect.not.objectContaining({ root_id: expect.anything() }),
    },
    {
      mode: "root_create",
      options: { rootId: "root_1" },
      method: "create",
      data: expect.objectContaining({ root_id: "root_1" }),
    },
    {
      mode: "reply",
      options: { replyToMessageId: "inbound_1", replyInThread: true, rootId: "root_1" },
      method: "reply",
      data: expect.objectContaining({ reply_in_thread: true }),
    },
  ] as const)(
    "retries, updates and closes an accepted $mode card without its optional message receipt",
    async ({ mode, options, method, data }) => {
      vi.useFakeTimers();
      const { session, requests, create, reply } = mockAcceptedStreamingCard({
        accountId: `accepted-without-receipt-${mode}`,
      });

      const send = method === "reply" ? reply : create;
      send.mockRejectedValueOnce(
        Object.assign(new Error("socket hang up"), { code: "ECONNRESET" }),
      );
      const started = session.start("chat_1", "chat_id", options);
      const accepted = expect(started).resolves.toBeUndefined();
      await vi.runAllTimersAsync();
      await accepted;
      await session.update("The accepted answer");

      await expect(session.closeWithResult("The accepted answer")).resolves.toEqual({
        visibleReplySent: true,
        content: "The accepted answer",
      });
      expect(send).toHaveBeenCalledTimes(2);
      expect(send).toHaveBeenCalledWith(
        expect.objectContaining({
          data,
          ...(method === "reply" ? { path: { message_id: "inbound_1" } } : {}),
        }),
      );
      expect(send.mock.calls[1]).toEqual(send.mock.calls[0]);
      expect(method === "reply" ? create : reply).not.toHaveBeenCalled();
      expect(requests.map(({ path }) => path)).toEqual([
        "/open-apis/cardkit/v1/cards/card_accepted/elements/content/content",
        "/open-apis/cardkit/v1/cards/card_accepted/settings",
        // Patch 0006 v2: the process panel ships with the card and is removed
        // at close when the turn produced no log rows; patch 0006 v6 takes
        // the panel's hr divider along.
        "/open-apis/cardkit/v1/cards/card_accepted/elements/process_log",
        "/open-apis/cardkit/v1/cards/card_accepted/elements/process_log_divider",
      ]);
      expect(session.isActive()).toBe(false);
    },
  );

  it.each([undefined, "om_accepted"])(
    "discards an accepted preview with receipt %s",
    async (messageId) => {
      const { session, requests, remove } = mockAcceptedStreamingCard({
        accountId: `discard-${messageId ?? "without-receipt"}`,
        response: { code: 0, msg: "ok", data: { message_id: messageId } },
      });

      await session.start("chat_1");
      await session.update("Transient preview");
      await session.discard();

      if (messageId) {
        expect(remove).toHaveBeenCalledExactlyOnceWith({ path: { message_id: messageId } });
      } else {
        expect(remove).not.toHaveBeenCalled();
        // Content-level clear PUT (see closeWithResult): the clear is a second
        // content write, not an element-level replace.
        expect(requests[1]?.body).toMatchObject({ content: "" });
      }
      expect(requests.map(({ path }) => path)).toEqual([
        "/open-apis/cardkit/v1/cards/card_accepted/elements/content/content",
        ...(!messageId
          ? [
              "/open-apis/cardkit/v1/cards/card_accepted/elements/content/content",
              "/open-apis/cardkit/v1/cards/card_accepted/settings",
              // Patch 0006 v2: the process panel ships with the card and is
              // removed at close when the turn produced no log rows; patch
              // 0006 v6 takes the panel's hr divider along.
              "/open-apis/cardkit/v1/cards/card_accepted/elements/process_log",
              "/open-apis/cardkit/v1/cards/card_accepted/elements/process_log_divider",
            ]
          : []),
      ]);
      expect(session.isActive()).toBe(false);
    },
  );

  it.each([undefined, "om_accepted"])(
    "retains accepted content and receipt %s when preview removal fails",
    async (messageId) => {
      const { session, remove } = mockAcceptedStreamingCard({
        accountId: `failed-discard-${messageId ?? "without-receipt"}`,
        response: { code: 0, msg: "ok", data: { message_id: messageId } },
        rejectClear: true,
      });
      remove.mockResolvedValue({ code: 230001, msg: "delete rejected" });
      await session.start("chat_1");
      await session.update("Already visible answer");

      await expect(session.discard()).rejects.toMatchObject({
        code: "CHANNEL_PARTIAL_DELIVERY",
        deliveryResult: {
          visibleReplySent: true,
          content: "Already visible answer",
          finalTextAccepted: false,
        },
      });
      expect(remove).toHaveBeenCalledTimes(messageId ? 1 : 0);
      expect(session.isActive()).toBe(false);
    },
  );

  it("preserves accepted visible card content when receipt-free finalization fails", async () => {
    const { session } = mockAcceptedStreamingCard({
      accountId: "failed-close-without-receipt",
      rejectClose: true,
    });

    await session.start("chat_1");
    await session.update("Already visible answer");

    await expect(session.closeWithResult("Already visible answer")).rejects.toMatchObject({
      code: "CHANNEL_PARTIAL_DELIVERY",
      deliveryResult: {
        visibleReplySent: true,
        content: "Already visible answer",
      },
    });
  });

  it("still rejects provider-declined streaming card messages", async () => {
    const { session } = mockAcceptedStreamingCard({
      accountId: "declined-streaming-card",
      response: { code: 230099, msg: "message rejected" },
    });

    await expect(session.start("chat_1")).rejects.toThrow("Send card failed: message rejected");
    expect(session.isActive()).toBe(false);
  });

  it.each(["token", "create"])(
    "rejects oversized streaming %s JSON before buffering the full body",
    async (operation) => {
      let clientClosed: Promise<void> | undefined;
      const deps = await createStreamingFetch(({ url, res }) => {
        if (url.pathname.includes("/auth/") && operation === "create") {
          writeJson(res, createStreamingTokenPayload());
        } else if (url.pathname.includes("/auth/") || operation === "create") {
          clientClosed = writeOversizedJson(
            res,
            FEISHU_JSON_MAX_BYTES,
            '{"code":0,"msg":"ok","tenant_access_token":"token","padding":"',
          );
        } else {
          writeJson(res, { code: 0, msg: "ok", data: { card_id: "card_oversized_token" } });
        }
      });
      const session = createStreamingSession(
        (operation === "token"
          ? {}
          : { im: { message: { create: vi.fn() } } }) as unknown as ConstructorParameters<
          typeof FeishuStreamingSession
        >[0],
        { appId: `app_oversized_${operation}`, appSecret: "secret" },
        undefined,
        deps,
      );
      await expect(session.start("chat_id", "open_id")).rejects.toThrow(
        new RegExp(`feishu\\.streaming-card\\.${operation}: JSON response exceeds \\d+ bytes`),
      );
      await expect(clientClosed).resolves.toBeUndefined();
    },
  );

  it("aborts a stalled Feishu tenant-token request after the configured timeout", async () => {
    vi.useFakeTimers();
    let authRequestReceived = false;
    const deps = createMemoryFetch(async (url, _body, init) => {
      if (!url.pathname.includes("/auth/")) {
        return jsonResponse({ code: 0, msg: "ok", data: { card_id: "card_should_not_reach" } });
      }
      authRequestReceived = true;
      return await new Promise<Response>((_resolve, reject) => {
        const signal = init?.signal;
        if (!signal) {
          reject(new Error("missing guarded fetch signal"));
          return;
        }
        signal.addEventListener(
          "abort",
          () => {
            const reason = signal.reason;
            reject(
              reason instanceof Error ? reason : new Error("request aborted", { cause: reason }),
            );
          },
          { once: true },
        );
      });
    });

    const session = createStreamingSession(
      {} as never,
      {
        appId: "app_stalled_token",
        appSecret: "secret",
        httpTimeoutMs: 25,
      },
      undefined,
      deps,
    );

    const result = expect(session.start("chat_id", "open_id")).rejects.toSatisfy(
      (error: unknown) => {
        expect(error).toBeInstanceOf(Error);
        const message = (error as Error).message;
        expect(message).toMatch(/timed out/i);
        return true;
      },
    );
    await vi.advanceTimersByTimeAsync(26);
    await result;
    expect(authRequestReceived).toBe(true);
  });

  it.each([
    {
      name: "latest throttled snapshot",
      cardId: "card_1",
      time: 1_000,
      previous: "visible",
      drafts: ["draft one", "draft two"],
      delayed: true,
    },
    {
      name: "natural boundary immediately",
      cardId: "card_2",
      time: 2_000,
      previous: "hello",
      drafts: ["hello!"],
      delayed: false,
    },
  ])("flushes $name", async ({ cardId, time, previous, drafts, delayed }) => {
    vi.useFakeTimers();
    vi.setSystemTime(time);
    const { session, updateBodies } = mockActiveSession({
      cardId,
      text: previous,
      lastUpdateTime: time,
    });
    for (const draft of drafts) {
      await session.update(draft);
    }
    if (delayed) {
      expect(updateBodies).toHaveLength(0);
      await vi.advanceTimersByTimeAsync(160);
    }
    expect(updateBodies).toHaveLength(1);
    expect(JSON.parse(updateBodies[0] ?? "{}")).toEqual({
      content: drafts.at(-1),
      sequence: 2,
      uuid: `s_${cardId}_2`,
    });
  });

  it("retries the same throttled snapshot after a CardKit body error", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(1_500);
    const bodyErrors: NonNullable<Parameters<typeof mockActiveSession>[1]>["bodyErrors"] = {
      "/elements/content/content": { code: 19_001, msg: "sequence rejected" },
    };
    const { session, updateBodies, log } = mockActiveSession(
      {
        cardId: "card_rejected_flush",
        text: "hello",
        lastUpdateTime: 1_500,
      },
      { bodyErrors },
    );

    await session.update("hello small");
    await vi.advanceTimersByTimeAsync(160);
    delete bodyErrors["/elements/content/content"];
    await session.update("hello small");
    await vi.advanceTimersByTimeAsync(160);

    expect(log).toHaveBeenCalledWith(
      "Update failed: Error: Update card content failed: sequence rejected (code=19001)",
    );
    expect(updateBodies).toHaveLength(2);
    expect(updateBodies.map((body) => JSON.parse(body).content)).toEqual([
      "hello small",
      "hello small",
    ]);
  });

  it("observes a rejected write as unaccepted and keeps the text retryable", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(1_500);
    const updateBodies: string[] = [];
    const deps = createMemoryFetch((url, body) => {
      if (url.pathname.includes("/auth/")) {
        return jsonResponse(createStreamingTokenPayload());
      }
      if (url.pathname.includes("/elements/content/content")) {
        updateBodies.push(body);
        return jsonResponse(
          updateBodies.length === 1
            ? { code: 19_001, msg: "sequence rejected" }
            : { code: 0, msg: "ok" },
        );
      }
      return jsonResponse({ code: 0, msg: "ok" });
    });
    const session = new FeishuStreamingSession(
      {} as never,
      { appId: "app_confirmed_reject", appSecret: "secret" },
      vi.fn(),
      deps,
    );
    setStreamingSessionInternals(session, {
      state: {
        cardId: "card_confirmed_reject",
        messageId: "om_confirmed_reject",
        sequence: 1,
        currentText: "seed",
        sentText: "seed",
        hasNote: false,
      },
      lastUpdateTime: 1_500,
    });

    // Outside the throttle window so the write is attempted at once.
    // Production registers the observer before the write: an immediate
    // rejected attempt settles it inside update() with no later cycle.
    vi.setSystemTime(2_000);
    const observed = session.registerContentObserver("draft A");
    const write = session.update("draft A");
    await vi.advanceTimersByTimeAsync(0);
    await write;
    await expect(observed).resolves.toBe(false);
    expect(updateBodies).toHaveLength(1);

    // The caller-driven retry of the identical text is what proves the
    // rejection was not cached as rendered.
    const retryObserved = session.registerContentObserver("draft A");
    const retryWrite = session.update("draft A");
    await vi.advanceTimersByTimeAsync(200);
    await retryWrite;
    await expect(retryObserved).resolves.toBe(true);
    expect(updateBodies.map((body) => JSON.parse(body).content)).toEqual(["draft A", "draft A"]);
  });

  it("resolves observed acceptance true once the throttled flush lands", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(1_000);
    const updateBodies: string[] = [];
    const deps = mockFetches(updateBodies);
    const session = new FeishuStreamingSession(
      {} as never,
      { appId: "app_confirmed_throttle", appSecret: "secret" },
      undefined,
      deps,
    );
    setStreamingSessionInternals(session, {
      state: {
        cardId: "card_confirmed_throttle",
        messageId: "om_confirmed_throttle",
        sequence: 1,
        currentText: "seed",
        sentText: "seed",
        hasNote: false,
      },
      lastUpdateTime: 1_000,
    });

    const observed = session.registerContentObserver("throttled draft");
    const write = session.update("throttled draft");
    await vi.advanceTimersByTimeAsync(200);
    await write;
    await expect(observed).resolves.toBe(true);
    expect(updateBodies.map((body) => JSON.parse(body).content)).toEqual(["throttled draft"]);
  });

  it("resolves a pending acceptance observation as unacknowledged after close", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(1_000);
    const updateBodies: string[] = [];
    const deps = mockFetches(updateBodies);
    const session = new FeishuStreamingSession(
      {} as never,
      { appId: "app_confirmed_close", appSecret: "secret" },
      undefined,
      deps,
    );
    setStreamingSessionInternals(session, {
      state: {
        cardId: "card_confirmed_close",
        messageId: "om_confirmed_close",
        sequence: 1,
        currentText: "seed",
        sentText: "seed",
        hasNote: false,
      },
      lastUpdateTime: 1_000,
    });

    const observed = session.registerContentObserver("never lands");
    const write = session.update("never lands");
    await session.closeWithResult("final answer");
    await write;
    await expect(observed).resolves.toBe(false);
  });

  it("coalesces a snapshot burst into one write and confirms each observer", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(1_000);
    const updateBodies: string[] = [];
    const deps = mockFetches(updateBodies);
    const session = new FeishuStreamingSession(
      {} as never,
      { appId: "app_observed_burst", appSecret: "secret" },
      undefined,
      deps,
    );
    setStreamingSessionInternals(session, {
      state: {
        cardId: "card_observed_burst",
        messageId: "om_observed_burst",
        sequence: 1,
        currentText: "seed",
        sentText: "seed",
        hasNote: false,
      },
      lastUpdateTime: 1_000,
    });

    // Rapid snapshots all land inside one throttle window; only the latest
    // reaches the card, while every observer still learns its own outcome.
    const first = session.registerContentObserver("snapshot one");
    const w1 = session.update("snapshot one");
    const second = session.registerContentObserver("snapshot two");
    const w2 = session.update("snapshot two");
    const third = session.registerContentObserver("snapshot three");
    const w3 = session.update("snapshot three");
    await vi.advanceTimersByTimeAsync(200);
    await Promise.all([w1, w2, w3]);
    await expect(third).resolves.toBe(true);
    await expect(second).resolves.toBe(false);
    await expect(first).resolves.toBe(false);
    expect(updateBodies).toHaveLength(1);
    expect(JSON.parse(updateBodies[0] ?? "{}").content).toBe("snapshot three");
  });

  it("pushes natural-boundary updates immediately inside the throttle window", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(2_000);
    const updateBodies: string[] = [];
    const deps = mockFetches(updateBodies);

    const session = createActiveSession(deps, {
      cardId: "card_2",
      messageId: "om_2",
      text: "hello",
      lastUpdateTime: 2_000,
    });

    await session.update("hello!");

    expect(updateBodies).toHaveLength(1);
    expect(JSON.parse(updateBodies[0] ?? "{}")).toEqual({
      content: "hello!",
      sequence: 2,
      uuid: "s_card_2_2",
    });
  });

  it("closes with a throttled divergent latest snapshot without merging it", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(2_750);
    const previous = "> Thinking one\n\n---\n\nanswer";
    const next = "> Thinking two\n\n---\n\nanswer more";
    const { session, updateBodies, replaceBodies } = mockActiveSession({
      cardId: "card_pending_reasoning_close",
      text: previous,
      lastUpdateTime: 2_750,
    });

    await session.update(next);
    expect(updateBodies).toHaveLength(0);
    expect(replaceBodies).toHaveLength(0);

    await session.closeWithResult();

    expect(updateBodies).toHaveLength(1);
    expect(replaceBodies).toHaveLength(0);
    expect(JSON.parse(updateBodies[0] ?? "{}")).toMatchObject({ content: next });
  });

  it("retains prior visible content when CardKit rejects a divergent close replacement", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(2_900);
    const previous = "> Thinking one\n\n---\n\nanswer";
    const next = "> Thinking two\n\n---\n\nanswer more";
    let sentTextWhenSettingsClosed: string | undefined;
    const { session, updateBodies, settingsBodies, log } = mockActiveSession(
      { cardId: "card_rejected_pending_reasoning_close", text: previous, lastUpdateTime: 2_900 },
      {
        bodyErrors: { "/elements/content/content": { code: 19_002, msg: "replacement rejected" } },
        onSettings: (active) => {
          sentTextWhenSettingsClosed = (active as unknown as { state: StreamingSessionState }).state
            .sentText;
        },
      },
    );

    await session.update(next);
    await expect(session.closeWithResult()).rejects.toMatchObject({
      code: "CHANNEL_PARTIAL_DELIVERY",
      deliveryResult: { visibleReplySent: true, content: previous, finalTextAccepted: false },
    });

    expect(updateBodies).toHaveLength(1);
    expect(settingsBodies).toHaveLength(1);
    expect(sentTextWhenSettingsClosed).toBe(previous);
    expect(readSummary(settingsBodies[0])).toBe(previous.replaceAll("\n", " ").trim());
    expect(readSummary(settingsBodies[0])).not.toContain("Thinking two");
    expect(log).toHaveBeenCalledWith(
      "Final update failed: Error: Update card content failed: replacement rejected (code=19002)",
    );
  });

  it("retains the visible reply and closes the card when refresh and note token lookup fail", async () => {
    let exchanges = 0;
    const writes: string[] = [];
    const deps = await createStreamingFetch(({ url, res }) => {
      if (url.pathname.includes("/auth/")) {
        exchanges++;
        if (exchanges === 2 || exchanges === 3) {
          writeJson(res, { code: 1, msg: "temporarily unavailable" });
        } else {
          writeJson(res, { code: 0, tenant_access_token: "card-fixture", expire: 7200 });
        }
        return;
      }
      writes.push(url.pathname);
      writeJson(res, { code: url.pathname.endsWith("/settings") ? 0 : 99991663 });
    });
    const session = createActiveSession(deps, {
      cardId: "card_note_refresh",
      text: "visible answer",
      hasNote: true,
    });
    await expect(session.closeWithResult("replacement", { note: "final" })).rejects.toMatchObject(
      partialDelivery("visible answer", {
        messageIds: ["om_note_refresh"],
        finalTextAccepted: false,
      }),
    );
    expect(writes).toEqual([
      "/open-apis/cardkit/v1/cards/card_note_refresh/elements/content/content",
      "/open-apis/cardkit/v1/cards/card_note_refresh/settings",
      "/open-apis/cardkit/v1/cards/card_note_refresh/elements/process_log",
      "/open-apis/cardkit/v1/cards/card_note_refresh/elements/process_log",
    ]);
  });

  it("logs CardKit body errors for note updates and streaming close settings", async () => {
    const { session, noteBodies, settingsBodies, log } = mockActiveSession(
      {
        cardId: "card_rejected_note_and_close",
        text: "visible answer",
        hasNote: true,
      },
      {
        bodyErrors: {
          "/elements/note/content": { code: 19_003, msg: "note rejected" },
          "/settings": { code: 19_004, msg: "settings rejected" },
        },
      },
    );

    const error = await session
      .closeWithResult(undefined, { note: "model note" })
      .catch((caught: unknown) => caught);

    expect(error).toBeInstanceOf(Error);
    expect(error).toMatchObject({
      code: "CHANNEL_PARTIAL_DELIVERY",
      deliveryResult: { visibleReplySent: true, content: "visible answer" },
    });

    expect(noteBodies).toHaveLength(1);
    expect(settingsBodies).toHaveLength(1);
    expect(log).toHaveBeenCalledWith(
      "Note update failed: Error: Update card note failed: note rejected (code=19003)",
    );
    expect(log).toHaveBeenCalledWith(
      "Close failed: Error: Close streaming card failed: settings rejected (code=19004)",
    );
  });

  it.each(["network", "http"])(
    "retries cumulative content after a %s update failure",
    async (kind) => {
      vi.useFakeTimers();
      vi.setSystemTime(3_000);
      const { session, updateBodies } = mockActiveSession(
        { cardId: `card_${kind}`, text: "hello", lastUpdateTime: 2_000 },
        kind === "network"
          ? { updateIndexes: new Set([0]) }
          : { updateStatuses: new Map([[0, 429]]) },
      );

      await session.update("hello world");
      await session.update("hello world!");

      expect(updateBodies.map((body) => JSON.parse(body))).toEqual([
        { content: "hello world", sequence: 2, uuid: `s_card_${kind}_2` },
        { content: "hello world!", sequence: 3, uuid: `s_card_${kind}_3` },
      ]);
    },
  );

  it("drops a surrogate pair whole when truncating the closeout summary", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(4_200);
    const finalText = `${"a".repeat(46)}\u{1F600}${"b".repeat(20)}`;
    const settingsBodies: string[] = [];
    const deps = await createStreamingFetch(({ url, body, res }) => {
      if (url.pathname.includes("/auth/")) {
        writeJson(res, createStreamingTokenPayload());
        return;
      }
      if (url.pathname.includes("/settings")) {
        settingsBodies.push(body);
      }
      writeJson(res, { code: 0, msg: "ok" });
    });

    const session = createActiveSession(deps, {
      cardId: "card_surrogate",
      lastUpdateTime: 3_000,
    });

    await session.closeWithResult(finalText);

    expect(settingsBodies).toHaveLength(1);
    const summary = readSummary(settingsBodies[0]);
    expect(summary).toBe(`${"a".repeat(46)}...`);
  });

  it.each([
    { mode: "replace", text: "working\n\nfinal answer", finalText: "final answer" },
    { mode: "update", text: "working", finalText: "working\n\nfinal answer" },
    { mode: "empty", text: "", finalText: "final answer" },
  ])(
    "reports rejected final writes correctly for $mode content",
    async ({ mode, text, finalText }) => {
      vi.useFakeTimers();
      vi.setSystemTime(mode === "replace" ? 4_500 : mode === "update" ? 4_600 : 4_800);
      const replace = mode === "replace";
      const { session, updateBodies, replaceBodies, log } = mockActiveSession(
        {
          cardId: `card_failed_${mode}`,
          text,
          lastUpdateTime: 3_000,
        },
        { updateStatuses: new Map([[0, 500]]) },
      );
      const error = await session.closeWithResult(finalText).catch((caught: unknown) => caught);
      // All three modes flow through the content-level final write (patch 0006
      // v6 retired the element-level replace path). A rejected write escalates
      // to the partial delivery contract when prior content is visible, and to
      // the bare cause when the card never showed anything.
      if (text) {
        expect(error).toMatchObject({
          code: "CHANNEL_PARTIAL_DELIVERY",
          deliveryResult: {
            visibleReplySent: true,
            finalTextAccepted: false,
          },
        });
      } else {
        expect(error).toBeInstanceOf(Error);
        expect(error).toMatchObject({ message: "Update card content failed with HTTP 500" });
      }
      expect(updateBodies).toHaveLength(1);
      expect(replaceBodies).toHaveLength(0);
      expect(log).toHaveBeenCalledWith(
        "Final update failed: Error: Update card content failed with HTTP 500",
      );
    },
  );

  it("bounds streaming token cache lifetime when token expiry overflows", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-05-29T12:00:00.000Z"));
    const { authTokens, newSession } = mockAcceptedStreamingCard({
      accountId: "app_unsafe_token_expiry",
      tokenExpiry: Number.MAX_SAFE_INTEGER,
      response: { code: 0, msg: "ok", data: { message_id: "om_1" } },
    });

    await newSession().start("chat_id", "open_id");
    expect(authTokens).toEqual(["token-1"]);

    vi.setSystemTime(Date.now() + 7200 * 1000 - 60_000 + 1);
    await newSession().start("chat_id", "open_id");

    expect(authTokens).toEqual(["token-1", "token-2"]);
  });
  it("recovers one rejected bearer on each CardKit lifecycle operation without changing its body", async () => {
    let exchanges = 0;
    const calls = new Map<string, Array<{ bearer?: string; body: string }>>();
    const deps = await createStreamingFetch(({ url, req, res, body }) => {
      if (url.pathname.includes("/auth/")) {
        writeJson(res, { code: 0, tenant_access_token: `card-token-${++exchanges}`, expire: 7200 });
        return;
      }
      const key = url.pathname.split("/cards")[1];
      if (key === undefined) {
        throw new Error(`Unexpected CardKit fixture route: ${url.pathname}`);
      }
      const attempts = calls.get(key) ?? [];
      calls.set(key, attempts);
      attempts.push({ bearer: req.headers.authorization, body });
      writeJson(
        res,
        attempts.length === 1
          ? { code: 99991663, msg: "invalid token" }
          : { code: 0, data: { card_id: "card_fixture" } },
        attempts.length === 1 ? 400 : 200,
      );
    });
    const create = vi.fn(async () => ({ code: 0, data: { message_id: "om_fixture" } }));
    const session = createStreamingSession(
      { im: { message: { create } } } as never,
      { appId: "cli_card_recovery", appSecret: "fixture" },
      undefined,
      deps,
    );
    await session.start("oc_fixture", "chat_id", { note: "note" });
    await session.update("first");
    await expect(session.closeWithResult("replacement", { note: "final" })).resolves.toMatchObject({
      visibleReplySent: true,
      content: "replacement",
    });
    expect([...calls.keys()]).toEqual([
      "",
      "/card_fixture/elements/content/content",
      "/card_fixture/elements/note/content",
      "/card_fixture/settings",
      "/card_fixture/elements/process_log",
      "/card_fixture/elements/process_log_divider",
    ]);
    let index = 1;
    for (const attempts of calls.values()) {
      // Every CardKit lifecycle operation recovers exactly one rejected bearer
      // with a byte-identical retry body. The content route then carries the
      // close-path final write on the recovered token (finals always flow
      // through the content-level form), and the terminal panel fold adds one
      // recovery per cleanup route.
      expect(attempts[0]?.bearer).toBe(`Bearer card-token-${index}`);
      expect(attempts[1]?.bearer).toBe(`Bearer card-token-${++index}`);
      expect(attempts[1]?.body).toBe(attempts[0]?.body);
      for (const attempt of attempts.slice(2)) {
        expect(attempt.bearer).toBe(`Bearer card-token-${index}`);
      }
    }
    expect(exchanges).toBe(7);
    expect(create).toHaveBeenCalledTimes(1);
  });
  it("shares a CardKit refresh across sessions but not accounts or late stale responses", async () => {
    const arrived = createDeferred();
    const releaseLate = createDeferred();
    const bothReady = createDeferred();
    const exchanges: string[] = [];
    const bearers: string[] = [];
    let staleCreates = 0;
    const deps = await createStreamingFetch(async ({ url, req, res, body }) => {
      if (url.pathname.includes("/auth/")) {
        const account =
          JSON.parse(body).app_secret === "secondary-fixture" ? "secondary" : "primary";
        exchanges.push(account);
        writeJson(res, {
          code: 0,
          tenant_access_token: `${account}-${exchanges.length}`,
          expire: 7200,
        });
        return;
      }
      const bearer = req.headers.authorization ?? "";
      bearers.push(bearer);
      if (bearer === "Bearer primary-1" && bearers.length > 1) {
        if (++staleCreates === 1) {
          arrived.resolve();
          await releaseLate.promise;
        } else {
          if (staleCreates === 3) {
            bothReady.resolve();
          }
          await bothReady.promise;
        }
        writeJson(res, { code: 99991663, msg: "invalid" });
        return;
      }
      writeJson(res, { code: 0, data: { card_id: "card_fixture" } });
    });
    const client = () => ({
      im: { message: { create: async () => ({ code: 0, data: { message_id: "om_fixture" } }) } },
    });
    const first = client();
    const other = client();
    const start = (account = first) =>
      createStreamingSession(
        account as never,
        {
          appId: "cli_shared",
          appSecret: account === first ? "primary-fixture" : "secondary-fixture",
        },
        undefined,
        deps,
      ).start("oc_fixture");
    await start();
    await start(other);
    const late = start();
    try {
      await arrived.promise;
      await Promise.all([start(), start()]);
    } finally {
      releaseLate.resolve();
      bothReady.resolve();
      await late;
    }
    await start(other);
    expect(exchanges).toEqual(["primary", "secondary", "primary"]);
    expect(bearers.filter((bearer) => bearer === "Bearer primary-3")).toHaveLength(3);
    expect(bearers.filter((bearer) => bearer === "Bearer secondary-2")).toHaveLength(2);
  });
  it("stops a CardKit replay when its sender is retired during refresh", async () => {
    const controller = new AbortController();
    let exchanges = 0;
    let creates = 0;
    const deps = await createStreamingFetch(({ url, res }) => {
      if (url.pathname.includes("/auth/")) {
        if (++exchanges === 2) {
          controller.abort();
        }
        writeJson(res, { code: 0, tenant_access_token: `card-${exchanges}`, expire: 7200 });
      } else {
        creates++;
        writeJson(res, { code: 99991663 }, 400);
      }
    });
    const session = createStreamingSession(
      {} as never,
      { appId: "cli_cancel_card", appSecret: "fixture" },
      undefined,
      deps,
    );
    await expect(
      withFeishuSendContext({ signal: controller.signal }, () => session.start("oc_fixture")),
    ).rejects.toThrow(/retired/);
    expect(exchanges).toBe(2);
    expect(creates).toBe(1);
  });
  it("reopens a timed-out streaming window on the same card and retries the write", async () => {
    const requests: string[] = [];
    let streaming = false;
    const deps = createMemoryFetch((url, body) => {
      if (url.pathname.includes("/auth/")) {
        return jsonResponse(createStreamingTokenPayload());
      }
      const { sequence, settings, content } = JSON.parse(body);
      const mode = settings && JSON.parse(settings).config.streaming_mode;
      requests.push(`${sequence} ${settings ? `streaming_mode=${mode}` : content}`);
      if (settings) {
        streaming = mode;
      } else if (!streaming) {
        return jsonResponse({ code: 200_850, msg: "card streaming timeout" }, 400);
      }
      return jsonResponse({ code: 0, msg: "ok" });
    });
    const session = createActiveSession(deps, { cardId: "card_window", text: "part one" });

    await session.update("part one\npart two\n");

    expect(requests).toEqual([
      "2 part one\npart two\n",
      "3 streaming_mode=false",
      "4 streaming_mode=true",
      "5 part one\npart two\n",
    ]);
  });

  it("reopens the streaming window for a process log append on a closed card", async () => {
    const requests: string[] = [];
    let streaming = false;
    const deps = createMemoryFetch((url, body) => {
      if (url.pathname.includes("/auth/")) {
        return jsonResponse(createStreamingTokenPayload());
      }
      const { sequence, settings, content } = JSON.parse(body);
      const mode = settings && JSON.parse(settings).config.streaming_mode;
      requests.push(`${sequence} ${settings ? `streaming_mode=${mode}` : content}`);
      if (settings) {
        streaming = mode;
      } else if (!streaming) {
        return jsonResponse({ code: 200_850, msg: "card streaming timeout" }, 400);
      }
      return jsonResponse({ code: 0, msg: "ok" });
    });
    const session = createActiveSession(deps, { cardId: "card_window" });

    session.appendProcessLog("tool one", 1);
    await vi.waitFor(() => {
      expect(requests).toEqual([
        "2 tool one",
        "3 streaming_mode=false",
        "4 streaming_mode=true",
        "5 tool one",
      ]);
    });

    // The accepted write advanced Sent; a healthy window takes the next
    // append straight through with no second reopen (no settings rows).
    session.appendProcessLog("tool one\ntool two", 2);
    await vi.waitFor(() => {
      expect(requests).toEqual([
        "2 tool one",
        "3 streaming_mode=false",
        "4 streaming_mode=true",
        "5 tool one",
        "6 tool one\ntool two",
      ]);
    });
  });
});

/* oxlint-disable max-lines -- TODO: split this grandfathered oversized file. */
