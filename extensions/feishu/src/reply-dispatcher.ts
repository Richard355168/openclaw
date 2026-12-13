import { formatReasoningMessage, resolveHumanDelayConfig } from "openclaw/plugin-sdk/agent-runtime";
import { logTypingFailure } from "openclaw/plugin-sdk/channel-feedback";
import {
  isChannelPartialDeliveryError,
  type ChannelInboundTurnPlan,
} from "openclaw/plugin-sdk/channel-inbound";
import {
  createChannelMessageReplyPipeline,
  createChannelProgressDraftCompositor,
  resolveChannelPreviewStreamMode,
  resolveChannelStreamingBlockEnabled,
  type AgentPlanStep,
} from "openclaw/plugin-sdk/channel-outbound";
import { toStringifiedError as toFeishuError } from "openclaw/plugin-sdk/error-runtime";
import { createDeferred } from "openclaw/plugin-sdk/extension-shared";
import { resolveOutboundMediaAccessForConfig } from "openclaw/plugin-sdk/outbound-media";
import { getGlobalHookRunner } from "openclaw/plugin-sdk/plugin-runtime";
import {
  getReplyPayloadTtsSupplement,
  resolveSendableOutboundReplyParts,
  resolveTextChunksWithFallback,
  sendMediaWithLeadingCaption,
} from "openclaw/plugin-sdk/reply-payload";
import type { GetReplyOptions } from "openclaw/plugin-sdk/reply-runtime";
import { stripReasoningTagsFromText } from "openclaw/plugin-sdk/text-chunking";
import { stripInlineDirectiveTagsForDelivery } from "openclaw/plugin-sdk/text-chunking";
import type { ClawdbotConfig, OutboundIdentity, ReplyPayload, RuntimeEnv } from "../runtime-api.js";
import { resolveFeishuRuntimeAccount } from "./accounts.js";
import { resolveConfiguredHttpTimeoutMs } from "./client-timeout.js";
import { createFeishuClient } from "./client.js";
import { resolveCardHeader, resolveCardNote } from "./identity-header.js";
import {
  chunkFeishuPostMarkdown,
  materializeFeishuPostMarkdownSoftBreaks,
  shouldUseFeishuCard,
} from "./markdown.js";
import { buildFeishuMediaFallbackText } from "./media-fallback.js";
import { sendMediaFeishu, shouldSuppressFeishuTextForVoiceMedia } from "./media.js";
import type { MentionTarget } from "./mention-target.types.js";
import {
  consumeFeishuPresentationFallbackMarker,
  renderFeishuReplyPayload,
  withinCardTableLimit,
} from "./presentation-card.js";
import { createProcessLogBuilder } from "./progress-display-text.js";
import { buildFeishuCompactionProgressLine } from "./progress-draft.js";
import {
  createFeishuPartialReplyDeliveryError,
  createFeishuReplyDeliveryResult,
  mergeFeishuReplyDeliveryResults,
  noVisibleFeishuReplyDelivery,
  type FeishuReplyDeliveryResult,
  type FeishuReplyDeliveryResultWithFinalization,
  type FeishuReplyDeliverySource,
} from "./reply-delivery-result.js";
import {
  activeFeishuReplySenders,
  streamingStartBackoffUntilByAccount,
  type FeishuActiveReplySender,
} from "./reply-dispatcher-state.js";
import { getFeishuRuntime } from "./runtime.js";
import {
  chunkFeishuCardMarkdown,
  sendCardFeishu,
  sendMessageFeishu,
  sendStructuredCardFeishu,
} from "./send.js";
import { FeishuStreamingFinalizationError, FeishuStreamingSession } from "./streaming-card.js";
import { normalizeFeishuTarget, resolveReceiveIdType } from "./targets.js";
import { addTypingIndicator, removeTypingIndicator, type TypingIndicatorState } from "./typing.js";

function mergeStreamingFinalText(
  previousText: string,
  nextText: string,
  appendError: boolean,
): string {
  if (!appendError || !previousText) {
    return nextText;
  }
  if (nextText.startsWith(previousText)) {
    return nextText;
  }
  if (previousText.endsWith(`\n\n${nextText}`)) {
    return previousText;
  }
  return `${previousText}\n\n${nextText}`;
}

/**
 * Strip the frozen narration prefix (patch 0006 v3): narration prose lives on
 * in the process-log panel, so finalized/standalone deliveries carry only the
 * committed answer. Falls back to the input when the base is empty, is not a
 * real prefix, or nothing follows it (narration-only turns keep their only
 * visible content instead of regressing to an empty reply).
 */
function stripNarrationPrefix(value: string, narrationBase: string): string {
  return narrationBase && value.startsWith(narrationBase) && value.length > narrationBase.length
    ? value.slice(narrationBase.length)
    : value;
}

/** Maximum age (ms) for a message to receive a typing indicator reaction.
 * Messages older than this are likely replays after context compaction. */
const TYPING_INDICATOR_MAX_AGE_MS = 2 * 60_000;
const MS_EPOCH_MIN = 1_000_000_000_000;
const STREAMING_START_FAILURE_BACKOFF_MS = 60_000;
const NO_VISIBLE_REPLY_FALLBACK_TEXT =
  "⚠️ This reply completed without visible content. The turn may have been interrupted; please retry or ask me to recover from recent context.";

function isStreamingStartBackedOff(accountId: string): boolean {
  const backoffUntil = streamingStartBackoffUntilByAccount.get(accountId);
  if (backoffUntil === undefined) {
    return false;
  }
  if (backoffUntil <= performance.now()) {
    streamingStartBackoffUntilByAccount.delete(accountId);
    return false;
  }
  return true;
}

function normalizeEpochMs(timestamp: number | undefined): number | undefined {
  if (!Number.isFinite(timestamp) || timestamp === undefined || timestamp <= 0) {
    return undefined;
  }
  // Defensive normalization: some payloads use seconds, others milliseconds.
  // Values below 1e12 are treated as epoch-seconds.
  return timestamp < MS_EPOCH_MIN ? timestamp * 1000 : timestamp;
}

type CreateFeishuReplyDispatcherParams = {
  cfg: ClawdbotConfig;
  agentId: string;
  runtime: RuntimeEnv;
  chatId: string;
  sendTarget: string;
  sourceTarget?: string;
  allowReasoningPreview?: boolean;
  replyToMessageId?: string;
  typingTargetMessageId?: string;
  /** When true, omit reply metadata from visible messages while keeping typing on its target. */
  skipReplyToInMessages?: boolean;
  replyInThread?: boolean;
  /** True when inbound message is already inside a thread/topic context */
  threadReply?: boolean;
  rootId?: string;
  accountId?: string;
  identity?: OutboundIdentity;
  mentionTargets?: MentionTarget[];
  /** Mentions required on every mention-capable text/card reply, used for bot-authored ingress. */
  requiredMentionTargets?: MentionTarget[];
  /** Epoch ms when the inbound message was created. Used to suppress typing
   *  indicators on old/replayed messages after context compaction. */
  messageCreateTimeMs?: number;
  sessionKey?: string;
};

export function createFeishuReplyDispatcher(params: CreateFeishuReplyDispatcherParams) {
  const core = getFeishuRuntime();
  const {
    cfg,
    agentId,
    chatId,
    sendTarget,
    replyToMessageId,
    typingTargetMessageId: explicitTypingTargetMessageId,
    skipReplyToInMessages,
    replyInThread,
    threadReply,
    rootId,
    accountId,
    identity,
    mentionTargets,
    requiredMentionTargets,
  } = params;
  const sendReplyToMessageId = skipReplyToInMessages ? undefined : replyToMessageId;
  const typingTargetMessageId = explicitTypingTargetMessageId?.trim() || replyToMessageId;
  const threadReplyMode = threadReply === true;
  const effectiveReplyInThread = threadReplyMode ? true : replyInThread;
  const allowTopLevelReplyFallback =
    threadReplyMode &&
    rootId !== undefined &&
    sendReplyToMessageId !== undefined &&
    sendReplyToMessageId !== rootId;
  const replyTarget = {
    cfg,
    to: sendTarget,
    replyToMessageId: sendReplyToMessageId,
    replyInThread: effectiveReplyInThread,
    allowTopLevelReplyFallback,
    accountId,
  };
  const account = resolveFeishuRuntimeAccount({ cfg, accountId });
  let typingState: TypingIndicatorState | null = null;
  // Reply text and card attribution share the same selected-model context.
  const { typingCallbacks, responsePrefix, responsePrefixContextProvider, onModelSelected } =
    createChannelMessageReplyPipeline({
      cfg,
      agentId,
      channel: "feishu",
      accountId,
      typing: {
        start: async () => {
          if (!account.config.typingIndicator) {
            return;
          }
          if (!typingTargetMessageId) {
            return;
          }
          // Skip typing indicator for old messages — likely replays after context
          // compaction that would flood users with stale notifications.
          const messageCreateTimeMs = normalizeEpochMs(params.messageCreateTimeMs);
          if (
            messageCreateTimeMs !== undefined &&
            Date.now() - messageCreateTimeMs > TYPING_INDICATOR_MAX_AGE_MS
          ) {
            return;
          }
          // Feishu reactions persist until explicitly removed, so skip keepalive
          // re-adds when a reaction already exists. Re-adding the same emoji
          // triggers a new push notification for every call.
          if (typingState?.reactionId) {
            return;
          }
          typingState = await addTypingIndicator({
            cfg,
            messageId: typingTargetMessageId,
            accountId,
            runtime: params.runtime,
          });
        },
        stop: async () => {
          if (!typingState) {
            return;
          }
          await removeTypingIndicator({
            cfg,
            state: typingState,
            accountId,
            runtime: params.runtime,
          });
          typingState = null;
        },
        onStartError: (err) =>
          logTypingFailure({
            log: (message) => params.runtime.log(message),
            channel: "feishu",
            action: "start",
            error: err,
          }),
        onStopError: (err) =>
          logTypingFailure({
            log: (message) => params.runtime.log(message),
            channel: "feishu",
            action: "stop",
            error: err,
          }),
      },
    });

  const textChunkLimit = core.channel.text.resolveTextChunkLimit(cfg, "feishu", accountId, {
    fallbackLimit: 4000,
  });
  const chunkMode = core.channel.text.resolveChunkMode(cfg, "feishu", accountId);
  const tableMode = core.channel.text.resolveMarkdownTableMode({ cfg, channel: "feishu" });
  const renderMode = account.config?.renderMode ?? "auto";
  const streamMode = resolveChannelPreviewStreamMode(account.config, "partial");
  // Streaming cards cannot attach native mention recipients. Bot-authored ingress
  // therefore uses normal cards/posts so every emitted unit reaches the peer bot.
  const streamingEnabled =
    !requiredMentionTargets?.length && streamMode !== "off" && renderMode !== "raw";
  const hookRunner = getGlobalHookRunner();
  const modifyingHooksRegistered =
    (hookRunner?.hasHooks("reply_payload_sending") ?? false) ||
    (hookRunner?.hasHooks("message_sending") ?? false);
  // A preview exists before modifying hooks accept the logical payload, so suppress all eager
  // CardKit activity whenever either hook could rewrite or cancel the eventual send.
  const previewStreamingEnabled = streamingEnabled && !modifyingHooksRegistered;
  // Match the Telegram dispatch path (bot-message-dispatch-draft.ts): pass the
  // streaming policy so an unset channels.feishu.streaming.block follows the
  // agent-level blockStreamingDefault instead of being hard-disabled, while an
  // explicit channel choice still wins. Blocks then cover replies where no
  // preview card can render (mention-required groups, raw render mode,
  // modifying hooks).
  const coreBlockStreamingEnabled = resolveChannelStreamingBlockEnabled(account.config, {
    previewAvailable: previewStreamingEnabled,
    blockStreamingDefault: cfg.agents?.defaults?.blockStreamingDefault,
  });
  const reasoningPreviewEnabled = previewStreamingEnabled && params.allowReasoningPreview === true;

  let streaming: FeishuStreamingSession | null = null;
  let streamText = "";
  let lastPartial = "";
  let previewText = "";
  let previewBlockOffset = 0;
  let reasoningText = "";
  let statusLine = "";
  let modelWaitLine = "";
  let snapshotBaseText = "";
  const snapshotPrefixLengths = new Map<number, number>();
  // Narration boundary captured at the last final delivery (patch 0012): a
  // silent continuation re-opens a snapshot whose frozen base can run past
  // the answer, so the close path strips against the index-scoped boundary
  // from the final delivery instead of the live snapshotBaseText.
  let finalNarrationBaseForClose = "";
  // Full process log for the panel element (patch 0006 v2): append-only
  // builder fed from the compositor's rolling window; the rendered text only
  // ever grows, so CardKit types just the new rows.
  const processLog = createProcessLogBuilder();
  const flushProcessLog = () => {
    if (!processLog.renderText()) {
      return;
    }
    const logSession = streaming;
    const logStartPromise = streamingStartPromise;
    // Enqueue onto the same serialized queue the close path awaits. The
    // session INSTANCE is captured at enqueue: performStreamingClose nulls the
    // `streaming` variable at its head, before it awaits this queue, so the
    // running task must not re-read that variable. The text itself is read
    // fresh inside the task (memoized, so an unchanged publish is cheap) —
    // the session-side processLogSent is the single dedupe point, and a
    // write that found no session (start backed off / failed) or was rejected
    // is retried by the next flush.
    partialUpdateQueue = partialUpdateQueue.then(async () => {
      if (logStartPromise) {
        await logStartPromise.catch(() => {});
      }
      if (!logSession) {
        return;
      }
      await logSession.appendProcessLog(
        processLog.renderText(),
        processLog.entryCount(),
        processLog.hasFailureEntry(),
      );
    });
    partialUpdateQueue = partialUpdateQueue.then(
      () => undefined,
      () => undefined,
    );
  };
  // Partial previews are replaceable; only committed final text may precede an error notice.
  let hasStreamingFinalText = false;
  const deliveredFinalTexts = new Set<string>();
  type StreamingDisposition = "closed" | "discarded";
  type StreamingCloseOutcome = {
    disposition: StreamingDisposition;
    result: FeishuReplyDeliveryResult;
    content?: string;
    // Stripped close text (answer only). The idle-side rejected-final recovery
    // runs after resetStreamingState() cleared the narration base, so it cannot
    // recompute the boundary and consumes this instead.
    finalText?: string;
    error?: unknown;
  };
  let lastStreamingSettlement: StreamingCloseOutcome | undefined;
  let sentIndependentBlockText = false;
  let partialUpdateQueue: Promise<void> = Promise.resolve();
  let streamingStartPromise: Promise<void> | null = null;
  let inFlightStreamingClose: Promise<StreamingCloseOutcome> | undefined;
  let closingStreamingText: string | undefined;
  let visibleReplySent = false;
  type ReplyOutcome =
    | { kind: "skipped"; reason: string; assistantMessageIndex?: number }
    | { kind: "suppressed"; reason: string }
    | { kind: "failed" };
  let replyOutcome: ReplyOutcome | undefined;
  let idleSideEffectsPromise: Promise<void> = Promise.resolve();
  let activeIdleSideEffectsPromise: Promise<void> | null = null;
  let idleRequestedForReply = false;
  let replyLifecycleStateInitialized = false;
  type PendingStreamingDelivery = {
    result: FeishuReplyDeliveryResult;
    infoKind?: string;
    resolve: (result: FeishuReplyDeliveryResult) => void;
    reject: (error: unknown) => void;
  };
  const pendingStreamingDeliveries: PendingStreamingDelivery[] = [];
  const formatReasoningPrefix = (thinking: string): string => {
    if (!thinking) {
      return "";
    }
    const withoutLabel = thinking.replace(/^(?:Reasoning:|Thinking\.{0,3})\s*/u, "");
    const plain = withoutLabel.replace(/^_(.*)_$/gm, "$1");
    const lines = plain.split("\n").map((line) => `> ${line}`);
    return `> 💭 **Thinking**\n${lines.join("\n")}`;
  };

  const buildCombinedStreamText = (thinking: string, answer: string): string => {
    const content = [thinking ? formatReasoningPrefix(thinking) : "", answer]
      .filter(Boolean)
      .join("\n\n---\n\n");
    return [content, modelWaitLine || statusLine].filter(Boolean).join("\n\n");
  };

  const flushStreamingCardUpdate = (combined: string): Promise<boolean> => {
    const session = streaming;
    const startPromise = streamingStartPromise;
    let observed: Promise<boolean> | undefined;
    // The serialization chain carries only the write itself: update() parks
    // the snapshot in the session's pendingText and returns, so rapid
    // snapshots coalesce to the latest one instead of each waiting out a
    // full throttle window (or a confirmed write) inside the chain.
    const chained = partialUpdateQueue.then(async () => {
      if (startPromise) {
        await startPromise;
      }
      // Updates queued before close owns the captured session; updates queued
      // after the close has settled have no owner.
      if (session?.isActive() && combined) {
        // Observation registers BEFORE the write: an immediate rejected
        // attempt settles its observers inside update() without scheduling
        // another cycle, so a registration made afterwards could never
        // settle and the progress callback would hang.
        observed = session.registerContentObserver(combined);
        // Fire-and-forget admit (upstream-adopted semantics): awaiting here
        // would serialize obsolete snapshots behind the in-flight write.
        void session
          .update(combined)
          .catch((error: unknown) =>
            params.runtime.error?.(
              `feishu[${account.accountId}] streaming update failed: ${String(error)}`,
            ),
          );
      }
    });
    // The chain must tolerate a failed task; callers get false, not a rejection.
    partialUpdateQueue = chained.then(
      () => undefined,
      () => undefined,
    );
    // Acceptance resolves off the coalescing chain: a rejected write reports
    // false so the compositor keeps the publication unacknowledged, without
    // delaying the next snapshot behind that observation.
    return chained.then(() => observed ?? false);
  };

  const queueStreamingUpdate = (nextText: string, mode: "snapshot" | "delta") => {
    if (!nextText) {
      return;
    }
    if (mode === "snapshot" && nextText === lastPartial) {
      return;
    }
    if (mode === "delta") {
      // Consume completed blocks in preview order, never by suffix overlap.
      let offset = previewBlockOffset;
      // Sentence chunks can omit the gap retained in the cumulative preview.
      if (!previewText.startsWith(nextText, offset)) {
        while (/\s/u.test(previewText.charAt(offset))) {
          offset++;
        }
      }
      if (previewText.startsWith(nextText, offset)) {
        previewBlockOffset = offset + nextText.length;
        return;
      }
      streamText = `${streamText}${nextText}`;
    } else {
      previewText = nextText;
      streamText = `${snapshotBaseText}${nextText}`;
    }
    lastPartial = nextText;
    void flushStreamingCardUpdate(buildCombinedStreamText(reasoningText, streamText));
  };

  const queueReasoningUpdate = (nextThinking: string) => {
    if (!nextThinking) {
      return;
    }
    reasoningText = nextThinking;
    void flushStreamingCardUpdate(buildCombinedStreamText(reasoningText, streamText));
  };

  const startStreaming = () => {
    if (
      !streamingEnabled ||
      streamingStartPromise ||
      streaming ||
      isStreamingStartBackedOff(account.accountId)
    ) {
      return;
    }
    streamingStartPromise = (async () => {
      const creds =
        account.appId && account.appSecret
          ? {
              appId: account.appId,
              appSecret: account.appSecret,
              domain: account.domain,
              httpTimeoutMs: resolveConfiguredHttpTimeoutMs(account),
            }
          : null;
      if (!creds) {
        return;
      }

      const session = new FeishuStreamingSession(createFeishuClient(account), creds, (message) =>
        params.runtime.log(`feishu[${account.accountId}] ${message}`),
      );
      streaming = session;
      try {
        const cardHeader = resolveCardHeader(agentId, identity);
        const cardNote = resolveCardNote(agentId, identity, responsePrefixContextProvider());
        const streamingTarget = sendTarget
          .replace(/^(feishu|lark):/i, "")
          .replace(/^(chat|user|group|dm|open_id):/i, "")
          .trim();
        await session.start(streamingTarget, resolveReceiveIdType(sendTarget), {
          replyToMessageId: sendReplyToMessageId,
          replyInThread: effectiveReplyInThread,
          rootId,
          header: cardHeader,
          note: cardNote,
        });
        streamingStartBackoffUntilByAccount.delete(account.accountId);
      } catch (error) {
        streamingStartBackoffUntilByAccount.set(
          account.accountId,
          performance.now() + STREAMING_START_FAILURE_BACKOFF_MS,
        );
        params.runtime.error(
          `feishu[${account.accountId}]: streaming start failed; using non-streaming card fallback for ${
            STREAMING_START_FAILURE_BACKOFF_MS / 1000
          }s: ${String(error)}`,
        );
        if (streaming === session) {
          streaming = null;
          streamingStartPromise = null;
        }
      }
    })();
  };

  const resetStreamingState = () => {
    streaming = null;
    streamingStartPromise = null;
    partialUpdateQueue = Promise.resolve();
    streamText = "";
    lastPartial = "";
    reasoningText = "";
    statusLine = "";
    modelWaitLine = "";
    snapshotBaseText = "";
    snapshotPrefixLengths.clear();
    hasStreamingFinalText = false;
  };

  const performStreamingClose = async (
    disposition: StreamingDisposition,
  ): Promise<StreamingCloseOutcome> => {
    // Every close path resets the process-log builder, session or not, so the
    // next turn starts with a fresh log. The panel itself is finalized inside
    // the session (collapse/remove after the settings close).
    processLog.reset();
    const streamingToClose = streaming;
    if (!streamingToClose) {
      return lastStreamingSettlement ?? { disposition, result: noVisibleFeishuReplyDelivery };
    }
    const startPromiseToClose = streamingStartPromise;
    const updateQueueToClose = partialUpdateQueue;
    const finalizedAnswerText = streamText;
    const finalizedReasoningText = reasoningText;
    // Frozen narration prefix: the snapshot base from the answer message's
    // start boundary. Every close-time streamText form (partial snapshot,
    // final merge, error append) keeps it as a prefix invariant.
    // Patch 0012: prefer the boundary captured at the last final delivery —
    // the live snapshotBaseText can carry a frozen base that a silent
    // continuation extended past the answer.
    const finalizedNarrationBase = finalNarrationBaseForClose || snapshotBaseText;
    // Patch 0006 v3: the finalized card body carries only the committed
    // answer — narration prose lives on in the process-log panel. Computed
    // before the reset and carried on the outcome so the rejected-final
    // recovery (which runs after resetStreamingState) stays answer-only too.
    const finalizedCloseText = buildCombinedStreamText(
      finalizedReasoningText,
      stripNarrationPrefix(finalizedAnswerText, finalizedNarrationBase),
    );
    const outcome = {
      disposition,
      content: finalizedAnswerText,
      ...(disposition === "closed" && finalizedCloseText.trim()
        ? { finalText: finalizedCloseText }
        : {}),
    };
    // Upstream 10.10 moves resetStreamingState() to the head of the close path.
    resetStreamingState();
    try {
      if (startPromiseToClose) {
        await startPromiseToClose;
      }
      await updateQueueToClose;
      let result = noVisibleFeishuReplyDelivery;
      let finalizationError: unknown;
      if (streamingToClose?.isActive()) {
        // Patch 0006 v2: the process history lives in the card's own panel
        // element, which fulfills finalize:append with a folded record —
        // inline retention above the answer is retired outright.
        statusLine = "";
        const text = finalizedCloseText;
        let closed;
        try {
          if (disposition === "discarded") {
            closed = await streamingToClose.discard();
          } else {
            const finalNote = resolveCardNote(agentId, identity, responsePrefixContextProvider());
            closed = await streamingToClose.closeWithResult(text, { note: finalNote });
          }
        } catch (error: unknown) {
          if (!isChannelPartialDeliveryError(error)) {
            throw error;
          }
          closed = error.deliveryResult;
          finalizationError = error;
        }
        result = closed;
        if (result.visibleReplySent) {
          visibleReplySent = true;
        }
        // Only a retained final can satisfy a duplicate text payload. Requested removal
        // and actual accepted content are separate facts when provider cleanup fails.
        if (
          disposition === "closed" &&
          result.visibleReplySent &&
          finalizedAnswerText &&
          (finalizationError === undefined || result.content === text)
        ) {
          deliveredFinalTexts.add(finalizedAnswerText);
        }
      }
      return {
        ...outcome,
        result,
        ...(finalizationError === undefined ? {} : { error: finalizationError }),
      };
    } catch (error: unknown) {
      return {
        ...outcome,
        result: noVisibleFeishuReplyDelivery,
        error,
      };
    }
  };

  const closeStreaming = (
    disposition: StreamingDisposition = "closed",
  ): Promise<StreamingCloseOutcome> => {
    // A committed final owns the card from here on; the progress draft must
    // stop accepting events so a late tool line cannot start a phantom card.
    // A discarded preview may be a mid-turn retraction, so the draft stays
    // armed and later work events may open a fresh card.
    if (disposition === "closed") {
      progressCompositor.markFinalReplyStarted();
    }
    if (inFlightStreamingClose) {
      return inFlightStreamingClose;
    }
    // Replies are serialized. Keep the latest receipt for media and duplicate
    // final text; overlapping independent closes are best effort.
    closingStreamingText = streamText;
    inFlightStreamingClose = performStreamingClose(disposition).then((outcome) => {
      lastStreamingSettlement = outcome;
      inFlightStreamingClose = undefined;
      closingStreamingText = undefined;
      return outcome;
    });
    return inFlightStreamingClose;
  };

  const deferStreamingDelivery = (
    result: FeishuReplyDeliveryResult,
    infoKind?: string,
  ): FeishuReplyDeliveryResultWithFinalization => {
    const { promise: finalization, resolve, reject } = createDeferred<FeishuReplyDeliveryResult>();
    pendingStreamingDeliveries.push({
      result,
      ...(infoKind ? { infoKind } : {}),
      resolve,
      reject,
    });
    if (idleRequestedForReply) {
      void queueIdleSideEffects().catch((error: unknown) =>
        params.runtime.error(
          `feishu[${account.accountId}] late reply finalization failed: ${String(error)}`,
        ),
      );
    }
    return { ...noVisibleFeishuReplyDelivery, finalization };
  };

  const discardStreamingPreview = async () => {
    if (inFlightStreamingClose && !streaming) {
      return;
    }
    const outcome = await closeStreaming("discarded");
    if (outcome.error !== undefined) {
      throw toFeishuError(outcome.error);
    }
  };

  // Shared progress-draft compositor (same engine as Telegram/Discord/Slack/
  // Mattermost/MS Teams progress drafts). The composed draft text lives in the
  // card's status slot: it starts the card on the first work event, updates it
  // as tool lines/plan steps/approvals arrive, and performStreamingClose already
  // clears the slot so the finalized card carries only the committed answer.
  const progressCompositor = createChannelProgressDraftCompositor({
    entry: account.config,
    mode: streamMode,
    active: previewStreamingEnabled,
    seed: `${account.accountId}:${sendTarget}`,
    // Narration preambles no longer ride the compositor commentary lane (the
    // lane moved in-plugin; see the onItemEvent preamble branch) — the stock
    // progress-mode presentation parameters stay untouched.
    // 2026.10.6+ moved tool glyphs behind this compositor flag (the
    // pre-10.6 formatter inlined them); opt in so rolling tool lines carry
    // 🛠️/📖/… icons.
    toolIcons: true,
    update: async (_draftText, options) => {
      // The compositor's composed window text (draftText) is retired from the
      // card: the process lane moved to its own append-only panel element
      // (patch 0006 v2), so tool updates never re-render the answer text.
      statusLine = "";
      processLog.record(options.lines);
      processLog.recordPlan(options.snapshot.plan);
      startStreaming();
      flushProcessLog();
      // Acceptance comes from the transport itself: flush awaits CardKit
      // creation settling and the confirmed content write. An acknowledged
      // publication is cached as rendered, so a rejected write must return
      // false to keep identical retries alive.
      return await flushStreamingCardUpdate(buildCombinedStreamText(reasoningText, streamText));
    },
    deleteCurrent: async () => {
      statusLine = "";
      if (!streamText && !reasoningText) {
        await discardStreamingPreview();
        return;
      }
      void flushStreamingCardUpdate(buildCombinedStreamText(reasoningText, streamText));
    },
    shouldStartNow: (line) => typeof line !== "string" && line?.kind === "tool",
  });

  // Upstream 2026.11.1 status-line helper, kept verbatim. Only
  // onAssistantMessageStart calls it here: the other upstream call sites
  // (command output, compaction start/end) are owned by progressCompositor.
  const updateStreamingStatusLine = (nextStatusLine: string, startIfNeeded = true) => {
    statusLine = nextStatusLine;
    const hasStreamingSession = Boolean(streaming?.isActive() || streamingStartPromise);
    if (!hasStreamingSession && (!startIfNeeded || renderMode !== "card")) {
      return false;
    }
    startStreaming();
    flushStreamingCardUpdate(buildCombinedStreamText(reasoningText, streamText));
    return false;
  };

  const sendChunkedTextReply = async (paramsLocal: {
    text: string;
    useCard: boolean;
    infoKind?: string;
    firstChunkMentions?: MentionTarget[];
    preparedPostText?: boolean;
  }): Promise<FeishuReplyDeliveryResult> => {
    const header = paramsLocal.useCard ? resolveCardHeader(agentId, identity) : undefined;
    const note = paramsLocal.useCard
      ? resolveCardNote(agentId, identity, responsePrefixContextProvider())
      : undefined;
    const chunkSource = paramsLocal.useCard
      ? paramsLocal.text
      : materializeFeishuPostMarkdownSoftBreaks(
          core.channel.text.convertMarkdownTables(paramsLocal.text, tableMode),
        );
    const initialChunks = core.channel.text.chunkMarkdownTextWithMode(
      chunkSource,
      textChunkLimit,
      chunkMode,
    );
    const chunkOptions = {
      text: chunkSource,
      limit: textChunkLimit,
      mode: chunkMode,
      firstChunkMentions: paramsLocal.firstChunkMentions,
      chunkMentions: requiredMentionTargets,
      initialChunks,
    };
    const chunks = resolveTextChunksWithFallback(
      chunkSource,
      paramsLocal.useCard
        ? chunkFeishuCardMarkdown({
            ...chunkOptions,
            header,
            note,
          })
        : chunkFeishuPostMarkdown(chunkOptions),
    );
    const results: FeishuReplyDeliverySource[] = [];
    const acceptedChunks: string[] = [];
    for (const [index, chunk] of chunks.entries()) {
      const mentions = [
        ...(requiredMentionTargets ?? []),
        ...(index === 0 ? (paramsLocal.firstChunkMentions ?? []) : []),
      ];
      try {
        const sendParams = {
          ...replyTarget,
          text: chunk,
          ...(mentions.length > 0 ? { mentions } : {}),
        };
        const result = paramsLocal.useCard
          ? await sendStructuredCardFeishu({ ...sendParams, header, note })
          : await sendMessageFeishu({
              ...sendParams,
              ...(paramsLocal.preparedPostText ? { preparedPostText: true } : {}),
            });
        results.push(result);
        acceptedChunks.push(chunk);
        visibleReplySent = true;
      } catch (error: unknown) {
        const acceptedChunk = isChannelPartialDeliveryError(error)
          ? error.deliveryResult
          : undefined;
        if (acceptedChunk) {
          acceptedChunks.push(acceptedChunk.content ?? chunk);
          visibleReplySent = true;
        }
        throw createFeishuPartialReplyDeliveryError(error, {
          ...acceptedChunk,
          ...createFeishuReplyDeliveryResult({
            results,
            visibleReplySent: results.length > 0 || acceptedChunk !== undefined,
            content: acceptedChunks.join(""),
            kind: paramsLocal.useCard ? "card" : "text",
          }),
        });
      }
    }
    if (paramsLocal.infoKind === "final") {
      deliveredFinalTexts.add(paramsLocal.text);
    }
    return createFeishuReplyDeliveryResult({
      results,
      visibleReplySent: results.length > 0,
      content: paramsLocal.text,
      kind: paramsLocal.useCard ? "card" : "text",
    });
  };

  const sendTextReply = (
    text: string,
    infoKind?: string,
    firstChunkMentions?: MentionTarget[],
    useCard = false,
  ) => sendChunkedTextReply({ text, useCard, infoKind, firstChunkMentions });

  const sendMediaReplies = async (
    payload: ReplyPayload,
    options?: { fallbackText?: string },
  ): Promise<FeishuReplyDeliveryResult> => {
    const mediaUrls = resolveSendableOutboundReplyParts(payload).mediaUrls;
    let sentFallbackText = false;
    let degradedVoiceFallbackText: string | undefined;
    const results: FeishuReplyDeliveryResult[] = [];
    try {
      await sendMediaWithLeadingCaption({
        mediaUrls,
        caption: "",
        send: async ({ mediaUrl }) => {
          const result = await sendMediaFeishu({
            ...replyTarget,
            mediaUrl,
            mediaAccess: resolveOutboundMediaAccessForConfig(cfg),
            replyToMessageId: sendReplyToMessageId,
            replyInThread: effectiveReplyInThread,
            allowTopLevelReplyFallback,
            accountId,
            ...(payload.audioAsVoice === true ? { audioAsVoice: true } : {}),
          });
          results.push(
            createFeishuReplyDeliveryResult({
              results: [result],
              visibleReplySent: true,
              kind: result?.voiceIntentDegradedToFile ? "media" : undefined,
            }),
          );
          visibleReplySent = true;
          if (result?.voiceIntentDegradedToFile && options?.fallbackText && !sentFallbackText) {
            degradedVoiceFallbackText = options.fallbackText;
          }
        },
        onError:
          options?.fallbackText === undefined
            ? undefined
            : async ({ error, mediaUrl }) => {
                if (isChannelPartialDeliveryError(error)) {
                  // The attachment is already visible; text recovery would duplicate delivery.
                  visibleReplySent = true;
                  throw toFeishuError(error);
                }
                const fallbackText = await buildFeishuMediaFallbackText({
                  text: sentFallbackText ? undefined : options.fallbackText,
                  mediaUrl,
                });
                sentFallbackText = true;
                results.push(await sendTextReply(fallbackText, "final"));
              },
      });
      if (degradedVoiceFallbackText && !sentFallbackText) {
        sentFallbackText = true;
        results.push(await sendTextReply(degradedVoiceFallbackText, "final"));
      }
    } catch (error: unknown) {
      const partial = isChannelPartialDeliveryError(error) ? error.deliveryResult : undefined;
      if (partial) {
        visibleReplySent = true;
      }
      throw createFeishuPartialReplyDeliveryError(
        error,
        mergeFeishuReplyDeliveryResults([...results, ...(partial ? [partial] : [])]),
      );
    }
    return mergeFeishuReplyDeliveryResults(results);
  };

  const ensureNoVisibleReplyFallback = async (reason: string): Promise<boolean> => {
    await idleSideEffectsPromise;
    if (visibleReplySent) {
      return false;
    }
    if (
      replyOutcome?.kind === "suppressed" ||
      (replyOutcome?.kind === "skipped" && replyOutcome.reason === "silent")
    ) {
      params.runtime.log?.(
        `feishu[${account.accountId}]: no-visible-reply fallback skipped for ${replyOutcome.reason} (${reason})`,
      );
      return false;
    }
    await sendMessageFeishu({
      ...replyTarget,
      text: NO_VISIBLE_REPLY_FALLBACK_TEXT,
      ...(requiredMentionTargets?.length ? { mentions: requiredMentionTargets } : {}),
    });
    visibleReplySent = true;
    params.runtime.error?.(
      `feishu[${account.accountId}]: sent no-visible-reply fallback (${reason})`,
    );
    return true;
  };

  const streamingRecoveries = new WeakMap<
    FeishuReplyDeliveryResult,
    Map<string, Promise<FeishuReplyDeliveryResult>>
  >();

  const ensureVisibleStreamingDelivery = async (
    result: FeishuReplyDeliveryResult | undefined,
    content: string | undefined,
    infoKind?: string,
  ): Promise<FeishuReplyDeliveryResult | undefined> => {
    // A visible card whose final write was rejected only shows a stale preview; the
    // completed answer still has to reach the chat through a static card/message.
    if (
      (result?.visibleReplySent === true && result.finalTextAccepted !== false) ||
      !content?.trim()
    ) {
      return result;
    }
    let recoveries = result && streamingRecoveries.get(result);
    const pending = recoveries?.get(content);
    if (pending) {
      return pending;
    }
    const recovery = sendChunkedTextReply({
      text: content,
      useCard: withinCardTableLimit(content),
      infoKind,
      preparedPostText: true,
    }).then((delivered) => {
      lastStreamingSettlement = { disposition: "closed", result: delivered, content };
      return delivered;
    });
    if (result) {
      if (!recoveries) {
        recoveries = new Map();
        streamingRecoveries.set(result, recoveries);
      }
      recoveries.set(content, recovery);
    }
    return recovery;
  };

  function queueIdleSideEffects(): Promise<void> {
    idleRequestedForReply = true;
    if (activeIdleSideEffectsPromise) {
      return activeIdleSideEffectsPromise;
    }
    const nextIdleSideEffects = idleSideEffectsPromise.then(async () => {
      try {
        do {
          // Include deliveries appended while CardKit close is in flight; every returned
          // finalization promise must be owned by this idle pass or a later loop iteration.
          const completions = pendingStreamingDeliveries.splice(0);
          const closeOutcome: StreamingCloseOutcome =
            streaming || inFlightStreamingClose
              ? await closeStreaming()
              : completions.length > 0 && lastStreamingSettlement
                ? lastStreamingSettlement
                : { disposition: "closed", result: noVisibleFeishuReplyDelivery };
          for (const completion of completions) {
            const deliveryError = closeOutcome.error;
            if (closeOutcome.disposition === "discarded") {
              const retained = mergeFeishuReplyDeliveryResults(
                [closeOutcome.result, completion.result],
                closeOutcome.result.content ?? "",
              );
              if (deliveryError !== undefined) {
                completion.reject(createFeishuPartialReplyDeliveryError(deliveryError, retained));
              } else {
                completion.resolve(retained);
              }
              continue;
            }
            let providerFinalized: FeishuReplyDeliveryResult | undefined = closeOutcome.result;
            try {
              providerFinalized = await ensureVisibleStreamingDelivery(
                providerFinalized,
                // Recovery re-delivers what the card was supposed to commit:
                // the close text (answer only). completion content still
                // carries the narration prefix and stays the dedupe key.
                closeOutcome.finalText ?? completion.result.content,
                completion.infoKind,
              );
            } catch (fallbackError: unknown) {
              const fallbackPartial = isChannelPartialDeliveryError(fallbackError)
                ? fallbackError.deliveryResult
                : undefined;
              const fallbackCause =
                fallbackPartial && fallbackError instanceof Error
                  ? (fallbackError.cause ?? fallbackError)
                  : fallbackError;
              completion.reject(
                createFeishuPartialReplyDeliveryError(
                  deliveryError === undefined
                    ? fallbackCause
                    : new AggregateError(
                        [deliveryError, fallbackCause],
                        "Feishu streaming finalization and static fallback failed",
                      ),
                  mergeFeishuReplyDeliveryResults(
                    [
                      ...(providerFinalized ? [providerFinalized] : []),
                      ...(fallbackPartial ? [fallbackPartial] : []),
                      completion.result,
                    ],
                    fallbackPartial?.content ??
                      providerFinalized?.content ??
                      completion.result.content,
                  ),
                ),
              );
              continue;
            }
            // The finalized card is the public identity; each logical payload retains its own text.
            const settledResult = mergeFeishuReplyDeliveryResults(
              [...(providerFinalized ? [providerFinalized] : []), completion.result],
              deliveryError === undefined
                ? (completion.result.content ?? providerFinalized?.content)
                : (providerFinalized?.content ?? completion.result.content),
            );
            if (deliveryError !== undefined) {
              completion.reject(
                createFeishuPartialReplyDeliveryError(
                  isChannelPartialDeliveryError(deliveryError) && deliveryError instanceof Error
                    ? (deliveryError.cause ?? deliveryError)
                    : deliveryError instanceof FeishuStreamingFinalizationError
                      ? (deliveryError.cause ?? deliveryError)
                      : deliveryError,
                  settledResult,
                ),
              );
            } else {
              completion.resolve(settledResult);
            }
          }
          if (closeOutcome.error !== undefined) {
            throw toFeishuError(closeOutcome.error);
          }
        } while (pendingStreamingDeliveries.length > 0);
      } finally {
        typingCallbacks?.onIdle?.();
      }
    });
    activeIdleSideEffectsPromise = nextIdleSideEffects;
    idleSideEffectsPromise = nextIdleSideEffects.catch(() => {});
    const finishIdleSideEffects = () => {
      if (activeIdleSideEffectsPromise === nextIdleSideEffects) {
        activeIdleSideEffectsPromise = null;
      }
      if (pendingStreamingDeliveries.length > 0) {
        void queueIdleSideEffects().catch((error: unknown) =>
          params.runtime.error(
            `feishu[${account.accountId}] queued reply finalization failed: ${String(error)}`,
          ),
        );
      }
    };
    void nextIdleSideEffects.then(finishIdleSideEffects, finishIdleSideEffects);
    return nextIdleSideEffects;
  }

  const throwStreamingDeliveryFailure = async (paramsLocal: {
    error: unknown;
    content: string;
    infoKind?: string;
  }): Promise<never> => {
    let finalized = noVisibleFeishuReplyDelivery;
    let finalizationError: unknown;
    let fallbackPartial: FeishuReplyDeliveryResult | undefined;
    const settlement = await closeStreaming();
    finalized = settlement?.result ?? finalized;
    finalizationError = settlement?.error;
    const discarded = settlement?.disposition === "discarded";
    try {
      if (!discarded) {
        finalized =
          (await ensureVisibleStreamingDelivery(
            finalized,
            paramsLocal.content,
            paramsLocal.infoKind,
          )) ?? finalized;
      }
    } catch (fallbackError: unknown) {
      fallbackPartial = isChannelPartialDeliveryError(fallbackError)
        ? fallbackError.deliveryResult
        : undefined;
      const fallbackCause =
        fallbackPartial && fallbackError instanceof Error
          ? (fallbackError.cause ?? fallbackError)
          : fallbackError;
      finalizationError = finalizationError
        ? new AggregateError(
            [finalizationError, fallbackCause],
            "Feishu streaming finalization and static fallback failed",
          )
        : fallbackCause;
    }
    const mediaPartial = isChannelPartialDeliveryError(paramsLocal.error)
      ? paramsLocal.error.deliveryResult
      : undefined;
    const accepted = mergeFeishuReplyDeliveryResults(
      [
        finalized,
        ...(fallbackPartial ? [fallbackPartial] : []),
        ...(mediaPartial ? [mediaPartial] : []),
      ],
      discarded
        ? (finalized.content ?? "")
        : fallbackPartial?.visibleReplySent === true
          ? fallbackPartial.content
          : finalized.visibleReplySent === true
            ? finalized.content
            : paramsLocal.content,
    );
    const mediaCause =
      mediaPartial && paramsLocal.error instanceof Error
        ? (paramsLocal.error.cause ?? paramsLocal.error)
        : paramsLocal.error;
    const cause = finalizationError
      ? new AggregateError(
          [
            mediaCause,
            finalizationError instanceof Error &&
            (isChannelPartialDeliveryError(finalizationError) || settlement.error === undefined)
              ? (finalizationError.cause ?? finalizationError)
              : finalizationError,
          ],
          "Feishu reply delivery and streaming finalization failed",
        )
      : mediaCause;
    throw createFeishuPartialReplyDeliveryError(cause, accepted);
  };

  const dispatcherOptions: NonNullable<ChannelInboundTurnPlan["dispatcherOptions"]> = {
    responsePrefix,
    responsePrefixContextProvider,
    humanDelay: resolveHumanDelayConfig(cfg, agentId),
    silentReplyContext: {
      cfg,
      sessionKey: params.sessionKey,
      surface: "feishu",
      conversationType: chatId.startsWith("oc_") ? "group" : "direct",
    },
    onSkip: (_payload, info) => {
      if (
        replyOutcome?.kind !== "failed" &&
        (info.kind === "final" || (info.kind === "block" && info.reason === "silent"))
      ) {
        replyOutcome = {
          kind: "skipped",
          reason: info.reason,
          assistantMessageIndex: info.assistantMessageIndex,
        };
      }
    },
    beforeDeliver: (payload, info) => {
      // Enqueue-time silence may be newer than this queued block. Reset before either
      // modifying hook, since cancellation skips native delivery entirely.
      const preservesNewerSilence =
        replyOutcome?.kind === "skipped" &&
        replyOutcome.reason === "silent" &&
        info.kind !== "final" &&
        replyOutcome.assistantMessageIndex !== undefined &&
        info.assistantMessageIndex !== undefined &&
        info.assistantMessageIndex < replyOutcome.assistantMessageIndex;
      if (!preservesNewerSilence && replyOutcome?.kind !== "failed") {
        replyOutcome = undefined;
      }
      return payload;
    },
    onReplyStart: async () => {
      if (!replyLifecycleStateInitialized) {
        replyLifecycleStateInitialized = true;
        deliveredFinalTexts.clear();
        lastStreamingSettlement = undefined;
        sentIndependentBlockText = false;
        idleRequestedForReply = false;
        visibleReplySent = false;
        replyOutcome = undefined;
      }
      // The streaming card starts lazily on the first work event or streamed
      // text, like the other draft channels; no eager placeholder card here.
      // A message queued behind an active run settles without a final, and
      // that settlement closes streaming with a sealed progress gate; the
      // SDK contract reopens the gate for the admitted turn via
      // beginNewTurn() (a no-op while the gate is already open).
      progressCompositor.beginNewTurn();
      await Promise.resolve(typingCallbacks?.onReplyStart?.());
    },
    onIdle: () => queueIdleSideEffects(),
    onCleanup: () => {
      typingCallbacks?.onCleanup?.();
    },
  };
  const handleDeliveryError = async (error: unknown, info: { kind: string }) => {
    if (info.kind === "final") {
      // Later suppression cannot erase a failed final; accepted visibility still
      // prevents recovery from duplicating any native reply.
      replyOutcome = { kind: "failed" };
    }
    if (isChannelPartialDeliveryError(error)) {
      // Core invokes this before no-visible recovery; keep accepted sends visible even
      // when their normal success bookkeeping could not run.
      visibleReplySent = true;
    }
    params.runtime.error(
      `feishu[${account.accountId}] ${info.kind} reply failed: ${String(error)}`,
    );
    await queueIdleSideEffects().catch((cleanupError: unknown) =>
      params.runtime.error(
        `feishu[${account.accountId}] reply error cleanup failed: ${String(cleanupError)}`,
      ),
    );
  };
  const delivery: ChannelInboundTurnPlan["delivery"] = {
    observeMessageSent: true,
    onDelivered: (_payload, info, result) => {
      if (result?.visibleReplySent) {
        visibleReplySent = true;
        if (info.kind === "final") {
          replyOutcome = undefined;
        }
        return;
      }
      const reason = result?.suppression?.reason;
      if (
        info.kind === "final" &&
        replyOutcome?.kind !== "failed" &&
        (reason === "cancelled_by_reply_payload_sending_hook" ||
          reason === "empty_after_reply_payload_sending_hook" ||
          reason === "cancelled_by_message_sending_hook" ||
          reason === "empty_after_message_sending_hook" ||
          reason === "channel_transform")
      ) {
        replyOutcome = { kind: "suppressed", reason };
      }
    },
    deliver: async (inputPayload: ReplyPayload, info) => {
      // Delivery runs after modifying hooks. Render here so native cards carry the
      // accepted prose, and a canceled payload never creates a card.
      const prepared = await renderFeishuReplyPayload(inputPayload, {
        to: sendTarget,
        identity,
        // Cards notify only required bot recipients; incoming user mentions remain context.
        mentions: requiredMentionTargets,
      });
      const rendered = consumeFeishuPresentationFallbackMarker(prepared.payload);
      const payload = rendered.payload;
      const presentationCard = prepared.card;
      const hasPresentationFallback = rendered.presentationFallback?.hasVisibleContent === true;
      const hasIndependentPresentation = presentationCard !== undefined || hasPresentationFallback;
      const resolvedText = payload.text;
      const payloadText =
        payload.isReasoning && resolvedText ? formatReasoningMessage(resolvedText) : resolvedText;
      const reply = resolveSendableOutboundReplyParts({ ...payload, text: payloadText });
      // A retained final belongs to the earlier answer, not to its silent continuation.
      const prefixLength =
        info.assistantMessageIndex === undefined
          ? undefined
          : snapshotPrefixLengths.get(info.assistantMessageIndex);
      const text =
        info?.kind === "final" && !hasIndependentPresentation
          ? mergeStreamingFinalText(
              streamText,
              payload.isError
                ? reply.text
                : `${snapshotBaseText.slice(0, prefixLength)}${reply.text}`,
              payload.isError === true && hasStreamingFinalText,
            )
          : reply.text;
      // Frozen before any discard path: performStreamingClose resets
      // snapshotBaseText, and the standalone fallback delivery below runs
      // after that reset but still needs the narration boundary.
      // Patch 0012: a silent continuation (message start with no visible
      // partial) can freeze a snapshot base that runs past the answer; the
      // index-scoped prefix length is the clean narration boundary for this
      // final. Slice against it and carry it to the close path, whose own
      // snapshotBaseText read would otherwise see the polluted boundary.
      const finalNarrationBase =
        info?.kind === "final"
          ? prefixLength === undefined
            ? snapshotBaseText
            : snapshotBaseText.slice(0, prefixLength)
          : "";
      if (info?.kind === "final") {
        finalNarrationBaseForClose = finalNarrationBase;
      }
      const hasText = reply.hasText;
      const hasMedia = reply.hasMedia;
      const ttsSupplement = getReplyPayloadTtsSupplement(payload);
      const ttsTextAlreadyVisible = ttsSupplement?.visibleTextAlreadyDelivered === true;
      const hasVoiceMedia =
        hasMedia &&
        reply.mediaUrls.some((mediaUrl) =>
          shouldSuppressFeishuTextForVoiceMedia({
            mediaUrl,
            ...(payload.audioAsVoice === true ? { audioAsVoice: true } : {}),
            ttsSupplement,
          }),
        );
      const finalTextExceedsStreamingLimit =
        info?.kind === "final" && hasText && text.length > textChunkLimit;
      // Feishu's table ceiling applies to static card elements, not CardKit's streamed markdown.
      // Keep the intents separate so an active preview cannot fork into an independent post.
      const cardRenderingRequested =
        renderMode === "card" ||
        (info?.kind === "block" && coreBlockStreamingEnabled && renderMode !== "raw") ||
        (renderMode === "auto" && shouldUseFeishuCard(text));
      const useStaticCard = hasText && cardRenderingRequested && withinCardTableLimit(text);
      const useStreamingCard =
        hasText &&
        streamingEnabled &&
        !finalTextExceedsStreamingLimit &&
        (info?.kind === "final" || cardRenderingRequested);
      const skipTextForDuplicateFinal =
        !hasIndependentPresentation &&
        info?.kind === "final" &&
        hasText &&
        deliveredFinalTexts.has(text);
      const shouldDeliverText =
        hasText && (!hasVoiceMedia || hasPresentationFallback) && !skipTextForDuplicateFinal;
      // Error controls supplement a committed answer. Only a replacement final may
      // discard it; block/tool controls also leave the earlier reply owned by idle.
      const shouldDiscardStreamingPreview =
        info?.kind === "final" &&
        !(hasIndependentPresentation && payload.isError === true && hasStreamingFinalText) &&
        (hasIndependentPresentation ||
          finalTextExceedsStreamingLimit ||
          (hasMedia &&
            ((hasVoiceMedia && !shouldDeliverText && !ttsTextAlreadyVisible) ||
              skipTextForDuplicateFinal)));

      const priorClosedStreamingSettlement =
        info?.kind === "final" &&
        hasText &&
        skipTextForDuplicateFinal &&
        lastStreamingSettlement?.content === text
          ? lastStreamingSettlement
          : undefined;
      if (!shouldDeliverText && !hasMedia && !presentationCard) {
        if (priorClosedStreamingSettlement?.error !== undefined) {
          throw toFeishuError(priorClosedStreamingSettlement.error);
        }
        return priorClosedStreamingSettlement?.result ?? noVisibleFeishuReplyDelivery;
      }

      const deliveredResults: FeishuReplyDeliveryResult[] = priorClosedStreamingSettlement
        ? [priorClosedStreamingSettlement.result]
        : [];
      const collectDelivery = async (
        pending: Promise<FeishuReplyDeliveryResult>,
        acceptedContent?: string,
      ): Promise<void> => {
        try {
          deliveredResults.push(await pending);
        } catch (error: unknown) {
          const partial = isChannelPartialDeliveryError(error) ? error.deliveryResult : undefined;
          const accumulated = mergeFeishuReplyDeliveryResults([
            ...deliveredResults,
            ...(partial ? [{ ...partial, content: partial.content ?? acceptedContent }] : []),
          ]);
          throw createFeishuPartialReplyDeliveryError(
            partial && error instanceof Error ? (error.cause ?? error) : error,
            // Media-only acceptance has no caption; omission would make core report
            // the rejected card's original prose as delivered.
            { ...accumulated, content: accumulated.content ?? "" },
          );
        }
      };

      if (shouldDiscardStreamingPreview) {
        await discardStreamingPreview();
      }

      if (presentationCard) {
        // A logical card owns its controls and attachments even when its prose repeats.
        if (hasMedia) {
          await collectDelivery(sendMediaReplies(payload));
        }
        await collectDelivery(
          sendCardFeishu({
            ...replyTarget,
            card: presentationCard,
          }).then((result) =>
            createFeishuReplyDeliveryResult({
              results: [result],
              visibleReplySent: true,
              content: resolvedText,
              kind: "card",
            }),
          ),
          resolvedText,
        );
        visibleReplySent = true;
        return mergeFeishuReplyDeliveryResults(deliveredResults, resolvedText);
      }

      if (shouldDeliverText) {
        // Later finals replace stream text. Each presentation fallback owns a
        // separate message; ordinary blocks retain their streaming policy.
        if (hasPresentationFallback || (info?.kind === "block" && !useStreamingCard)) {
          if (hasPresentationFallback || coreBlockStreamingEnabled || hasMedia) {
            const firstChunkMentions =
              info?.kind === "final" || (info?.kind === "block" && !sentIndependentBlockText)
                ? mentionTargets
                : undefined;
            // Explicit card mode renders completed blocks like non-streaming finals.
            const useCard = !hasPresentationFallback && renderMode === "card" && useStaticCard;
            await collectDelivery(sendTextReply(text, info?.kind, firstChunkMentions, useCard));
            if (info?.kind === "block") {
              sentIndependentBlockText = true;
            }
            if (hasMedia) {
              await collectDelivery(sendMediaReplies(payload));
            }
          }
          return mergeFeishuReplyDeliveryResults(deliveredResults, text);
        }
        const matchingClosingStream =
          inFlightStreamingClose !== undefined && closingStreamingText === text;
        if (
          !matchingClosingStream &&
          (info?.kind === "block" || (info?.kind === "final" && useStreamingCard))
        ) {
          startStreaming();
          if (streamingStartPromise) {
            await streamingStartPromise;
          }
        }

        const shouldStreamText = info?.kind === "block" || info?.kind === "final";
        if (shouldStreamText && (streaming?.isActive() || matchingClosingStream)) {
          if (!matchingClosingStream) {
            if (info?.kind === "block") {
              // Some runtimes emit block payloads without onPartial/final callbacks.
              // Mirror block text into streamText so onIdle close still sends content.
              queueStreamingUpdate(text, "delta");
            }
            if (info?.kind === "final") {
              // Final payloads can be cumulative snapshots or independent
              // notices. Preserve both when the latter arrives after an answer.
              streamText = text;
              hasStreamingFinalText = true;
              flushStreamingCardUpdate(buildCombinedStreamText(reasoningText, streamText));
            }
          }
          // Send media even when streaming handled the text
          if (hasMedia) {
            try {
              await collectDelivery(sendMediaReplies(payload));
            } catch (error: unknown) {
              await throwStreamingDeliveryFailure({
                error,
                // Recovery deliveries answer only (patch 0006 v3): the
                // narration prefix stays owned by the process panel, matching
                // the close and standalone-fallback paths.
                content: stripNarrationPrefix(text, finalNarrationBase),
                infoKind: info?.kind,
              });
            }
          }
          return deferStreamingDelivery(
            mergeFeishuReplyDeliveryResults(deliveredResults, text),
            info?.kind,
          );
        }

        // Streaming eligibility can still fall back to a static card, so the provider ceiling
        // also applies when startup is unavailable or another generation is closing.
        const useFallbackCard =
          useStaticCard ||
          (useStreamingCard &&
            !isStreamingStartBackedOff(account.accountId) &&
            withinCardTableLimit(text));
        // The preview was discarded (over-limit final, presentation fallback,
        // media takeover): the standalone delivery answers only, matching the
        // close path — the narration prefix stays owned by the process panel.
        const standaloneText = stripNarrationPrefix(text, finalNarrationBase);
        if (useFallbackCard) {
          deliveredResults.push(
            await sendChunkedTextReply({
              text: standaloneText,
              useCard: true,
              infoKind: info?.kind,
            }),
          );
        } else {
          const firstChunkMentions =
            info?.kind === "final" && mentionTargets?.length ? mentionTargets : undefined;
          deliveredResults.push(
            await sendTextReply(standaloneText, info?.kind, firstChunkMentions),
          );
        }
      }

      if (hasMedia) {
        await collectDelivery(
          sendMediaReplies(
            payload,
            !shouldDeliverText && !ttsTextAlreadyVisible && hasVoiceMedia && hasText
              ? {
                  // Voice fallback delivers the answer only (patch 0006 v3):
                  // the narration prefix stays owned by the process panel,
                  // matching the close and standalone-fallback paths.
                  fallbackText: stripNarrationPrefix(text, finalNarrationBase),
                }
              : undefined,
          ),
        );
      }
      const deliveredContent = hasVoiceMedia ? (deliveredResults.at(-1)?.content ?? text) : text;
      const result = mergeFeishuReplyDeliveryResults(deliveredResults, deliveredContent);
      if (priorClosedStreamingSettlement?.error !== undefined) {
        throw createFeishuPartialReplyDeliveryError(
          isChannelPartialDeliveryError(priorClosedStreamingSettlement.error) &&
            priorClosedStreamingSettlement.error instanceof Error
            ? (priorClosedStreamingSettlement.error.cause ?? priorClosedStreamingSettlement.error)
            : priorClosedStreamingSettlement.error,
          result,
        );
      }
      return result;
    },
    // The shipped SDK declaration stays void; core still awaits the runtime promise.
    onError: handleDeliveryError as NonNullable<ChannelInboundTurnPlan["delivery"]["onError"]>,
  };

  const activeReplyKey = params.sessionKey
    ? JSON.stringify([account.accountId, params.sessionKey])
    : undefined;
  const currentSendTarget = normalizeFeishuTarget(sendTarget) ?? sendTarget;
  const sourceTarget = normalizeFeishuTarget(params.sourceTarget ?? sendTarget);
  const sendMessageToolReply: FeishuActiveReplySender = async (send) => {
    const target = normalizeFeishuTarget(send.to);
    const implicitSourceReply =
      send.replyToIdSource === "implicit" &&
      !send.replyInThread &&
      send.replyToMessageId === replyToMessageId;
    if (
      (target !== currentSendTarget && target !== chatId && target !== sourceTarget) ||
      (!implicitSourceReply &&
        (send.replyToMessageId !== sendReplyToMessageId ||
          send.replyInThread !== Boolean(effectiveReplyInThread)))
    ) {
      return undefined;
    }
    // Claim before any await so parallel final sends cannot overwrite one another.
    if (activeReplyKey) {
      activeFeishuReplySenders.delete(activeReplyKey);
    }
    let result = await delivery.deliver({ text: send.text }, { kind: "final" });
    if (result?.finalization) {
      const finalization = result.finalization;
      // The tool needs the finalized provider receipt before it can complete the run.
      // Close errors are retained in that receipt, not replaced with a second send.
      void queueIdleSideEffects().catch(() => {});
      result = await finalization;
    }
    if (!result?.visibleReplySent || !result.receipt?.primaryPlatformMessageId) {
      throw createFeishuPartialReplyDeliveryError(
        new Error("Feishu reply did not return an accepted message receipt"),
        result ?? noVisibleFeishuReplyDelivery,
      );
    }
    return {
      messageId: result.receipt.primaryPlatformMessageId,
      chatId: target ?? currentSendTarget,
      receipt: result.receipt,
    };
  };

  return {
    dispatcherOptions,
    delivery,
    replyOptions: {
      onPreparedAgentRunStart: () => {
        if (streamingEnabled && activeReplyKey) {
          activeFeishuReplySenders.set(activeReplyKey, sendMessageToolReply);
        }
      },
      onAgentRunTerminalOutcome: () => {
        if (
          activeReplyKey &&
          activeFeishuReplySenders.get(activeReplyKey) === sendMessageToolReply
        ) {
          activeFeishuReplySenders.delete(activeReplyKey);
        }
      },
      onModelSelected,
      disableBlockStreaming: !coreBlockStreamingEnabled,
      preserveProgressCallbackStartOrder: previewStreamingEnabled ? true : undefined,
      // The streaming card's progress draft owns tool-progress display while the
      // preview is active; core only forwards quiet progress callbacks
      // (onToolStart, onItemEvent, onPlanUpdate, onCommandOutput, compaction)
      // to channels that declare ownership this way.
      suppressDefaultToolProgressMessages: previewStreamingEnabled,
      // Verbose progress text (narration, tool lines) is gated by this flag,
      // not the Default one above: with preview and blocks both off nothing
      // renders mid-turn progress, so ask dispatch to skip those messages —
      // otherwise an explicit channel block-off keeps emitting them when no
      // preview card can render.
      suppressToolProgressMessages: !previewStreamingEnabled && !coreBlockStreamingEnabled,
      // Claim the mid-turn narration lanes so assistant text emitted before
      // tool calls never leaks as a turn-end reply payload (delivered after
      // the final on cores that do not gate that lane): with the preview
      // active the pre-tool text bridges into the streaming card commentary
      // line, and while blocks carry the turn it flows through the durable
      // commentary lane instead. Without an owner on either side the core
      // keeps its default reply classification.
      commentaryProgressEnabled: previewStreamingEnabled,
      commentaryPayloadsEnabled: coreBlockStreamingEnabled,
      onPartialReply: previewStreamingEnabled
        ? (payload: ReplyPayload) => {
            if (!payload.text) {
              return false;
            }
            const cleaned = stripReasoningTagsFromText(payload.text, {
              mode: "strict",
              trim: "both",
            });
            if (!cleaned) {
              return false;
            }
            startStreaming();
            queueStreamingUpdate(cleaned, "snapshot");
            return false;
          }
        : undefined,
      onReasoningStream: reasoningPreviewEnabled
        ? (payload: ReplyPayload) => {
            if (!payload.text) {
              return false;
            }
            startStreaming();
            queueReasoningUpdate(formatReasoningMessage(payload.text));
            return false;
          }
        : undefined,
      onReasoningEnd: reasoningPreviewEnabled ? () => false : undefined,
      onToolStart: previewStreamingEnabled
        ? (payload: Parameters<NonNullable<GetReplyOptions["onToolStart"]>>[0]) => {
            return progressCompositor.pushToolEvent(payload);
          }
        : undefined,
      onItemEvent: previewStreamingEnabled
        ? (payload: Parameters<NonNullable<GetReplyOptions["onItemEvent"]>>[0]) => {
            if (payload.kind === "preamble") {
              // Narration text the model authors between tool calls. The lane
              // lives in-plugin: rows go straight to the append-only process
              // log panel (label "Commentary" activates the builder's
              // cumulative-growth checks), so partial mode no longer depends
              // on the stock core opting partial modes into the compositor's
              // commentary path.
              // Hidden or suppressed preambles never publish; earlier rows of
              // the same stream stay in the log — the panel is append-only,
              // and the audit trail of what was narrated is an accepted edge.
              if (
                payload.hideFromChannelProgress === true ||
                payload.suppressChannelProgress === true
              ) {
                // Same-item hidden/suppressed flips retract the already-
                // rendered commentary row (the SDK retires the preview when
                // its last line goes away). The panel is append-only for
                // *content*, not for keyed retirement: the row is removed
                // from the panel state and the next flush PATCHes the
                // shorter log.
                if (payload.itemId) {
                  processLog.retract([`commentary:${payload.itemId}`]);
                  // Mirror the compositor's renderAfterRetraction contract:
                  // when nothing else holds the preview alive (no answer
                  // text yet), the retiring panel releases the card; with
                  // answer text on screen a shorter-log PATCH refreshes it.
                  if (!streamText && !reasoningText) {
                    return discardStreamingPreview().then(() => false);
                  }
                  flushProcessLog();
                }
                return false;
              }
              // A silent NO_REPLY narration line must not render as a
              // commentary row. 11.5 stock intentionally forwards prepared
              // literals (locked by its compositor self-test), so the strip
              // lives here at the feishu hookup, not in the shared sanitize
              // primitive.
              const narrationText = payload.progressText ?? "";
              const bareNarration = stripInlineDirectiveTagsForDelivery(narrationText).text.trim();
              if (
                !bareNarration ||
                /^NO_REPLY$/iu.test(bareNarration.replace(/^[\s*_`~]+|[\s*_`~]+$/gu, "").trim())
              ) {
                return false;
              }
              processLog.record([
                {
                  ...(payload.itemId ? { id: `commentary:${payload.itemId}` } : {}),
                  text: `💬 ${bareNarration}`,
                  kind: "item",
                  label: "Commentary",
                },
              ]);
              startStreaming();
              flushProcessLog();
              return true;
            }
            // 11.5 stock: the model-wait line rides the dispatcher status line
            // (modelWaitLine) instead of the compositor item router.
            if (payload.kind === "model-wait") {
              if (payload.phase === "end" && !modelWaitLine) {
                return false;
              }
              modelWaitLine = payload.phase === "end" ? "" : (payload.progressText ?? "");
              if (!modelWaitLine && !buildCombinedStreamText(reasoningText, streamText)) {
                return discardStreamingPreview().then(() => false);
              }
              return updateStreamingStatusLine(statusLine, payload.phase !== "end");
            }
            // Non-preamble items flow through the SDK router: it filters
            // hideFromChannelProgress/suppressChannelProgress payloads and
            // retracts already-rendered lines for hidden updates.
            return progressCompositor.pushItemEvent(payload);
          }
        : undefined,
      onPlanUpdate: previewStreamingEnabled
        ? (payload: {
            phase?: string;
            steps?: AgentPlanStep[];
            explanation?: string;
            explanationFormat?: "plain";
          }) =>
            payload.phase === "update"
              ? progressCompositor.pushPlanProgress(payload.steps, {
                  explanation: payload.explanation,
                  explanationFormat: payload.explanationFormat,
                })
              : false
        : undefined,
      onApprovalEvent: previewStreamingEnabled
        ? (payload: {
            approvalId?: string;
            phase?: string;
            title?: string;
            command?: string;
            reason?: string;
            message?: string;
          }) => progressCompositor.pushApprovalEvent(payload)
        : undefined,
      onCommandOutput: previewStreamingEnabled
        ? (payload: {
            itemId?: string;
            toolCallId?: string;
            phase?: string;
            title?: string;
            name?: string;
            status?: string;
            exitCode?: number | null;
          }) => progressCompositor.pushCommandOutputEvent(payload)
        : undefined,
      onPatchSummary: previewStreamingEnabled
        ? (payload: {
            itemId?: string;
            toolCallId?: string;
            phase?: string;
            title?: string;
            name?: string;
            added?: string[];
            modified?: string[];
            deleted?: string[];
            summary?: string;
          }) => progressCompositor.pushPatchEvent(payload)
        : undefined,
      onAssistantMessageStart: previewStreamingEnabled
        ? (assistantMessageIndex?: number) => {
            // Snapshots cover one assistant message. Freeze earlier prose at the
            // source boundary so tool continuations cannot replace it.
            snapshotBaseText = streamText ? `${streamText}\n\n` : "";
            if (assistantMessageIndex !== undefined) {
              snapshotPrefixLengths.set(assistantMessageIndex, snapshotBaseText.length);
            }
            lastPartial = "";
            previewText = "";
            previewBlockOffset = 0;
            modelWaitLine = "";
            progressCompositor.beginAssistantMessage();
            return updateStreamingStatusLine("", false);
          }
        : undefined,
      onCompactionStart: previewStreamingEnabled
        ? () =>
            progressCompositor.pushToolProgress(buildFeishuCompactionProgressLine("start"), {
              startImmediately: true,
              flush: true,
            })
        : undefined,
      onCompactionEnd: previewStreamingEnabled
        ? (payload?: { completed?: boolean }) =>
            progressCompositor.pushToolProgress(
              buildFeishuCompactionProgressLine(
                payload?.completed === false ? "incomplete" : "complete",
              ),
              { startImmediately: true, flush: true },
            )
        : undefined,
    },
    ensureNoVisibleReplyFallback,
    getVisibleReplyState: () => ({
      visibleReplySent,
      skippedFinalReason:
        replyOutcome?.kind === "skipped" || replyOutcome?.kind === "suppressed"
          ? replyOutcome.reason
          : null,
    }),
  };
}
