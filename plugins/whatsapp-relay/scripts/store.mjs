import fs from "node:fs/promises";
import path from "node:path";
import { randomUUID } from "node:crypto";

const DEFAULT_MAX_MESSAGES_PER_CHAT = 200;

function emptyStore() {
  return {
    meta: {
      updatedAt: null,
      lastConnection: null,
      messageLimitByChat: {}
    },
    chats: {},
    contacts: {},
    messages: {}
  };
}

function processIsRunning(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return error?.code === "EPERM";
  }
}

async function acquireStoreLock(filePath, timeoutMs = 10_000) {
  const lockPath = `${filePath}.lock`;
  const startedAt = Date.now();
  await fs.mkdir(path.dirname(filePath), { recursive: true });

  while (Date.now() - startedAt < timeoutMs) {
    try {
      await fs.mkdir(lockPath);
      await fs.writeFile(
        path.join(lockPath, "owner.json"),
        JSON.stringify({ pid: process.pid, at: new Date().toISOString() })
      );
      return () => fs.rm(lockPath, { recursive: true, force: true });
    } catch (error) {
      if (error?.code !== "EEXIST") throw error;

      let owner = null;
      try {
        owner = JSON.parse(await fs.readFile(path.join(lockPath, "owner.json"), "utf8"));
      } catch {}

      let stale = owner?.pid ? !processIsRunning(owner.pid) : false;
      if (!owner?.pid) {
        try {
          stale = Date.now() - (await fs.stat(lockPath)).mtimeMs > 30_000;
        } catch (statError) {
          if (statError?.code === "ENOENT") continue;
        }
      }
      if (stale) {
        await fs.rm(lockPath, { recursive: true, force: true }).catch(() => {});
        continue;
      }
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
  }

  throw new Error(`Timed out waiting for WhatsApp cache lock: ${filePath}`);
}

function timestampOf(value) {
  const time = Date.parse(value?.updatedAt ?? "");
  return Number.isFinite(time) ? time : 0;
}

function mergeNamedRecords(diskRecords = {}, localRecords = {}) {
  const result = { ...diskRecords };
  for (const [id, local] of Object.entries(localRecords)) {
    const disk = result[id];
    if (!disk) {
      result[id] = local;
      continue;
    }

    const newer = timestampOf(local) >= timestampOf(disk) ? local : disk;
    const older = newer === local ? disk : local;
    result[id] = { ...older, ...newer };
    if (Array.isArray(disk.labels) || Array.isArray(local.labels)) {
      result[id].labels = [...new Set([...(disk.labels ?? []), ...(local.labels ?? [])])].sort();
    }
    if (disk.unreadCount !== undefined || local.unreadCount !== undefined) {
      result[id].unreadCount = Math.max(disk.unreadCount ?? 0, local.unreadCount ?? 0);
    }

    const diskLast = disk.lastMessageTimestamp ?? disk.timestamp ?? 0;
    const localLast = local.lastMessageTimestamp ?? local.timestamp ?? 0;
    if (diskLast > localLast) {
      for (const key of ["lastMessageTimestamp", "lastMessageText", "lastMessageType"]) {
        if (disk[key] !== undefined) result[id][key] = disk[key];
      }
    }
  }
  return result;
}

function mergeMessages(diskMessages = {}, localMessages = {}, limits = {}) {
  const result = {};
  const chatIds = new Set([...Object.keys(diskMessages), ...Object.keys(localMessages)]);
  for (const chatId of chatIds) {
    const byId = new Map();
    for (const message of [...(diskMessages[chatId] ?? []), ...(localMessages[chatId] ?? [])]) {
      const key = message.id ?? `${message.timestamp ?? 0}:${message.participant ?? ""}:${message.text ?? ""}`;
      const previous = byId.get(key);
      if (!previous) {
        byId.set(key, message);
        continue;
      }

      const merged = { ...previous, ...message };
      merged.mentionedJids = [...new Set([...(previous.mentionedJids ?? []), ...(message.mentionedJids ?? [])])];
      for (const field of ["replyToMessageId", "replyToParticipantJid", "quotedText", "media"]) {
        merged[field] = message[field] ?? previous[field] ?? null;
      }
      byId.set(key, merged);
    }

    const messages = [...byId.values()].sort((a, b) => (a.timestamp ?? 0) - (b.timestamp ?? 0));
    result[chatId] = messages.slice(-Math.max(200, limits[chatId] ?? 0, messages.length));
  }
  return result;
}

async function readStoreSnapshot(filePath) {
  try {
    return JSON.parse(await fs.readFile(filePath, "utf8"));
  } catch (error) {
    if (error?.code === "ENOENT") return emptyStore();
    throw error;
  }
}

function mergeStoreSnapshots(disk, local) {
  const diskLimits = disk.meta?.messageLimitByChat ?? {};
  const localLimits = local.meta?.messageLimitByChat ?? {};
  const limits = {};
  for (const chatId of new Set([...Object.keys(diskLimits), ...Object.keys(localLimits)])) {
    limits[chatId] = Math.max(diskLimits[chatId] ?? 0, localLimits[chatId] ?? 0);
  }

  return {
    ...disk,
    ...local,
    meta: { ...disk.meta, ...local.meta, messageLimitByChat: limits },
    chats: mergeNamedRecords(disk.chats, local.chats),
    contacts: mergeNamedRecords(disk.contacts, local.contacts),
    messages: mergeMessages(disk.messages, local.messages, limits)
  };
}

function normalizeTimestamp(value) {
  if (value === undefined || value === null) {
    return null;
  }

  if (typeof value === "number") {
    return value;
  }

  if (typeof value === "bigint") {
    return Number(value);
  }

  if (typeof value === "object") {
    if (typeof value.low === "number") {
      return value.low;
    }

    if (typeof value.toNumber === "function") {
      return value.toNumber();
    }
  }

  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : null;
}

export function unwrapMessage(message) {
  if (!message) {
    return null;
  }

  if (message.ephemeralMessage?.message) {
    return unwrapMessage(message.ephemeralMessage.message);
  }

  if (message.viewOnceMessage?.message) {
    return unwrapMessage(message.viewOnceMessage.message);
  }

  if (message.viewOnceMessageV2?.message) {
    return unwrapMessage(message.viewOnceMessageV2.message);
  }

  if (message.documentWithCaptionMessage?.message) {
    return unwrapMessage(message.documentWithCaptionMessage.message);
  }

  return message;
}

export function extractMessageText(message) {
  const payload = unwrapMessage(message);
  if (!payload) {
    return "";
  }

  if (typeof payload.conversation === "string") {
    return payload.conversation;
  }

  if (typeof payload.extendedTextMessage?.text === "string") {
    return payload.extendedTextMessage.text;
  }

  if (typeof payload.imageMessage?.caption === "string") {
    return payload.imageMessage.caption;
  }

  if (typeof payload.videoMessage?.caption === "string") {
    return payload.videoMessage.caption;
  }

  if (typeof payload.documentMessage?.caption === "string") {
    return payload.documentMessage.caption;
  }

  if (typeof payload.buttonsResponseMessage?.selectedDisplayText === "string") {
    return payload.buttonsResponseMessage.selectedDisplayText;
  }

  if (typeof payload.listResponseMessage?.title === "string") {
    return payload.listResponseMessage.title;
  }

  if (typeof payload.templateButtonReplyMessage?.selectedDisplayText === "string") {
    return payload.templateButtonReplyMessage.selectedDisplayText;
  }

  if (typeof payload.pollCreationMessage?.name === "string") {
    return payload.pollCreationMessage.name;
  }

  const firstKey = Object.keys(payload)[0];
  return firstKey ? `[${firstKey}]` : "";
}

export function extractMessageType(message) {
  const payload = unwrapMessage(message);
  if (!payload) {
    return "unknown";
  }

  return Object.keys(payload)[0] ?? "unknown";
}

export function extractAudioMessage(message) {
  const payload = unwrapMessage(message);
  if (!payload?.audioMessage) {
    return null;
  }

  return payload.audioMessage;
}

function collectContextInfo(value, result = []) {
  if (!value || typeof value !== "object") return result;
  if (Array.isArray(value)) {
    for (const item of value) collectContextInfo(item, result);
    return result;
  }
  if (value.contextInfo && typeof value.contextInfo === "object") {
    result.push(value.contextInfo);
  }
  for (const [key, child] of Object.entries(value)) {
    if (key !== "contextInfo" && child && typeof child === "object") {
      collectContextInfo(child, result);
    }
  }
  return result;
}

function normalizeJid(value) {
  return typeof value === "string" ? value.trim().toLowerCase() : null;
}

export function extractMessageRelations(message) {
  const contexts = collectContextInfo(unwrapMessage(message));
  const mentionedJids = [...new Set(contexts.flatMap((context) =>
    (context.mentionedJid ?? []).map(normalizeJid).filter(Boolean)
  ))];
  const reply = contexts.find((context) => context.stanzaId);
  const quotedText = reply?.quotedMessage ? extractMessageText(reply.quotedMessage) : null;
  return {
    mentionedJids,
    replyToMessageId: reply?.stanzaId ?? null,
    replyToParticipantJid: normalizeJid(reply?.participant),
    quotedText: quotedText && !quotedText.startsWith("[") ? quotedText : null
  };
}

function extractMediaMetadata(message) {
  const payload = unwrapMessage(message) ?? {};
  const type = Object.keys(payload)[0] ?? "unknown";
  const media = payload.imageMessage ?? payload.videoMessage ?? payload.audioMessage ??
    payload.documentMessage ?? payload.stickerMessage;
  if (!media) return null;
  return {
    type: type.replace(/Message$/, ""),
    mimetype: media.mimetype ?? null,
    fileName: media.fileName ?? null,
    fileLength: normalizeTimestamp(media.fileLength),
    seconds: media.seconds ?? null,
    ptt: Boolean(media.ptt),
    caption: media.caption ?? null
  };
}

function preferredChatName(chat, contact) {
  return (
    chat.name ||
    chat.subject ||
    chat.pushName ||
    contact?.name ||
    contact?.notify ||
    contact?.verifiedName ||
    chat.id
  );
}

export class WhatsAppStore {
  constructor(filePath) {
    this.filePath = filePath;
    this.data = emptyStore();
    this.pendingSave = null;
    this.messageById = new Map();
    this.repliesById = new Map();
    this.mentionsByJid = new Map();
  }

  async load() {
    try {
      const raw = await fs.readFile(this.filePath, "utf8");
      const parsed = JSON.parse(raw);
      this.data = {
        ...emptyStore(),
        ...parsed,
        meta: {
          ...emptyStore().meta,
          ...(parsed.meta ?? {}),
          messageLimitByChat: parsed.meta?.messageLimitByChat ?? {}
        },
        chats: parsed.chats ?? {},
        contacts: parsed.contacts ?? {},
        messages: parsed.messages ?? {}
      };
      this.rebuildRelationIndexes();
    } catch (error) {
      if (error?.code !== "ENOENT") {
        throw error;
      }
    }
  }

  rebuildRelationIndexes() {
    this.messageById.clear();
    this.repliesById.clear();
    this.mentionsByJid.clear();
    for (const messages of Object.values(this.data.messages)) {
      for (const message of messages) this.indexMessageRelations(message);
    }
  }

  indexMessageRelations(message) {
    if (!message?.id) return;
    this.messageById.set(message.id, message);
    if (message.replyToMessageId) {
      const replies = this.repliesById.get(message.replyToMessageId) ?? [];
      if (!replies.some((item) => item.id === message.id)) replies.push(message);
      this.repliesById.set(message.replyToMessageId, replies);
    }
    for (const jid of message.mentionedJids ?? []) {
      const key = normalizeJid(jid);
      if (!key) continue;
      const mentions = this.mentionsByJid.get(key) ?? [];
      if (!mentions.some((item) => item.id === message.id)) mentions.push(message);
      this.mentionsByJid.set(key, mentions);
    }
  }

  unindexMessageRelations(message) {
    if (!message?.id) return;
    this.messageById.delete(message.id);
    if (message.replyToMessageId) {
      const replies = (this.repliesById.get(message.replyToMessageId) ?? []).filter((item) => item.id !== message.id);
      if (replies.length) this.repliesById.set(message.replyToMessageId, replies);
      else this.repliesById.delete(message.replyToMessageId);
    }
    for (const jid of message.mentionedJids ?? []) {
      const key = normalizeJid(jid);
      const mentions = (this.mentionsByJid.get(key) ?? []).filter((item) => item.id !== message.id);
      if (mentions.length) this.mentionsByJid.set(key, mentions);
      else this.mentionsByJid.delete(key);
    }
  }

  async save() {
    const releaseLock = await acquireStoreLock(this.filePath);
    const temporary = `${this.filePath}.${randomUUID()}.tmp`;
    try {
      this.data = mergeStoreSnapshots(await readStoreSnapshot(this.filePath), this.data);
      this.data.meta.updatedAt = new Date().toISOString();
      await fs.writeFile(temporary, JSON.stringify(this.data, null, 2), { flag: "wx", mode: 0o600 });
      await fs.rename(temporary, this.filePath);
      this.rebuildRelationIndexes();
    } finally {
      try {
        await fs.unlink(temporary).catch((error) => {
          if (error.code !== "ENOENT") throw error;
        });
      } finally {
        await releaseLock();
      }
    }
  }

  scheduleSave() {
    if (this.pendingSave) {
      clearTimeout(this.pendingSave);
    }

    this.pendingSave = setTimeout(() => {
      this.pendingSave = null;
      this.save().catch((error) => {
        console.error("failed to save WhatsApp store", error);
      });
    }, 300);
  }

  updateMeta(partial) {
    this.data.meta = {
      ...this.data.meta,
      ...partial
    };
    this.scheduleSave();
  }

  getMessageLimit(chatId) {
    return this.data.meta.messageLimitByChat?.[chatId] ?? DEFAULT_MAX_MESSAGES_PER_CHAT;
  }

  ensureMessageCapacity(chatId, minimumLimit) {
    if (!chatId) {
      return;
    }

    const nextLimit = Math.max(this.getMessageLimit(chatId), minimumLimit);
    if (nextLimit === this.getMessageLimit(chatId)) {
      return;
    }

    this.data.meta.messageLimitByChat = {
      ...(this.data.meta.messageLimitByChat ?? {}),
      [chatId]: nextLimit
    };
    this.scheduleSave();
  }

  upsertContact(contact) {
    if (!contact?.id) {
      return;
    }

    this.data.contacts[contact.id] = {
      ...(this.data.contacts[contact.id] ?? {}),
      id: contact.id,
      name: contact.name ?? this.data.contacts[contact.id]?.name ?? null,
      notify: contact.notify ?? this.data.contacts[contact.id]?.notify ?? null,
      verifiedName:
        contact.verifiedName ?? this.data.contacts[contact.id]?.verifiedName ?? null,
      updatedAt: new Date().toISOString()
    };

    this.scheduleSave();
  }

  upsertChat(chat) {
    if (!chat?.id) {
      return;
    }

    const existing = this.data.chats[chat.id] ?? {};
    const contact = this.data.contacts[chat.id];
    const normalized = {
      ...existing,
      id: chat.id,
      name:
        chat.name ??
        chat.subject ??
        existing.name ??
        contact?.name ??
        contact?.notify ??
        null,
      archived: chat.archived ?? existing.archived ?? false,
      unreadCount: chat.unreadCount ?? existing.unreadCount ?? 0,
      timestamp:
        normalizeTimestamp(
          chat.conversationTimestamp ??
            chat.lastMessageRecvTimestamp ??
            chat.lastMsgTimestamp ??
            chat.timestamp
        ) ?? existing.timestamp ?? null,
      isGroup: chat.id.endsWith("@g.us"),
      updatedAt: new Date().toISOString()
    };

    normalized.displayName = preferredChatName(normalized, contact);
    this.data.chats[chat.id] = normalized;
    this.scheduleSave();
  }

  ingestHistory(history = {}) {
    for (const contact of history.contacts ?? []) {
      this.upsertContact(contact);
    }

    for (const chat of history.chats ?? []) {
      this.upsertChat(chat);
    }

    for (const message of history.messages ?? []) {
      this.ingestMessage(message, {
        incrementUnread: false
      });
    }
  }

  ingestMessage(message, { incrementUnread = true } = {}) {
    const remoteJid = message?.key?.remoteJid;
    if (!remoteJid) {
      return;
    }

    const timestamp = normalizeTimestamp(message.messageTimestamp);
    const messageEntry = {
      id: message.key?.id ?? `${remoteJid}:${timestamp ?? Date.now()}`,
      chatId: remoteJid,
      participant: message.key?.participant ?? null,
      fromMe: Boolean(message.key?.fromMe),
      pushName: message.pushName ?? null,
      timestamp,
      text: extractMessageText(message.message),
      messageType: extractMessageType(message.message),
      ...extractMessageRelations(message.message),
      media: extractMediaMetadata(message.message)
    };

    const list = this.data.messages[remoteJid] ?? [];
    const existingIndex = list.findIndex((item) => item.id === messageEntry.id);

    let evicted = [];
    if (existingIndex >= 0) {
      this.unindexMessageRelations(list[existingIndex]);
      list[existingIndex] = {
        ...list[existingIndex],
        ...messageEntry
      };
    } else {
      list.push(messageEntry);
    }

    list.sort((a, b) => (a.timestamp ?? 0) - (b.timestamp ?? 0));
    const retained = list.slice(-this.getMessageLimit(remoteJid));
    evicted = list.slice(0, Math.max(0, list.length - retained.length));
    for (const oldMessage of evicted) this.unindexMessageRelations(oldMessage);
    this.data.messages[remoteJid] = retained;
    this.indexMessageRelations(messageEntry);

    const currentChat = this.data.chats[remoteJid] ?? {
      id: remoteJid,
      isGroup: remoteJid.endsWith("@g.us")
    };
    const currentLastTimestamp =
      currentChat.lastMessageTimestamp ?? currentChat.timestamp ?? null;
    const shouldUpdateLastMessage =
      currentLastTimestamp === null ||
      (messageEntry.timestamp ?? 0) >= currentLastTimestamp;

    const contact = this.data.contacts[remoteJid];
    this.data.chats[remoteJid] = {
      ...currentChat,
      displayName: preferredChatName(currentChat, contact),
      name:
        currentChat.name ??
        message.pushName ??
        contact?.name ??
        contact?.notify ??
        null,
      ...(shouldUpdateLastMessage
        ? {
            lastMessageText: messageEntry.text,
            lastMessageType: messageEntry.messageType,
            lastMessageTimestamp: messageEntry.timestamp
          }
        : {}),
      unreadCount:
        incrementUnread && !messageEntry.fromMe
          ? (currentChat.unreadCount ?? 0) + 1
          : currentChat.unreadCount ?? 0,
      updatedAt: new Date().toISOString()
    };

    this.scheduleSave();
  }

  listChats({ limit = 20, query, unreadOnly = false } = {}) {
    const normalizedQuery = query?.trim().toLowerCase();
    const chats = Object.values(this.data.chats)
      .map((chat) => ({
        ...chat,
        displayName: preferredChatName(chat, this.data.contacts[chat.id])
      }))
      .filter((chat) => {
        if (unreadOnly && !(chat.unreadCount > 0)) {
          return false;
        }

        if (!normalizedQuery) {
          return true;
        }

        const haystack = [
          chat.id,
          chat.displayName,
          chat.name,
          this.data.contacts[chat.id]?.name,
          this.data.contacts[chat.id]?.notify
        ]
          .filter(Boolean)
          .join(" ")
          .toLowerCase();

        return haystack.includes(normalizedQuery);
      })
      .sort(
        (a, b) =>
          (b.lastMessageTimestamp ?? b.timestamp ?? 0) -
          (a.lastMessageTimestamp ?? a.timestamp ?? 0)
      );

    return chats.slice(0, limit);
  }

  getMessages(chatId, limit = 20) {
    const messages = this.data.messages[chatId] ?? [];
    return messages.slice(-limit).sort((a, b) => (a.timestamp ?? 0) - (b.timestamp ?? 0));
  }

  getMessageCount(chatId) {
    return (this.data.messages[chatId] ?? []).length;
  }

  getMessageRelations(messageId) {
    const message = this.messageById.get(messageId) ?? null;
    if (!message) return null;
    return {
      message,
      replyTo: message.replyToMessageId ? this.messageById.get(message.replyToMessageId) ?? null : null,
      replies: [...(this.repliesById.get(messageId) ?? [])].sort((a, b) => (a.timestamp ?? 0) - (b.timestamp ?? 0)),
      mentionedMessages: (message.mentionedJids ?? []).flatMap((jid) =>
        this.mentionsByJid.get(normalizeJid(jid)) ?? []
      ).filter((item, index, all) => item.id !== message.id && all.findIndex((candidate) => candidate.id === item.id) === index)
    };
  }

  findMentions(jid, { limit = 50 } = {}) {
    return [...(this.mentionsByJid.get(normalizeJid(jid)) ?? [])]
      .sort((a, b) => (b.timestamp ?? 0) - (a.timestamp ?? 0)).slice(0, limit);
  }

  getOldestMessage(chatId) {
    const messages = this.data.messages[chatId] ?? [];
    if (!messages.length) {
      return null;
    }

    return messages[0];
  }

  resolveChat({ chatId, chatName }) {
    if (chatId) {
      const exact = this.data.chats[chatId];
      if (exact) {
        return {
          match: exact,
          candidates: [exact]
        };
      }

      return {
        match: null,
        candidates: []
      };
    }

    const query = chatName?.trim().toLowerCase();
    if (!query) {
      return {
        match: null,
        candidates: []
      };
    }

    const candidates = this.listChats({ limit: 50, query });
    const exact = candidates.find((chat) => {
      const names = [
        chat.id,
        chat.displayName,
        chat.name,
        this.data.contacts[chat.id]?.name,
        this.data.contacts[chat.id]?.notify
      ]
        .filter(Boolean)
        .map((value) => value.toLowerCase());

      return names.includes(query);
    });

    if (exact) {
      return {
        match: exact,
        candidates
      };
    }

    return {
      match: candidates.length === 1 ? candidates[0] : null,
      candidates
    };
  }
}
