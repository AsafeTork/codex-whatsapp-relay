import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import { WhatsAppStore, extractMessageRelations } from "./store.mjs";

test("indexes explicit mentions, quoted replies, and reverse reply links", async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "whatsapp-store-test-"));
  const store = new WhatsAppStore(path.join(dir, "store.json"));
  try {
    await store.load();
    store.ingestMessage({
      key: { remoteJid: "room@g.us", id: "m1", participant: "alice@s.whatsapp.net" },
      messageTimestamp: 100,
      message: { conversation: "Chegou o relatório" }
    });
    store.ingestMessage({
      key: { remoteJid: "room@g.us", id: "m2", participant: "bob@s.whatsapp.net" },
      messageTimestamp: 101,
      message: { extendedTextMessage: { text: "@Ana, veja isso", contextInfo: {
        mentionedJid: ["Ana@s.whatsapp.net"], stanzaId: "m1",
        participant: "alice@s.whatsapp.net", quotedMessage: { conversation: "Chegou o relatório" }
      } } }
    });

    assert.deepEqual(store.getMessageRelations("m2").message.mentionedJids, ["ana@s.whatsapp.net"]);
    assert.equal(store.getMessageRelations("m2").replyTo.id, "m1");
    assert.equal(store.getMessageRelations("m2").message.quotedText, "Chegou o relatório");
    assert.equal(store.getMessageRelations("m1").replies[0].id, "m2");
    assert.equal(store.findMentions("ANA@s.whatsapp.net")[0].id, "m2");
  } finally {
    clearTimeout(store.pendingSave);
    await fs.rm(dir, { recursive: true, force: true });
  }
});

test("extracts relationship context and media metadata from image messages", async () => {
  const relation = extractMessageRelations({ imageMessage: { caption: "Confira", contextInfo: {
    mentionedJid: ["person@s.whatsapp.net"]
  } } });
  assert.deepEqual(relation.mentionedJids, ["person@s.whatsapp.net"]);
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "whatsapp-store-test-"));
  const store = new WhatsAppStore(path.join(dir, "store.json"));
  try {
    store.ingestMessage({ key: { remoteJid: "room@g.us", id: "image" }, message: {
      imageMessage: { mimetype: "image/jpeg", fileLength: 1234, caption: "Confira" }
    } });
    assert.deepEqual(store.getMessages("room@g.us", 1)[0].media, {
      type: "image", mimetype: "image/jpeg", fileName: null, fileLength: 1234,
      seconds: null, ptt: false, caption: "Confira"
    });
  } finally {
    clearTimeout(store.pendingSave);
    await fs.rm(dir, { recursive: true, force: true });
  }
});

test("rebuilds relation indexes from the persisted message cache", async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "whatsapp-store-test-"));
  const filePath = path.join(dir, "store.json");
  try {
    await fs.writeFile(filePath, JSON.stringify({ messages: { "room@g.us": [
      { id: "saved", chatId: "room@g.us", timestamp: 10, mentionedJids: ["person@s.whatsapp.net"] }
    ] } }));
    const store = new WhatsAppStore(filePath);
    await store.load();
    assert.equal(store.findMentions("person@s.whatsapp.net")[0].id, "saved");
  } finally {
    await fs.rm(dir, { recursive: true, force: true });
  }
});

test("merges concurrent store snapshots instead of overwriting another process's messages", async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "whatsapp-store-merge-"));
  const filePath = path.join(dir, "store.json");
  const first = new WhatsAppStore(filePath);
  const second = new WhatsAppStore(filePath);
  try {
    await Promise.all([first.load(), second.load()]);
    first.ingestMessage({ key: { remoteJid: "history@g.us", id: "older-1" },
      messageTimestamp: 10, message: { conversation: "older history" } });
    clearTimeout(first.pendingSave);
    first.pendingSave = null;
    await first.save();

    second.upsertChat({ id: "another@g.us", subject: "Another group" });
    clearTimeout(second.pendingSave);
    second.pendingSave = null;
    await second.save();

    const verify = new WhatsAppStore(filePath);
    await verify.load();
    assert.equal(verify.getMessageCount("history@g.us"), 1);
    assert.equal(verify.data.chats["another@g.us"].name, "Another group");
  } finally {
    clearTimeout(first.pendingSave);
    clearTimeout(second.pendingSave);
    await fs.rm(dir, { recursive: true, force: true });
  }
});
