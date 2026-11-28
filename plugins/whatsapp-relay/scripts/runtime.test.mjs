import test from "node:test";
import assert from "node:assert/strict";

import { toWhatsAppHistoryTimestampMs } from "./runtime.mjs";

test("converts WhatsApp message Unix seconds to history request milliseconds", () => {
  assert.equal(toWhatsAppHistoryTimestampMs(1_795_884_838), 1_795_884_838_000);
});

test("rejects missing or invalid WhatsApp history timestamps", () => {
  assert.throws(() => toWhatsAppHistoryTimestampMs(0), TypeError);
  assert.throws(() => toWhatsAppHistoryTimestampMs(Number.NaN), TypeError);
});
