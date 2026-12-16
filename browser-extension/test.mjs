import { test } from "node:test";
import assert from "node:assert/strict";
import { makeExport, isChatTab, CHAT_URL } from "./session.mjs";

const cookie = (name, value, options = {}) => ({name, value, domain: ".reddit.com", path: "/", ...options});

test("export is constrained to an active normal Reddit Chat tab", () => {
  assert.equal(isChatTab({id: 3, url: CHAT_URL}), true);
  assert.equal(isChatTab({id: 3, url: CHAT_URL, incognito: true}), false);
  assert.equal(isChatTab({id: 3, url: "https://www.reddit.com.evil.example/chat/"}), false);
  assert.equal(isChatTab({id: 3, url: "https://www.reddit.com/r/test/"}), false);
});

test("retains HttpOnly and session cookies, orders paths and rejects unrelated domains", () => {
  const result = makeExport([
    cookie("reddit_session", "fake", {httpOnly: true, session: true}),
    cookie("token_v2", "fake-chat", {path: "/chat"}),
    cookie("token_v2", "fake-root"),
    cookie("unrelated", "fake", {domain: ".example.com"}),
    cookie("other", "fake", {path: "/ch"}),
    cookie("old", "fake", {expirationDate: 1}),
    cookie("partitioned", "fake", {partitionKey: {topLevelSite: "https://other.example"}})
  ]);
  assert.equal(result.origin, CHAT_URL);
  assert.equal(result.cookie_header, "token_v2=fake-chat; reddit_session=fake; token_v2=fake-root");
});

test("does not mix isolated login contexts", () => {
  assert.throws(() => makeExport([
    cookie("reddit_session", "a"),
    cookie("reddit_session", "b", {firstPartyDomain: "reddit.com"})
  ]), /Several isolated/);
  const result = makeExport([
    cookie("reddit_session", "b", {firstPartyDomain: "reddit.com"}),
    cookie("csrf_token", "matching", {firstPartyDomain: "reddit.com"}),
    cookie("csrf_token", "unrelated")
  ]);
  assert.equal(result.cookie_header, "reddit_session=b; csrf_token=matching");
});

test("refuses exports without a login and strips malformed cookie pairs", () => {
  assert.throws(() => makeExport([cookie("csrf_token", "a")]), /No Reddit login/);
  assert.equal(makeExport([
    cookie("reddit_session", "fake"),
    cookie("bad", "x\r\nFake: injected")
  ]).cookie_header, "reddit_session=fake");
});
