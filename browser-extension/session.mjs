export const CHAT_URL = "https://www.reddit.com/chat/";

export function isChatTab(tab) {
  try {
    const url = new URL(tab.url);
    return !tab.incognito && Number.isInteger(tab.id) &&
      url.origin === "https://www.reddit.com" &&
      (url.pathname === "/chat" || url.pathname.startsWith("/chat/"));
  } catch {
    return false;
  }
}

// Never combine different first-party contexts or partitioned cookies.
export function makeExport(cookies) {
  const groups = new Map();
  for (const cookie of cookies) {
    const domain = String(cookie.domain).replace(/^\./, "");
    if (domain !== "reddit.com" && domain !== "www.reddit.com") continue;
    if (cookie.partitionKey) continue;
    const context = cookie.firstPartyDomain || "";
    if (!["", "reddit.com", "www.reddit.com"].includes(context)) continue;
    if (cookie.expirationDate != null && cookie.expirationDate <= Date.now() / 1000) continue;
    const path = cookie.path || "/";
    if (path !== "/chat/" && !("/chat/".startsWith(path) && (path.endsWith("/") || "/chat/"[path.length] === "/"))) continue;
    if (!cookie.name || /[=;\r\n\0]/.test(cookie.name) || /[;\r\n\0]/.test(cookie.value)) continue;
    if (!groups.has(context)) groups.set(context, []);
    groups.get(context).push(cookie);
  }
  const eligible = [...groups.values()].filter(list =>
    list.some(cookie => cookie.name === "reddit_session" && cookie.value));
  if (eligible.length !== 1) {
    throw new Error(eligible.length === 0
      ? "No Reddit login found in this browser context. Sign in to Reddit Chat and retry."
      : "Several isolated Reddit sessions match. Use an unambiguous browser context.");
  }
  // The browser API already sorts equal-length paths by creation order.
  const selected = eligible[0].sort((a, b) => b.path.length - a.path.length);
  const cookieHeader = selected.map(cookie => cookie.name + "=" + cookie.value).join("; ");
  if (cookieHeader.length > 65536) throw new Error("Session is too large to import safely.");
  return {
    format: "reddit2tg-session-v1",
    origin: CHAT_URL,
    cookie_header: cookieHeader
  };
}
