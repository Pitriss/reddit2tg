import { CHAT_URL, isChatTab, makeExport } from "./session.mjs";

const api = globalThis.browser ?? globalThis.chrome;
const button = document.getElementById("export");
const status = document.getElementById("status");

button.addEventListener("click", async () => {
  button.disabled = true;
  status.textContent = "Checking the active Reddit Chat tab...";
  try {
    const [tab] = await api.tabs.query({active: true, currentWindow: true});
    if (!tab || !isChatTab(tab)) {
      status.textContent = "Open https://www.reddit.com/chat/ in a normal window and log in first.";
      return;
    }
    const stores = await api.cookies.getAllCookieStores();
    const store = stores.find(item => item.tabIds.includes(tab.id));
    if (!store) {
      status.textContent = "Cannot identify this tab's cookie store. Export cancelled.";
      return;
    }
    const query = {url: CHAT_URL, storeId: store.id};
    // Firefox first-party isolation requires firstPartyDomain when enabled.
    // The export builder rejects ambiguous first-party contexts.
    if (navigator.userAgent.includes("Firefox/")) query.firstPartyDomain = null;
    const cookies = await api.cookies.getAll(query);
    let data;
    try {
      data = makeExport(cookies);
    } catch (error) {
      status.textContent = error.message;
      return;
    }
    const blob = new Blob([JSON.stringify(data)], {type: "application/json"});
    const url = URL.createObjectURL(blob);
    try {
      await api.downloads.download({
        url,
        filename: "reddit2tg-session.json",
        saveAs: true,
        conflictAction: "uniquify"
      });
      status.textContent = "Export requested. Complete the save dialog, then import the file on the server and delete the export.";
    } finally {
      // Keep the Blob URL alive while the browser starts its download.
      setTimeout(() => URL.revokeObjectURL(url), 30000);
    }
  } catch {
    // No browser API error or cookie value is written to the console or UI.
    status.textContent = "Export did not complete. Check extension permissions, the Reddit tab and the save dialog.";
  } finally {
    button.disabled = false;
  }
});
