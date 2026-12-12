// Desktop notifications: polls the signed-in account's open events and shows
// each one once per browser. Failures go to the console and to the page.
(function () {
  "use strict";

  var ENDPOINT = "/notifications/current";
  var INTERVAL_MS = 30000;
  var STORAGE_KEY = "claude-run.notified-events";
  var BANNER_ID = "notifications-error";

  function report(message, cause) {
    console.error("notifications: " + message, cause === undefined ? "" : cause);
    var banner = document.getElementById(BANNER_ID);
    if (!banner) {
      banner = document.createElement("div");
      banner.id = BANNER_ID;
      banner.setAttribute("role", "alert");
      banner.style.cssText =
        "position:fixed;bottom:0;left:0;right:0;padding:8px 12px;" +
        "background:#7a1f1f;color:#fff;font:14px sans-serif;z-index:9999";
      document.body.appendChild(banner);
    }
    banner.textContent = "Desktop notifications failed: " + message;
  }

  function clearReport() {
    var banner = document.getElementById(BANNER_ID);
    if (banner) {
      banner.remove();
    }
  }

  function loadShown() {
    var raw = window.localStorage.getItem(STORAGE_KEY);
    if (raw === null) {
      return [];
    }
    var parsed = JSON.parse(raw);
    if (!Array.isArray(parsed)) {
      throw new Error("stored event list is not an array");
    }
    return parsed;
  }

  function checkShape(events) {
    if (!Array.isArray(events)) {
      throw new Error("response is not a list of events");
    }
    events.forEach(function (event) {
      if (
        typeof event.id !== "number" ||
        typeof event.kind !== "string" ||
        typeof event.message !== "string"
      ) {
        throw new Error("unexpected event shape: " + JSON.stringify(event));
      }
    });
  }

  function show(events) {
    var shown = loadShown();
    var granted = "Notification" in window && Notification.permission === "granted";
    if (granted) {
      events.forEach(function (event) {
        if (shown.indexOf(event.id) === -1) {
          new Notification("claude-run", {
            body: event.message,
            tag: "claude-run-event-" + event.id,
          });
          shown.push(event.id);
        }
      });
    }
    // Keep only ids still open so the stored list stays bounded.
    var open = events.map(function (event) {
      return event.id;
    });
    var kept = shown.filter(function (id) {
      return open.indexOf(id) !== -1;
    });
    window.localStorage.setItem(STORAGE_KEY, JSON.stringify(kept));
  }

  function poll() {
    return fetch(ENDPOINT, { credentials: "same-origin", cache: "no-store" })
      .then(function (response) {
        if (!response.ok) {
          return response.text().then(function (text) {
            throw new Error("HTTP " + response.status + ": " + text);
          });
        }
        return response.json();
      })
      .then(function (events) {
        checkShape(events);
        show(events);
        clearReport();
      })
      .catch(function (error) {
        report(error.message, error);
      });
  }

  poll();
  window.setInterval(poll, INTERVAL_MS);
})();
