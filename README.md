# Submit Queue for LeetCode

![LeetCode's "submitting too frequently" error vs. Submit Queue resubmitting automatically](store-assets/screenshot-problem.png)

Chrome extension that catches LeetCode's "submitting too frequently" rejection, queues the submission and resends it automatically once the cooldown ends. LeetCode's own UI then shows the verdict as usual.

A small panel in the bottom-right shows what's queued and a live countdown, with **Send now** and **Cancel**. Resubmitting the same problem while it's queued swaps in your latest code without restarting the countdown.

## Install

1. Open `chrome://extensions` and turn on Developer mode
2. Click "Load unpacked" and pick this folder

## Notes

- Content script runs in the page (MAIN world) and wraps `fetch` for `POST /problems/<slug>/submit/` only. Everything else passes through untouched
- On a throttle (HTTP 429 or a "too soon" error) the original request is held and replayed as-is. LeetCode allows one submit per clock-aligned 10s window and throttled tries don't count. The extension learns where the window boundary falls from the 429s and 200s it already sees (polling every 1s only the first time) and keeps it in `localStorage` (`lcsq.window`). After that a throttled submit is retried once, right as the next window opens. It gives up after 3 minutes
- Queued submissions don't persist across reloads; the page warns before leaving with a pending submission
- No permissions, nothing collected or sent anywhere besides LeetCode itself

Unofficial, not affiliated with LeetCode.
