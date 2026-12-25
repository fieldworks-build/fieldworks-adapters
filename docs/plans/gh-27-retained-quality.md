# Plan: Report old retained values as uncertain in mqtt-mcp

Issue: #27 · Status: done · Accepted: 2026-12-25

## Intent
A value the adapter has only from the broker's retained copy is reported as `uncertain`, not
as `good` and current. A topic that is publishing normally still reads `good`.

## Reproduced (2026-12-25, `main`, Mosquitto 2)
- `read_tag` on a topic nobody publishes to any more: `good`, stamped with the current time,
  returned in 0.0 s.
- `read_tag` on a topic published every 2 s also returned at once, with the retained copy.
- `scan` on a retained JSON payload with `"quality": "bad"` and a 2020 timestamp: `good`, stamped
  with the current time. `read_tag` got both right.
- **Not in the issue: overlapping scans spoil each other.** Two 5 s scans of the same pattern,
  the second starting 4.4 s after the first, both reported the topic published every 2 s as
  `retain: true`. Two causes:
  - All calls share one MQTT client. When the second scan subscribes, the broker sends the
    retained copies again, and they overwrite live values the first scan had already seen.
  - When the first scan finishes it unsubscribes the pattern, which cuts off the second.

  Today that only makes `retain` wrong. Once quality depends on it, healthy topics would read
  `uncertain` whenever calls overlap, so it has to be fixed here. waterworks-ai runs three
  specialists in parallel, each scanning `#`.

## Decisions (the issue's open questions)
- **Wait 3 s for a live message after a retained one**, then return the retained value as
  `uncertain`. A live message ends the wait at once. With no message at all, the 10 s timeout
  stays. The wait is a constant, not a parameter: the tool's inputs are defined by the spec.
- **`timestamp` stays the time of receipt** when the payload has none. MQTT 3.1.1 gives nothing
  better, and `uncertain` is what tells the reader not to trust it. The README says so.
- **A retained payload with a recent timestamp is still `uncertain`.** How recent is recent
  depends on the tag, which the adapter doesn't know. The payload's timestamp is passed on, so
  the reader can judge.

## Files that change
- `mqtt-mcp/src/connection.rs`
  - `ReceivedMessage::to_vqt()`: `parse_mqtt_payload()`, then `good` becomes `uncertain` if the
    message was retained. `uncertain` and `bad` stay as they are. The event loop's cache uses it.
  - `await_reading(rx, topic, timeout, live_wait)`: returns the first live message for the topic,
    or the retained one after `live_wait`, or nothing after `timeout`. It takes a channel
    receiver and durations, so tests need no broker.
  - `collect_latest(rx, duration)`: the loop `scan` and `get_topic_tree` now each carry. The
    latest message per topic wins, except that a retained one never replaces a live one.
  - `Subscriptions`: counts users of each topic filter. Every call still sends SUBSCRIBE, which
    is what makes the broker resend retained values. UNSUBSCRIBE goes out when the last user
    finishes. It is released on drop, so a cancelled call can't leave a filter subscribed.
- `mqtt-mcp/src/server.rs`
  - `read_tag`, `scan` and `get_topic_tree` use the above. `scan` entries take their quality and
    timestamp from the VQT and keep `retain`.
  - `read_tag`'s fallback to the cache no longer raises a `bad` value to `uncertain`.
  - The `read_tag` and `scan` descriptions, which the models read, say what `uncertain` means.
- `mqtt-mcp/src/connection/tests.rs`: tests first, then locked, as `fix-bug` requires.
- `mqtt-mcp/README.md`: a short section on retained values and quality.
- `CLAUDE.md`: the mqtt-mcp unit test count.

## Other repos
- **fieldworks-spec:** none required. It already defines `good` as current and `uncertain` as
  possibly stale. A sentence naming retained MQTT values would help; optional, not filed.
- **fieldworks-core:** none. `test-adapter` accepts any of the three qualities.
- **waterworks-ai:** none to keep working; nothing there reads `quality`. Two follow-ups after a
  release, not filed: tell specialists and single-agent mode what `uncertain` means, and update
  the installed mqtt-mcp.

## Order of work
1. Failing tests for each reproduced fault. They need the new functions to compile, so the first
   commit adds those with today's behaviour. Confirm the tests fail for the right reason, commit,
   lock.
2. `to_vqt()`, `await_reading()`, `collect_latest()`.
3. `Subscriptions`, then the three tools.
4. Rerun the reproduction against a real broker, then conformance.
5. Docs, `scripts/verify.sh`, unlock, review against `REVIEW.md`.

A release (1.0.8) is separate and yours to call.

## Risks
- **`read_tag` gets slower.** It returned at once on any retained topic. It now waits for the next
  publish, up to 3 s. A caller reading many quiet tags one by one feels this most; `scan` covers
  them in one call.
- **Devices that publish only on change, or less often than every 3 s, read `uncertain`** while
  healthy. That is accurate, since the adapter can't tell, but it is a visible change for such
  plants. The release notes should say so.
- **A lock held across an await, or a leaked count.** The count sits behind a standard mutex that
  is never held across an await. A test drops a call midway and checks the filter is released.
- **UNSUBSCRIBE sent on drop could fail if the client's queue is full.** The filter then stays
  subscribed: extra traffic, not wrong values.
- **Different filters that overlap** (`#` and one topic) still make the broker resend retained
  copies to everyone. `collect_latest()` and `await_reading()` both ignore a retained copy once
  a live value has arrived.

## Rejected alternatives
- **Add `retain` to the `read_tag` result:** changes the five-field envelope across the spec, core
  and every adapter, to say what `quality` already says.
- **Return the retained value at once as `uncertain`:** every read of a healthy retained topic
  would be `uncertain`, and the field would mean nothing.
- **Mark retained values `bad`:** the spec reads `bad` as "do not use", and the value may be right.
- **One MQTT client per call:** ends the interference, but reconnects to the broker every time.
- **One call at a time:** three parallel scans would take 15 s instead of 5.
- **Fix quality only and leave overlap for later:** it would turn a hidden fault into wrong
  answers on healthy plants.

## Proof
- Tests, no broker needed:
  - Retained only: `uncertain`, value kept, after `live_wait`. Retained then live: the live value,
    `good`, without waiting out `live_wait`. Live only: returned at once.
  - A retained JSON payload keeps its own timestamp and its `bad` quality.
  - A retained copy after a live value doesn't replace it, in a scan or a read.
  - With two users of a filter, the first to finish doesn't unsubscribe it. The last does, also
    when its call is cancelled.
- Against Mosquitto, the reproduction script again: the dead topic reads `uncertain` in about 3 s,
  the live one `good`, the JSON one `bad` with its 2020 timestamp in both tools, and both
  overlapping scans report the live topic as live.
- `fieldworks test-adapter` passes against the CI fixture, whose one value is retained.
- `scripts/verify.sh` ends with `VERIFY OK`.

## Changes during build
- `flume` is a dev-dependency (it was already in the lockfile through rumqttc). It lets a test
  see the SUBSCRIBE and UNSUBSCRIBE a client sends without a broker.
- Ten of the twelve new tests failed first. The other two cover behaviour that was already right:
  a live message returns at once, and a cancelled call releases its filter.
- Against Mosquitto: the dead topic read `uncertain` in 3.0 s, the live one `good` in 2.0 s, and
  the JSON one `bad` with its 2020 timestamp in both tools. Both overlapping scans reported the
  live topic as live. `test-adapter` passed, with one skip (INVALID_VALUE) as in CI.
- **Found, not fixed here:** the default client ID is always `fieldworks-mqtt-mcp`. Two adapters on
  one broker keep disconnecting each other, and healthy topics then read `uncertain`. It showed up
  when the reproduction and `test-adapter` ran at the same time. `connect` accepts
  `options.client_id` as a workaround.
