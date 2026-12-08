# sparklecomputer

The Python SDK for [Sparkle](https://www.sparkle.ai): send a live transcript, get a typed event the
moment something happens in the conversation, such as a decision, a request or a knowledge gap.

- A sync and an async client with the same methods
- Typed requests and responses, generated from the API's OpenAPI spec
- Python 3.10 and later, on httpx and pydantic 2

```sh
pip install sparklecomputer
```

## Quickstart

### 1. Create a conversation

Get an API key from the dashboard and set it as `SPARKLE_API_KEY`. Use a `spk_test_…` key while you
build: test keys are never billed.

```python
from sparklecomputer import Sparkle

sparkle = Sparkle()  # reads SPARKLE_API_KEY

created = sparkle.conversations.create(
    title="Acme renewal",
    moment_types=["decision", "request.do", "knowledge_gap"],
    webhook_url="https://yourapp.com/hooks/sparkle",
)
conversation = created.conversation
# created.webhook.secret signs this conversation's deliveries. It is shown only here, so store it.
```

Leave out `moment_types` to detect every built-in kind and every live custom moment.

### 2. Send turns

Send what was said as it is said. Each turn has your own `id`: sending the same `id` again replaces
the turn, so interim text and corrections never duplicate. Only `final` turns are read for moments.

```python
sparkle.conversations.turns.send(
    conversation.id,
    [
        {
            "id": "t_812",
            "final": True,
            "speaker": "spk_2",  # stable per person
            "name": "Dana Ruiz",
            "channel": "remote",  # mic for whoever runs the capture, remote for everyone else
            "start": 778.2,  # seconds from the conversation's started_at
            "end": 781.0,
            "text": "I'll get the SSO fix out by Friday.",
        }
    ],
)
```

Send as many turns as you have: the SDK splits them into requests of 500 and sends them in order.

### 3. Stream moments

```python
from sparklecomputer.types import MomentDetectedEvent

for event in sparkle.conversations.stream(conversation.id):
    if isinstance(event, MomentDetectedEvent):
        moment = event.data
        print(moment.kind, moment.speaker.name, moment.text)
# The loop ends after conversation.ended, once the last moment has arrived.
```

The stream sends the moments already detected first, then each new one as it happens, and
`conversation.ended` after the last. When the call is over, end the conversation from wherever
sends the turns; the moments still pending arrive within seconds, and then the loop above finishes:

```python
sparkle.conversations.end(conversation.id)
```

If the connection drops, the stream reconnects and resumes after the last event it received. It
raises a `SparkleError` instead when the API refuses it, for example with a revoked key (401) or an
unknown conversation (404). To leave the loop early, use a `with` block, which closes the connection:

```python
with sparkle.conversations.stream(
    conversation.id,
    last_event_id=saved,  # resume after a restart: save stream.last_event_id as you read
    idle_timeout=90,  # the default: reconnect after this long without even a heartbeat; None = off
    close_on_end=False,  # keep reading after conversation.ended
) as stream:
    for event in stream:
        if done(event):
            break
```

### 4. Verify a webhook

Every webhook carries a `Sparkle-Signature` header. `webhooks.verify` checks it against the raw body
and returns the typed event. It raises `SparkleSignatureError` when the signature is missing, wrong
or more than 5 minutes old.

**FastAPI**:

```python
import os

from fastapi import FastAPI, HTTPException, Request
from sparklecomputer import SparkleSignatureError, webhooks
from sparklecomputer.types import MomentDetectedEvent

app = FastAPI()


@app.post("/hooks/sparkle", status_code=204)
async def sparkle_hook(request: Request) -> None:
    secret = os.environ["SPARKLE_WEBHOOK_SECRET"]
    try:
        event = webhooks.verify(await request.body(), request.headers, secret)
    except SparkleSignatureError:
        raise HTTPException(400, "invalid signature")
    if isinstance(event, MomentDetectedEvent) and event.data.kind == "request.do":
        ...  # Queue the follow-up; answer quickly and do slow work afterwards.
```

**Flask**: pass `request.get_data()`, not `request.json`. Re-encoded JSON won't match. In Django it
is `request.body`.

```python
event = webhooks.verify(request.get_data(), request.headers, secret)
```

An event can arrive more than once, retried or replayed: drop an `event.id` you already handled.

A moment's event also says which call it is from: `event.data.conversation` has the conversation's `title`,
the `metadata` you created it with, such as your own ID for the customer, and a `url` that opens it in
Sparkle.

To receive only some moments from every conversation, choose their kinds on a webhook subscription:

```python
webhook = sparkle.webhooks.create(
    url="https://yourapp.com/hooks/sparkle",
    events=["moment.detected"],
    moment_kinds=["decision", "pricing_objection"],  # built-in kinds and your custom moments
)
sparkle.webhooks.update(webhook.id, moment_kinds=[])  # back to every moment
```

Leave out `moment_kinds` to get every moment, or in an update to keep the kinds it has.

## Send moments to Slack, Zapier or another API

A destination sends the moments you choose straight to another system, with no server of yours in
between. For Slack, create an incoming webhook there and pass its URL:

```python
destination = sparkle.destinations.create(
    preset="slack",
    url="https://hooks.slack.com/services/…",
    moment_kinds=["decision", "request.do"],
)
result = sparkle.destinations.test(destination.id)  # a test message appears in the channel
print(result.success, result.http_status, result.response_body)
```

For any other API, write the JSON it expects. Placeholders are filled in from the moment and its call:

```python
sparkle.destinations.create(
    name="CRM notes",
    url="https://api.yourcrm.com/notes",
    headers={"Authorization": "Bearer …"},  # never shown again
    moment_kinds=["decision"],
    min_confidence=0.8,
    body='{"lead": "{{conversation.metadata.lead_id}}", "note": "{{moment.text}}"}',
)
```

When a call doesn't have a piece of metadata you use, nothing is sent and the delivery says what was
missing. `destinations.deliveries.list(id)` shows each delivery: the JSON sent and the answer.

With an API key, a destination takes the moments of that key's conversations, test or live. With a personal
access token, pass `environment`. Requests to a destination are not signed: to receive events on your own
server, use a webhook.

## Follow every test conversation

While you develop, `events.stream` sends the events of every test conversation in the organization, the
ones a test webhook subscribed to `*` gets, with no public URL to set up. `sparkle listen` in the CLI
uses the same stream.

```python
from sparklecomputer.types import MomentDetectedEvent, StreamResetEvent

for event in sparkle.events.stream():
    if isinstance(event, StreamResetEvent):
        print("events were missed")
    elif isinstance(event, MomentDetectedEvent):
        print(event.data.conversation_id, event.data.text)
```

**In production, receive webhooks**, which are stored and retried. This stream carries no live events: a
live key gets a 403 with the code `forbidden.event_stream_live_key`.

It starts with new events and goes on until you leave the loop: `conversation.ended` is one event among
the others. It reconnects and resumes as a conversation's stream does, and takes the same
`last_event_id` and `idle_timeout`. The API holds events for up to 15 minutes after a connection drops.
When some you haven't received are gone, it sends a `StreamResetEvent`, which has no `id` and no `data`,
and goes on. A long outage on Sparkle's side can lose events without one. An event can also arrive twice:
skip an `event.id` you've seen.

An organization can have 25 of these streams open at once. One more keeps trying to connect until another
closes.

## Async

`AsyncSparkle` has the same methods. Await the calls, and iterate streams and listings with
`async for`:

```python
from sparklecomputer import AsyncSparkle

async with AsyncSparkle() as sparkle:
    created = await sparkle.conversations.create(title="Acme renewal")
    async for event in sparkle.conversations.stream(created.conversation.id):
        print(event.type)
```

## Events

`Event` is a union. Narrow it with `isinstance` or `match`:

| Class                      | `type`                 | `data`                                                 |
| -------------------------- | ---------------------- | ------------------------------------------------------ |
| `MomentDetectedEvent`      | `moment.detected`      | The moment                                             |
| `ConversationCreatedEvent` | `conversation.created` | The conversation                                       |
| `ConversationEndedEvent`   | `conversation.ended`   | `conversation`, `summary` and `reason`                 |
| `ConversationDeletedEvent` | `conversation.deleted` | The deleted conversation's `id`                        |
| `WebhookPingEvent`         | `webhook.ping`         | Nothing                                                |
| `UnknownEvent`             | Any other              | The JSON as it came, for a type newer than your SDK    |

A conversation's own stream leaves out its metadata, since you may relay that stream to a web page: there,
a moment's `data.conversation` is `None` and the conversation in `conversation.ended` has empty `metadata`.
Webhooks and `events.stream` carry it.

`events.stream` sends a `StreamResetEvent` (`stream.reset`) too, so it yields `StreamEvent`: an `Event`
or that.

The API grows without breaking your version of the SDK. A field it doesn't know is kept in the
model's `model_extra`, and a status or kind it doesn't know is a plain string.

## Resources

| Call                                                             | API                                                  |
| ---------------------------------------------------------------- | ---------------------------------------------------- |
| `conversations.create(...)`                                      | `POST /conversations`                                |
| `conversations.import_transcript(turns=...)`                     | `POST /conversations/import`                         |
| `conversations.get(id)`                                          | `GET /conversations/{id}`                            |
| `conversations.list()`                                           | `GET /conversations`                                 |
| `conversations.end(id)`                                          | `POST /conversations/{id}/end`                       |
| `conversations.delete(id)`                                       | `DELETE /conversations/{id}`                         |
| `conversations.send_bot(id, meeting_url=...)`                    | `POST /conversations/{id}/bot`                       |
| `conversations.stream(id)`                                       | `GET /conversations/{id}/stream`                     |
| `conversations.turns.send(id, turns)`                            | `POST /conversations/{id}/turns`, 500 per request    |
| `conversations.turns.list(id)`                                   | `GET /conversations/{id}/turns`                      |
| `conversations.moments.list(id)`                                 | `GET /conversations/{id}/moments`                    |
| `conversations.deliveries.list(id)`                              | `GET /conversations/{id}/deliveries`                 |
| `conversations.audio.create_session(id, source=..., sample_rate=...)` | `POST /conversations/{id}/audio-sessions`       |
| `moments.create(name=..., when=...)`                             | `POST /moments`                                      |
| `moments.get(id)` / `update(id, ...)` / `delete(id)`             | `/moments/{id}`                                      |
| `moments.list()`                                                 | `GET /moments`                                       |
| `moments.evaluate(definition=..., ...)`                          | `POST /moments/evaluate`                             |
| `moments.evaluate(id, ...)`                                      | `POST /moments/{id}/evaluate`                        |
| `moments.versions.list(id, since=...)`                           | `GET /moments/{id}/versions`                         |
| `moments.versions.shadow(id, n)` / `promote(id, n)`              | `POST /moments/{id}/versions/{n}/…`                  |
| `moments.versions.stop_shadow(id, n)`                            | `DELETE /moments/{id}/versions/{n}/shadow`           |
| `moments.fires.list(id, since=..., version=...)`                 | `GET /moments/{id}/fires`                            |
| `moments.templates.list()` / `enable(name)`                      | `/moments/templates`                                 |
| `moments.packs.list()` / `enable(name)`                          | `/moments/packs`                                     |
| `webhooks.create(url=...)`                                       | `POST /webhooks`                                     |
| `webhooks.get(id)` / `update(id, ...)` / `delete(id)`            | `/webhooks/{id}`                                     |
| `webhooks.list()`                                                | `GET /webhooks`                                      |
| `webhooks.rotate_secret(id, expires_in=...)`                     | `POST /webhooks/{id}/rotate-secret`                  |
| `webhooks.test(id)`                                              | `POST /webhooks/{id}/test`                           |
| `webhooks.deliveries.list(webhook_id)`                           | `GET /webhooks/{id}/deliveries`                      |
| `webhooks.deliveries.replay(webhook_id, delivery_id)`            | `POST /webhooks/{id}/deliveries/{deliveryId}/replay` |
| `webhooks.deliveries.replay_skipped(webhook_id)`                 | `POST /webhooks/{id}/deliveries/replay-skipped`      |
| `destinations.create(url=..., moment_kinds=...)`                 | `POST /destinations`                                 |
| `destinations.get(id)` / `update(id, ...)` / `delete(id)`        | `/destinations/{id}`                                 |
| `destinations.list()`                                            | `GET /destinations`, webhooks included               |
| `destinations.test(id)`                                          | `POST /destinations/{id}/test`                       |
| `destinations.deliveries.list(destination_id)`                   | `GET /destinations/{id}/deliveries`                  |
| `destinations.deliveries.replay(destination_id, delivery_id)`    | `POST /destinations/{id}/deliveries/{deliveryId}/replay` |
| `destinations.deliveries.replay_skipped(destination_id)`         | `POST /destinations/{id}/deliveries/replay-skipped`  |
| `connections.create(vendor=..., name=..., environment=...)`      | `POST /connections`                                  |
| `connections.get(id)` / `update(id, ...)` / `delete(id)`         | `/connections/{id}`                                  |
| `connections.list()`                                             | `GET /connections`                                   |
| `connections.rotate_url(id)` / `test(id)`                        | `POST /connections/{id}/…`                           |
| `connections.events.list(id)`                                    | `GET /connections/{id}/events`                       |
| `connections.payloads.list(id)`                                  | `GET /connections/{id}/payloads`                     |
| `connections.payloads.rerun(id, payload_id)`                     | `POST /connections/{id}/payloads/{payload_id}/rerun` |
| `events.stream()`                                                | `GET /events/stream`, every test conversation        |
| `me.get()`                                                       | `GET /me`                                            |
| `organizations.list()`                                           | `GET /organizations`                                 |
| `plan.get()`                                                     | `GET /plan`                                          |

Every method but the two `stream`s takes `timeout`, the seconds each attempt of that call may take, in
place of the client's. Those that send a POST, PUT or PATCH also take `idempotency_key`. Times can be a
`datetime` with a timezone or an ISO 8601 string.

`create_session` returns a `url` for a browser to stream its microphone to. Capturing the audio there
is the TypeScript SDK's job.

## Custom moments

`sparkle.moments` holds your own moment types, written in plain English. Their name is the `kind`
their moments carry, beside the built-in kinds.

**Define and evaluate.** Try a definition on a transcript before saving it: your own turns, or a
stored conversation's. Label the turns it should fire on to get hits, misses, false fires and a
suggestion for the wording.

```python
from sparklecomputer.types import CreateCustomMomentParams

definition: CreateCustomMomentParams = {
    "name": "pricing_objection",
    "when": "The customer pushes back on price, asks for a discount, or compares us to a cheaper option.",
    "not_when": "Price is only mentioned, or asked about without resistance.",
}

trial = sparkle.moments.evaluate(
    definition=definition, conversation_id="cnv_…", expected=["t_12", "t_40"]
)
print(trial.precision, trial.misses, trial.suggestion)
```

An evaluation reads up to 1,000 turns and can take 30 seconds or more, so `evaluate` waits 100
seconds per attempt instead of the client's `timeout`; pass `timeout` to change it. It never retries
a timeout: the first run may still be going, and a retry would only get a 409 for its
`Idempotency-Key`. Other retryable failures retry as usual.

**Enable.** Save it, a draft at version 1, then make it live. From then on, conversations detect it
when their `moment_types` are empty or name it.

```python
moment = sparkle.moments.create(**definition)
sparkle.moments.update(moment.id, status="live")
```

A ready-made one skips both steps: `sparkle.moments.templates.list()` shows them, and
`sparkle.moments.templates.enable("pricing_objection")` creates it live.

A pack enables a set of them for one kind of call, such as meetings or insurance:

```python
for pack in sparkle.moments.packs.list().packs:
    print(pack.name, pack.description, pack.included_in_plan)

result = sparkle.moments.packs.enable("meetings")
print([moment.name for moment in result.enabled])  # created, live now
print([moment.name for moment in result.kept])  # yours already, left as they were
```

The `meetings` pack and its moments are on every plan; the others need a paid plan. When a template's
`included_in_plan` is false, its `description` and `example` say what it catches, its wording comes empty,
and enabling it fails with the code `plan.capability_required`.

**Shadow version 2.** Changing the wording, timing or bar makes a new version while the live one
keeps running. Run version 2 in shadow beside it: its moments are kept for the comparison and
never sent to streams or webhooks.

```python
edited = sparkle.moments.update(
    moment.id,
    not_when="Price is only mentioned, asked about without resistance, or about another product.",
)
sparkle.moments.versions.shadow(moment.id, edited.version)

# Later: what each version fired on, on the same conversations
comparison = sparkle.moments.versions.list(moment.id).comparison
if comparison:
    print(len(comparison.both), len(comparison.only_live), len(comparison.only_shadow))
```

**Promote.** When the shadow does better, make it the live version. The version that was live is
archived.

```python
sparkle.moments.versions.promote(moment.id, edited.version)
```

## Pagination

`list` calls are cursor-paged. Iterate one to walk every page, each fetched as the loop reaches it:

```python
for conversation in sparkle.conversations.list(limit=100):
    print(conversation.id, conversation.status)
```

Or take one page at a time:

```python
page = sparkle.conversations.list()  # with AsyncSparkle, await it
page.items  # this page
if page.has_next_page():
    page = page.next_page()
```

`connections.events.list` and `connections.payloads.list` aren't paged: they return the latest 50 in
`items`. `organizations.list` returns every organization in one page.

## Errors

A failed call raises a `SparkleError`, which carries the API's problem details:

```python
from sparklecomputer import SparkleError

try:
    sparkle.conversations.get("cnv_missing")
except SparkleError as error:
    error.status  # 404
    error.code  # machine-readable, such as "not_found.conversation"
    error.detail  # what went wrong this time
    error.request_id  # quote it to support
    error.is_retryable  # no response, a 408, a 429, a 5xx, or a 409 for a key still in progress
```

A request that got no response has `status` 0 and `code` `network.error` or `network.timeout`. A
success the SDK can't read has `code` `response.invalid_json` when its body isn't JSON, such as a
proxy's error page, and `response.invalid` when a field is missing or of another type.

## Retries and idempotency

A call that fails with `is_retryable` is retried twice with exponential backoff, or after the
`Retry-After` the API asks for; an evaluation's timeout is the exception, never retried. Every POST,
PUT and PATCH carries an `Idempotency-Key`, the same on each retry, so the API runs it once; a retry that
arrives while the first attempt is still running gets a 409 and is retried again. Pass your own key
to make a call safe to repeat across restarts:

```python
sparkle.conversations.end(conversation.id, idempotency_key=f"end-{conversation.id}")
```

## Configuration

```python
sparkle = Sparkle(
    "spk_live_…",  # SPARKLE_API_KEY when absent
    base_url="https://api.sparkle.ai/public/v1",  # SPARKLE_BASE_URL when absent, then this
    timeout=60,  # seconds per attempt
    max_retries=2,
    http_client=httpx.Client(proxy="http://localhost:8030"),  # yours to close
)
```

`AsyncSparkle` ends an attempt exactly at its `timeout`. `Sparkle` applies it to connecting, to
sending and to each read, so an attempt that is slow in several of them can take longer.

Create one client and share it: it keeps its connections open between calls, and threads can use it
at once. Close it with `close()` (`aclose()` on `AsyncSparkle`) or a `with` block.

A personal access token (`pat_…`) works in place of an API key. If you have several organizations, say
which one to use with `organization_id`; `organizations.list()` finds its ID:

```python
for organization in Sparkle("pat_…").organizations.list():
    print(organization.id, organization.name)

sparkle = Sparkle("pat_…", organization_id="org_…")
```

API keys belong to one organization and don't need it.

Keep live keys on your server: anyone who holds one can act for your organization.
