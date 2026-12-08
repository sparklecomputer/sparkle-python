# Changelog

## 0.3.0

- `destinations`, to send moments to Slack, Zapier, n8n or any API that takes a JSON request
- `moments.packs`, to enable a set of ready-made custom moments for one kind of call together
- `description`, `example` and `included_in_plan` on `moments.templates`. When your plan doesn't include a
  template, its wording comes empty and enabling it is refused
- `moment_kinds` on webhooks, to receive only the moments you choose
- `data.conversation` on `moment.detected`, with the conversation's title, metadata and `url`, a link that
  opens it in Sparkle, on webhooks and `events.stream`. `url` is `None` on a replay of an older delivery
- A conversation's own stream no longer carries its metadata: it is empty in `conversation.ended`
- `body` on a delivery, the JSON a destination was sent

## 0.2.0

- `organization_id` on `Sparkle` and `AsyncSparkle`, for a personal access token when you have several
  organizations
- `organizations.list()`, the organizations you can use

## 0.1.0

The first version:

- `Sparkle` and `AsyncSparkle`, with a method for every operation of the API
- `conversations.stream`, and `events.stream` for every test conversation at once; both reconnect and
  resume
- `webhooks.verify` for signed webhooks
