# Changelog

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
