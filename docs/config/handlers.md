# Handlers

Handlers bind **triggers** to **actions**: running a
[pipeline](pipelines.md) or sending a static reply. Handlers are evaluated
in declaration order; the **first match wins**, and a fallback handler (if
declared) is always evaluated last.

```yaml
handlers:
  - on:
      command: report
    description: Weekly activity report
    pipeline: weekly_report
    access: admins
    progress: "⏳ Building the report..."

  - on: "Hail"                 # scalar string = exact text match
    reply:
      text: "The hail, {{ user.username }}"

  - on: "*"
    reply:
      text: "Unknown command. Try /help"
```

## Triggers (`on`)

Exactly one base trigger per handler; `*` (fallback) cannot be combined.

| Trigger | YAML | Matching |
|---|---|---|
| command | `command: report` or a list | `/report`; names are case-insensitive, `@botname` suffixes in groups are stripped |
| text | `text: "..."` or a list | exact message text |
| regex | `regex: "..."` | regular expression over the message text |
| callback | `callback: "data"` | inline-button `callback_data` |
| fallback | `"*"` or `{ fallback: true }` | matches everything; evaluated last |

A scalar `on: "..."` is an exact **text** trigger; `on: "*"` is the fallback.

### Conditions (combinable with any base trigger)

```yaml
on:
  command: confirm
  context: delete-question          # required per-chat context mode
  state:
    - key: mode
      eq: "armed"                   # exactly one of present / eq / neq per condition
    - key: consent
      present: true
```

- `context` — the per-chat single-slot context mode (see below).
- `state` — list of conditions on the per-chat state map:
  `present: true|false`, `eq: "value"`, `neq: "value"`.

Duplicate triggers (two handlers for the same command/text/callback/regex)
are validation errors — first-match-wins makes shadows easy to miss.

Trigger values are normalized before matching and before the duplicate
check: a leading `/` in `command` is dropped, an `@botname` suffix is
stripped and the name is lower-cased, so `command: /Report` and
`command: report` are the same trigger. Empty triggers (`command: ""`, an
empty `text` / `callback` / `regex`, an empty list) are validation errors.

Callback data is bounded by Telegram at 64 bytes: a `callback` trigger, an
inline button `callback` and a dialog choice (`dlg:<step>:<value>`) over
that budget is a validation error at load time. A templated value is only
checked in its literal form, so keep what it renders short.

## Actions

A handler has exactly one action: `pipeline` **or** `reply`.

### pipeline

```yaml
- on: { command: report }
  pipeline: weekly_report
  args: { from: "{{ message.command_args.split(' ')[0] }}" }
  progress: "⏳ Building the report..."
```

- `args` — templates rendered before the pipeline runs; available to the
  pipeline as `args.<name>`.
- `progress` — sent immediately (plain text), then **edited** into the final
  pipeline output. Only valid with a pipeline. Outputs too long to edit are
  delivered as fresh chunked messages instead.

### reply

```yaml
- on: { command: start }
  reply:
    text: |
      Hello, {{ user.first_name | default("friend") }}!
    parse_mode: markdown        # optional; default = bot.parse_mode
    markup:
      inline:
        - - text: "Docs"
            url: "https://example.com/docs"
          - text: "Do it"
            callback: "do:{{ user.id }}"
```

- `markup.keyboard` — rows of reply-keyboard button texts (templates).
- `markup.inline` — rows of inline buttons; each button needs **exactly one**
  of `url` / `callback`. Callback data is limited by Telegram to 64 bytes.

## Access control

```yaml
bot:
  access:
    admins: [123456]        # always pass; admins is the superset
    allowed_users: []       # empty = everyone; non-empty = only these users

handlers:
  - on: { command: wipe }
    access: admins          # rule: admins | list of user ids
```

- The bot-level gate applies to every handler: when `allowed_users` is
  non-empty, only those users (and admins) are served.
- The built-in `/language` command and its `lang:` buttons are behind that
  gate as well: a user outside `allowed_users` cannot change the language
  of the chat (for them `/language` falls through to normal handler
  matching). The buttons sit in a message every chat member can press, so
  the gate is checked on the callback too.
- A handler-level `access` rule applies on top: `admins` or a user-id list
  (admins always pass handler rules).
- On denial the bot sends `bot.default_reply` (messages) or answers the
  callback with an alert; the event is logged.

## Per-handler rate limits

```yaml
bot:
  limits:
    rate: { window: 1m, max: 10 }     # bot-level bucket for every handler

handlers:
  - on: { command: report }
    pipeline: weekly_report
    rate: { window: 1h, max: 3 }      # extra bucket for this handler only
```

- A handler's `rate` is an **additional** per-user token bucket: the bot-level
  bucket still applies, so one `/report` spends a token from each. Use it to
  cap an expensive command without throttling cheap ones.
- It accepts the same fields as `bot.limits.rate` (`window`, `max`,
  `exempt_admins`, `message`); a handler-level `message` overrides the notice
  for that handler.
- Rejections are counted in `yambo_rate_limited_total{scope=…}` with the
  handler label as scope. See [bot_config.md](bot_config.md#limits) for the
  full rules, including the reply guard and outbound pacing.

## Effects: context and state

```yaml
- on: { command: delete }
  reply: { text: "Really delete? /confirm or /cancel" }
  context: { set: delete-question }

- on: { command: confirm, context: delete-question }
  pipeline: really_delete
  context: { delete: delete-question }     # exactly one of set / delete
  state:
    set:
      last_run: "{{ args.day }}"           # values are templates
    delete: [stale_key]
```

Effects apply **only after a successful** pipeline/reply. Context is a
per-chat single string slot (a lightweight conversation mode); state is a
per-chat key/value map. On restart with the `memory` backend all context and
state are lost (see [bot_config.md](bot_config.md#root-structure) on
persistence).

## Dialogs

A dialog is a declarative multi-step form: the handler asks questions one by
one, validates answers, and the collected answers become the pipeline's
`args`.

```yaml
dialogs:
  report_args:
    description: Collect report parameters
    expire: 10m                        # idle timeout; expired dialogs drop silently
    steps:
      - id: from
        question: "📅 Start date (YYYY-MM-DD):"
        validate:
          type: date
          error_message: "Need a date in YYYY-MM-DD form"
      - id: to
        question: "📅 End date (YYYY-MM-DD):"
        validate:
          type: date
      - id: scope
        question: "Include latency metrics?"
        choices:                       # inline buttons (optional)
          - [ { text: "Yes", value: "yes" }, { text: "No", value: "no" } ]

handlers:
  - on: { command: report }
    dialog: report_args
    pipeline: weekly_report            # args = { from, to, scope } + handler args
    progress: "⏳ Building the report..."
```

Rules:

- **One active dialog per chat**; starting a new one replaces the old.
- **Only the user who started the dialog** (or a bot admin) may answer it,
  press its buttons, or use `/back` / `/cancel`. Dialog state is per chat,
  so in a group every other member is a bystander: their messages fall
  through to normal handler matching and their `dlg:` button presses are
  ignored (the button spinner is still answered). Dialogs stored by an
  older build carry no owner and accept admins only.
- Questions are templates (context: `user`, `state`, `vars`, `answers` — the
  answers collected so far). `choices` render as inline buttons; the button's `value`
  is stored as the answer, and the Telegram 64-byte `callback_data` budget is
  validated at load time.
- **Validation types**: `text` (default, non-empty), `int`, `float` (with
  optional `min`/`max`), `bool`, `date` (`YYYY-MM-DD`), `regex` (+`pattern`),
  `expr` (a boolean minijinja expression over `answer`, `user`, `state`,
  `answers`). Answers are stored **as strings**; use pipeline filters when a
  numeric type is needed.
- A rejected answer sends `error_message` (default
  `Invalid input, try again.`) and the step stays put — the original
  question and buttons remain in the chat.
- **`/cancel`** aborts the active dialog (`Dialog cancelled.`). **Any other
  command** cancels it silently and is processed normally — commands always
  work. After `expire` (default `10m`) the dialog is dropped and the next
  update is processed as if no dialog were active.
- When the last step is answered, the dialog state clears and the pipeline
  runs with `args` = handler `args` overlaid with the dialog answers.
- Handler-level validation: `dialog:` requires `pipeline` and forbids
  `reply`.

### Dialog chains (multi-form flows)

Dialogs chain via `next` — answers accumulate across the chain, and the
**terminal** dialog triggers the starting handler's pipeline with every
collected answer:

```yaml
handlers:
  - on: { command: shop }
    dialog: cart
    pipeline: place_order      # runs at the END of the chain with all answers

dialogs:
  cart:
    steps:
      - id: item
        question: "What item?"
      - id: qty
        question: "How many?"
        validate: { type: int, min: 1 }
    next: delivery             # chain to the next form
  delivery:
    steps:
      - id: method
        question: "Pickup or delivery?"
        choices:
          - [ { text: "Pickup", value: "pickup" }, { text: "Delivery", value: "delivery" } ]
    next: address
  address:
    steps:
      - id: address
        question: "Delivery address?"
    # no next → terminal; the pipeline runs here
```

Navigation:

- **`/back`** — the previous step; at the first step of a chained dialog it
  jumps into the last step of the previous dialog (the answer being
  re-asked is undone, everything else is kept; re-answers overwrite).
- **`/cancel`** — aborts the whole chain.
- Every dialog handler declares `pipeline` — a chained collector too: the
  terminal dialog runs the pipeline of the handler that started the chain,
  so a collector without one would have nothing to run. Validation rejects
  `next` cycles and duplicate step ids across a chain (answers share one
  flat namespace).

## Shop pattern (complex callback flows)

For shop-style bots with product browsing, cart management and checkout,
combine: callback handlers for navigation, Lua steps for pagination and
cart management (state as JSON), dialog chains for checkout, and
`edit_text` via progress for in-place message updates. See
[examples/catalog/15_shop.yaml](../../examples/catalog/15_shop.yaml) for a
complete working example.

Known limitation: the framework does not yet support spec-level deletion
of arbitrary messages (needs message ID tracking). Each "view" is a new
message; progress messages can be edited but product listings cannot.

## Fallback behavior

When an update matches no handler (and no fallback handler exists) or access
is denied, the bot replies with `bot.default_reply` if configured, otherwise
stays silent. Both paths are subject to the reply guard when
`bot.limits.rate` is set, so a spamming user gets a few replies and then
silence.
