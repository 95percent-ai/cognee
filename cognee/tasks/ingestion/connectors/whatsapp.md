# WhatsApp SDK connector

A WhatsApp data-source connector for [cognee](https://github.com/topoteretes/cognee): sync the
chats of one WhatsApp account into memory, and take a message out again when it is deleted in
WhatsApp or forgotten on request.

WhatsApp has no API to a personal account's history. The connector reads a
[WAHA](https://waha.devlike.pro) server you run: WAHA logs in to WhatsApp as a linked device
(like WhatsApp Web) and keeps the messages it receives. It exposes a `dlt` source you hand to
`cognee.remember(...)`. One source is one account, a WAHA *session*; the messages of one chat on
one UTC day are one **normal document**, so they flow through chunking and LLM entity
extraction like any other text.

> **Not yet run against a live WAHA server.** The source was written from WAHA's code
> (version 2026.10.1) and is tested against an in-memory WAHA. "Pending verification" below
> lists what a real server still has to confirm. Row ids, columns and node set names are
> frozen only once that is done.

## Requirements

Bundled with the Cognee SDK (a core that does not read per-row structure,
`DOCUMENT_SYNC_VERSION` below 3, is refused). No extra: the client is plain `httpx`.

The WAHA server must:

- run the **NOWEB** or the **GOWS** engine (`WHATSAPP_DEFAULT_ENGINE`). WEBJS and WPP keep no
  store the connector can read across chats, and a session on them is refused;
- on NOWEB, have the store on for the session, set when the session is created:
  `config.noweb.store.enabled: true` and `fullSync: true`. Without `fullSync` WhatsApp
  delivers about 90 days of history;
- hold a session that is `WORKING` and logged in to the account you name.

A WAHA API key that may read the session is enough for the source.

## Usage

```python
import cognee
from cognee.tasks.ingestion.connectors import whatsapp_source

await cognee.remember(
    whatsapp_source(
        base_url="http://localhost:3000",
        api_key="...",
        session="default",
        account_id="12025550123@c.us",          # the account's own id: <phone>@c.us
        resource_name="whatsapp_my_account",    # one per account, never shared
    ),
    dataset_name="whatsapp_me",
    primary_key="id",
    write_disposition="merge",  # required: the add pipeline defaults to "replace"
    max_rows_per_table=0,       # no row cap: forgetting compares against every stored row
    self_improvement=False,
)

answer = await cognee.recall(
    "What did we decide about the launch?",
    datasets=["whatsapp_me"],
    node_name=["whatsapp:chat:12025550101@c.us"],  # optional: only this chat
)
```

Run the same call again to sync. A runnable script is in
[`examples/guides/whatsapp.py`](../../../../examples/guides/whatsapp.py).

Arguments beyond the ones above:

| Argument | Meaning |
|---|---|
| `service` | A pre-built client (`build_whatsapp_service(base_url, api_key)`), instead of `base_url` and `api_key` |
| `excluded_chats` | Chat ids that are not synced; their stored days are removed |
| `excluded_messages` | `{chat id: [message ids]}` left out of every document for good |
| `changed_chats` | A set of chat ids whose stored days are checked against `excluded_messages` in this run; the run removes each chat from the set when it is done |
| `check_active` | A host's authorization checkpoint, called before every request |

## What is ingested

Every chat with a person and every group. One row per chat and UTC day:

| Column | Value |
|---|---|
| `id` | `<chat id>:day:<YYYY-MM-DD>` (permanent: the dlt primary key) |
| `title` | `<the first ten words of the day's first message> — <author>, <YYYY-MM-DD>` |
| `content` | one block per message, oldest first: `[<time> UTC] <author>: <text>`, then `In reply to <author>: "<first ten words>"` for a reply and `Attached: <file name or kind>` |
| `url` | always empty: WhatsApp has no link to a message |
| `messages` | JSON text, the day's messages as facts: message id, time, sender id, text, attachment names, the reply it answers. No names. It is what the next run merges into |
| `cognee_node_set` | `["whatsapp:chat:<chat id>", "whatsapp:group"]` or `[…, "whatsapp:direct"]` |
| `cognee_structure` | `{"ancestors": [{"kind": "whatsapp_chat", "id": <chat id>, "name": <chat name>}]}` |

- A chat id is WhatsApp's own: `<phone>@c.us` for a person, `…@g.us` for a group. WhatsApp
  often names a person by a LID (`…@lid`) instead of a phone number, and WAHA learns the
  number behind a LID after the fact. The connector keys a chat, a sender and an exclusion by
  the phone number once it is known and by the LID until then (`whatsapp_ids.py`). It learns
  numbers from WAHA's LID list (`GET /api/{session}/lids`, read once by a run that meets a LID)
  and from each NOWEB message, whose WhatsApp key carries the other form
  (`_data.key.remoteJidAlt`, `participantAlt`). A run that knows the number of a LID it stored
  rows under **moves** them: the LID's row is deleted and its messages are merged into the
  number's row of the same day. A sender stored by LID is re-keyed when its day is read again.
- Authors are rendered by the name saved in the account's contacts, else the name the person
  set for themselves, under either of their ids (WAHA lists a contact it knows only by LID
  under the LID), else `+<phone>`; the account's own messages by its own name. A group is
  named by its subject. Names are read in bulk (one contact list, one group list) by a run that
  renders at least one row.
- The chat name is only in the structure, so renaming a chat or a contact re-cognifies nothing.
- Files are named (file name, else the kind: `image`, `audio`, …), never downloaded.
- Never synced: status updates, channels (newsletters) and broadcast lists.
- Left out: a message with no text and no file; a message that opens with `@cognee`, which is
  talk to the Cognee assistant; and the assistant's own messages, which open with the line
  `*Cognee*` and are sent by the account itself. Reactions and poll votes are not messages.

### Frozen names

Permanent once anyone has synced, because a change re-extracts every chat on your LLM key or
orphans documents: the provider and table prefix `whatsapp`, the row id, the column set
(every column is hashed into a document's id), the node set names, the title format, the
rendered text above, the command prefix `@cognee` and the marker `*Cognee*`.

## How sync works

**Memory accumulates; absence never deletes.** WAHA's store is not the truth about WhatsApp.
A session that is paired again starts with an empty store, WhatsApp delivers history in pieces
for a while after pairing, and clearing a chat on the phone deletes its stored messages. So a
day's document is the union of the messages already stored for it (its `messages` column,
read from the source's own staging table) and the messages read now, merged by message id.
The newer read of a message wins, which is how an edit lands. A row is emitted only when the
merged messages differ from the stored ones: an idle run emits nothing and writes no dlt
state.

**Every run is a full pass**, newest first, over `GET /api/{session}/chats/all/messages`. It
is the only read that finds history WhatsApp delivered late with old timestamps, and the
merge makes it idempotent. It pages by time (`filter.timestamp.lte`, 500 messages a request)
and skips the messages it already took at the boundary second.

**A run is bounded and resumable.** After 600 seconds (`MAX_RUN_SECONDS`, checked before each
request) the run stores what it read, keeps `position`, and reports `failed_budget`; the next
run continues there, and a pass that finishes clears `position`. The bound is the time one run
holds the dataset's dlt staging lock. There is no request budget: WAHA is your own server and
sets no rate limit.

State (`dlt.current.resource_state()`): `{"v": 1, "session": "<name>", "position": <ts>?}`.
What was read lives in the rows, not in the state, so the state does not grow with the
account. A run against another session of the account drops `position`.

## Forgetting

- **A message**: put its id (`message_key(...)` of WAHA's id, the short id WAHA's
  `message.revoked` event names) in `excluded_messages` for its chat, and the chat in
  `changed_chats` for one run. The run first re-checks every stored day of the marked chats,
  so the message goes even when WAHA no longer shows that day, and every later run leaves it
  out for as long as it stays in `excluded_messages`. A day left with no message is a
  tombstone and its document is removed from memory.
- **A chat**: put it in `excluded_chats`, by its number or its LID. Its stored days under
  either id are removed and it is not read.
  Taking it out of the list syncs it again from whatever WAHA still holds.
- `cognee.forget(data_id=...)` removes a document but not its staging row, so the next change
  to that day builds the document again (SDK-910, as for every connector).

## Stats

`cognee_sync_stats`: `scanned` (messages read), `emitted`, `skipped` (days read and
unchanged), `deleted`, `moved` (rows stored under a LID moved to its number), `failed`,
`requests`, plus on a run that stopped early one of
`failed_budget`, `failed_unavailable`, `failed_auth`, `failed_session`.

Before any row was emitted an outage, a rejected key and a session that is not `WORKING` (or
is logged in to another account) raise instead, the last counted under `failed_session`: only
pairing the session again helps.

## Limits and gaps

- **A deletion nobody reported stays in memory.** A message deleted in WhatsApp leaves memory
  only through `excluded_messages`. A standalone source never learns of a deletion; the cognee
  server integration fills the list from WAHA's webhooks, which are not durable.
- **Memory holds what WAHA received.** History WhatsApp never delivered to the session is not
  in memory.
- **A pass costs time in proportion to the account.** Every run reads every stored message
  (with its raw engine payload, a few kilobytes each).
- **One second cannot hold a full page.** A page of 500 messages that all share one timestamp
  stops the run (`pagination_stalled`): time is the only key WAHA pages by.
- **A LID whose number is never learned stays a chat of its own**, named by the LID. A day
  stored under a LID moves to the number by the end of the first full pass that knows it
  (a pass cut by its budget moves the days it read, the rest on a later run).
- **A sender stored by LID on a day WAHA no longer shows keeps the LID** in `messages`; the
  rendered name still resolves through the LID list.
- Messages are grouped by UTC day, not the account's local day.

## Privacy

This reads the messages of every chat that is not excluded, including what other people
wrote, the names of their authors and the names of attached files (never their content). The
text goes to the configured LLM and embedding providers, and anyone with read access to the
target dataset can see it through search. The staging database keeps the text and the
`messages` facts of every synced row until the chat is excluded or the staging copy is dropped.
Errors and logs carry the route and a status, never the API key, a session name, a chat id or
a response body.

WAHA automates a personal WhatsApp account. That is not an official WhatsApp API, and
WhatsApp can restrict accounts it considers automated.

## Pending verification

To settle against a live WAHA with a test account, on NOWEB and on GOWS, before release:

1. Whether `chats/all/messages` can return an empty page before the end. WAHA drops some rows
   (reactions, protocol messages) after paging; a page made only of those would end the pass
   early.
2. The cost of a full pass on a large account.
3. GOWS: whether an edit is visible when a message is read back.
4. GOWS: where a message states the other form of its ids (NOWEB: `_data.key.*Alt`, seen
   live on 2026-11-29, with the chat read as `…@lid`).
5. The group name fields per engine; the contact fields on GOWS.

## Testing

```bash
pytest cognee/tests/unit/tasks/connectors/test_whatsapp_source.py \
       cognee/tests/unit/tasks/connectors/test_whatsapp_ids.py \
       cognee/tests/unit/tasks/connectors/test_whatsapp_client.py
```

The source tests drive the walker with a plain dict as state and an in-memory staging table,
and the dlt behaviour through a real `dlt.pipeline` on SQLite, against an in-memory WAHA
(`fake_waha.py`); the client tests go through `httpx` with a mocked transport. None needs a
WAHA server.
