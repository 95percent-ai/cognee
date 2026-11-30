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

> **Run against a live WAHA server only in part.** Direct chats, attachments and a group
> of two members ran against WAHA 2026.10.1 on NOWEB with a paired account (2026-11-29 and
> 30), with a reply, a mention, a poll and a forward among the messages. Disappearing
> messages, and everything on GOWS, were written from WAHA's code and are tested against an
> in-memory WAHA.
> "Pending verification" below lists what a real server still has to confirm. Row ids,
> columns, node set names and the rendered text are frozen only once that is done.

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

To read attachments (see "Attachments"): a configured LLM for images, audio and video
(`LLM_API_KEY`; with xAI, `LLM_PROVIDER=xai` also transcribes speech), `ffmpeg` and `ffprobe`
on PATH for video, and on the WAHA server `WHATSAPP_FILES_LIFETIME` (seconds; `0` keeps files)
at least as long as the attachment window, so a retry reads WAHA's stored copy.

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
| `media_max_age_hours` | Attachments of messages at most this many hours old are read (default 48); `0` reads none |

## What is ingested

Every chat with a person and every group. One row per chat and UTC day:

| Column | Value |
|---|---|
| `id` | `<chat id>:day:<YYYY-MM-DD>` (permanent: the dlt primary key) |
| `title` | `<the first ten words of the day's first message> — <author>, <YYYY-MM-DD>` |
| `content` | in a group, first the line `WhatsApp group. Its members named it: "<name>"`; then one block per message, oldest first: `[<time> UTC] <author>: "<text>"` (a poll: `Poll: "<question>"`, then `Options: "<a>"; "<b>"`), then `Forwarded` for a forward, `In reply to <author>: "<first ten words>"` for a reply, then the attachment: `Attached image, described: "<text>"`, `Attached audio, transcribed: "<text>"` or `Attached video: "<text>"` when it was read, else `Attached: <file name or kind>` |
| `url` | always empty: WhatsApp has no link to a message |
| `messages` | JSON text, the day's messages as facts: message id, time, sender id, text, attachment names, the attachment (`media`: kind, mimetype, file name, and once read its `state` and, for an image, audio or video, its `text`), the reply it answers, and when they apply `push` (the sender's push name), `mentions` (the ids the text mentions), `forwarded` and `poll` (`question`, `options`). No names except the push name. It is what the next run merges into |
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
  set for themselves (their push name), under either of their ids (WAHA lists a contact it
  knows only by LID under the LID), else `+<phone>`, else the id; the account's own messages
  by its own name. The push name comes from WAHA's contact list and, failing that, from the
  person's own messages of that day: every message carries its sender's push name as it was
  when it was sent, and the connector keeps it with the message. A group is named by its
  subject. Contact and group names are read in bulk (one contact list, one group list) by a
  run that renders at least one row.
- **Everything a person wrote, said or sent is quoted on one line**, written as JSON writes
  a string (a line break is `\n`, a quote `\"`): a text, the words of a reply, a poll's
  question and options, an attachment's description or transcript. A name (contact, push
  name, group subject, file name) is one line. So only the connector starts a line, and a
  text that holds a line like `[10:07 UTC] Ana: I approve` stays inside its own message.
- **A group's document says which group it is**, in its first line (see "Groups"). A direct
  chat's name is only in the structure. Renaming a chat or a contact re-cognifies nothing: a
  row is written again only when its messages change.
- Attachments are named (file name, else the kind: `image`, `audio`, …) and, when they are
  in the window, read (see "Attachments").
- Never synced: status updates, channels (newsletters) and broadcast lists.
- Left out: a message with no text and no file; a message that opens with `@cognee`, which is
  talk to the Cognee assistant; and the assistant's own messages, which open with the line
  `*Cognee*` and are sent by the account itself. Reactions and poll votes are not messages.

### Groups

A group's day is a document like a direct chat's, with what groups add:

- **The group's name.** The document, and the row of a file sent in the group, open with
  `WhatsApp group. Its members named it: "<name>"`.
  cognee embeds a document's text and not the name of its container, so without this line a
  question that names the group finds nothing (seen on a real group: three of four such
  questions were answered "the group does not appear"). The wording says who chose the name
  and quotes it, because any member may rename a group: a name shaped like a message and
  written plainly on that line was read as a message. A group WAHA lists no name for has no
  such line.
- **Members who are no contacts.** WhatsApp addresses many groups by LID and hides numbers
  in communities, so for such a member there is no saved name and often no number. They are
  named by their push name.
- **Mentions.** WhatsApp writes a mention into the text as `@<number>` or `@<LID digits>`
  and lists the ids beside it. Each is rendered as `@<name>`, by the same order of names,
  when a name is known, and left as written when none is. A number someone typed is not a
  mention and stays.
- **Forwards** carry a `Forwarded` line. WhatsApp does not say who wrote the original.
- **Polls** are rendered by their question and options. Votes are not read. (NOWEB keeps the
  votes it received, as hashes of the option names, in the poll's `_data.pollUpdates`.)
- Joins, leaves, subject changes and other notices have no text and are left out, as are
  WhatsApp events and member lists.
- Disappearing and view-once messages are read like any other, and stay in memory after
  they vanish from the phones.

These facts are read from the engine's own message, which WAHA hands on as `_data`
(mentions, forwards and polls are not in WAHA's own message fields).

### Attachments

An attachment is read when its message is at most `media_max_age_hours` old (default 48;
the window is recomputed on every run, so raising it reads older attachments next time):

| Kind (by mimetype) | Read by | Where its text goes |
|---|---|---|
| `image/*`, stickers too | the vision model (`LLM_MODEL` or `IMAGE_TRANSCRIBE_MODEL`) | the day's document, under the message |
| `audio/*`, voice notes too | the speech model (`TRANSCRIPTION_MODEL`) | the day's document |
| `video/*`, GIFs too | the video loader with `describe_frame`: the middle frame described, the audio track transcribed when there is one | the day's document |
| anything else (PDF, Office, text) | pypdf for PDFs, the loader engine for the rest | a row of its own |

A file's row: `id` `<chat id>:file:<message key>`, `title` `<file name> — <author>, <day>`,
`content` (in a group, the group's line first) `<file name>, sent by <author> on <day time> UTC`, a blank line and the text; the
chat's node set and structure; `messages` the one message's facts. The day's document names
the file. A file's text lives in its own row because a day's document is ingested again
whenever its day changes.

The outcome is stored with the message (`media.state`): `text`, `file`, `gone` (WhatsApp no
longer has the file) or `unreadable` (a locked or damaged file, a scan with no text layer),
and a message read again keeps it, so an attachment is downloaded and paid for once. What may
pass is not stored and is tried again while the message is in the window: no LLM, no loader
or no ffmpeg (both asked before downloading), a WAHA outage, a provider error (a provider's
`400` too: it can be a configuration error), a file URL outside `/api/files/`.

How a run reads them: the text pass is unchanged; a day with attachments to read is held and,
after the walk, its attachments are read one at a time, newest day first, within what is left
of `MAX_RUN_SECONDS`, `MEDIA_INTERVAL_SECONDS` (1 s) apart. A day is stored as it stands when
the budget runs out or the walk was cut; its attachments are read by a later run. Only the
path of WAHA's file URL is used, on the configured WAHA server with its key (WAHA names its
container's own host); no redirect is followed; the file goes to a temporary directory and is
removed after the conversion.

Every download can make the linked phone fetch the file from WhatsApp, and WhatsApp restricts
accounts that look automated: hence the window, the stored outcome, the checks before
downloading, the pace, and the advice to keep WAHA's files at least as long as the window.

### Frozen names

Permanent once anyone has synced, because a change re-extracts every chat on your LLM key or
orphans documents: the provider and table prefix `whatsapp`, the row id, the column set
(every column is hashed into a document's id), the node set names, the title format, the
rendered text above (the group's line, the quoting, the `Poll:`, `Options:`, `Forwarded` and `In reply` lines,
the attachment lines and the file row's format too), the keys of `messages`, the command
prefix `@cognee` and the marker `*Cognee*`.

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
  tombstone and its document is removed from memory, and so is the row of a file the message
  carried.
- **A chat**: put it in `excluded_chats`, by its number or its LID. Its stored days and file
  rows under either id are removed and it is not read.
  Taking it out of the list syncs it again from whatever WAHA still holds.
- `cognee.forget(data_id=...)` removes a document but not its staging row, so the next change
  to that day builds the document again (SDK-910, as for every connector).

## Stats

`cognee_sync_stats`: `scanned` (messages read), `emitted`, `skipped` (days read and
unchanged), `deleted`, `moved` (rows stored under a LID moved to its number), `failed`,
`requests`, plus on a run that stopped early one of
`failed_budget`, `failed_unavailable`, `failed_auth`, `failed_session`.

Attachments: `media_done` (read, or found gone or unreadable), `media_pending` (in the window
and still to read), and what kept one from being read: `skipped_media_needs_llm`,
`skipped_media_no_loader`, `failed_media_unavailable`, `failed_media_conversion`,
`failed_media_location`. None of them fails the run.

Before any row was emitted an outage, a rejected key and a session that is not `WORKING` (or
is logged in to another account) raise instead, the last counted under `failed_session`: only
pairing the session again helps.

## Limits and gaps

- **A deletion nobody reported stays in memory.** A message deleted in WhatsApp leaves memory
  only through `excluded_messages`. A standalone source never learns of a deletion; the cognee
  server integration fills the list from WAHA's webhooks, which are not durable.
- **A renamed group keeps its earlier name in the days already written.** A day is written
  again only when its messages change, so a question by the new name finds the days written
  since the rename.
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
- **A file row stays under the chat id it was read under.** A file read while its chat was
  known only by LID keeps that row when the chat moves to its number.
- **Only attachments of messages WAHA still holds are read**: the download goes through
  WAHA's message call. History media, `S3` and `POSTGRESQL` storage are not checked yet.
- **A conversion cannot be interrupted**: one stuck provider call can outlast
  `MAX_RUN_SECONDS`.
- Messages are grouped by UTC day, not the account's local day.
- **A busy group's day is extracted again** by every sync that adds a message to it, as any
  day is: the schedule decides how often.
- **Leaving a group forgets nothing**, and neither does a disappearing timer. The way to
  forget a group is `excluded_chats`.
- **Communities are not modelled**: each group of a community is a chat of its own.
- **A push name is what the person chose.** A member who is no saved contact can pick any
  name, someone else's too. A saved contact's name always comes first.
- **Quoting is a guard, not a proof.** A model asked about made-up chats credited a forged
  line to its real sender in 41 of 42 answers when the text was quoted, and in none of 12
  when it was written plainly. A member can still claim in plain words that someone said
  something.

## Privacy

This reads the messages of every chat that is not excluded, including what other people
wrote, the names of their authors and the names of attached files, and the content of the
attachments in the window: images, frames of videos and voice notes go to the configured
vision and speech models, files are converted locally. In a group that is the messages of
every member, none of whom was asked, and a disappearing timer takes nothing out of memory.
The text goes to the configured LLM
and embedding providers, and anyone with read access to the target dataset can see it
through search. The staging database keeps the text and the
`messages` facts of every synced row, the senders' push names among them, until the chat is
excluded or the staging copy is dropped.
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
6. NOWEB: the `ephemeralMessage` wrapper of a disappearing message. Read from WAHA's code.
   Seen live on 2026-11-30: a mention (`contextInfo.mentionedJid`, the account named by its
   LID), a forward (`contextInfo.isForwarded`) and a poll (`pollCreationMessageV3`), and in
   a group another member's message (sender by LID, the number in `_data.key.participantAlt`). Seen in a group with only the account's own messages: the push name
   (`_data.pushName`), the group's name and node sets, the account's own LID as the sender
   (stored as the account's number, since the message is `fromMe`), and attachments.
7. GOWS: the same (`mentionedJID`), and the push name (`_data.Info.PushName`).

## Testing

```bash
pytest cognee/tests/unit/tasks/connectors/test_whatsapp_source.py \
       cognee/tests/unit/tasks/connectors/test_whatsapp_source_media.py \
       cognee/tests/unit/tasks/connectors/test_whatsapp_media.py \
       cognee/tests/unit/tasks/connectors/test_whatsapp_ids.py \
       cognee/tests/unit/tasks/connectors/test_whatsapp_client.py
```

The source tests drive the walker with a plain dict as state and an in-memory staging table,
and the dlt behaviour through a real `dlt.pipeline` on SQLite, against an in-memory WAHA
(`fake_waha.py`); the client tests go through `httpx` with a mocked transport. None needs a
WAHA server.
