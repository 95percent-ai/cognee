"""WhatsApp connector demo: "ask my chats".

Pull the chats of one WhatsApp account into cognee memory through a WAHA server
(https://waha.devlike.pro), which logs in to WhatsApp as a linked device and keeps the
messages it receives.

``whatsapp_source`` returns a ``dlt`` resource that you hand straight to ``cognee.remember``.
Every run reads every message WAHA holds and stores only the chat-days that changed, so
running it again is the sync. Memory accumulates: a message WAHA no longer shows stays, and one
leaves only when you exclude it or its chat.

────────────────────────────────────────────────────────────────────────────
Privacy / opt-in
────────────────────────────────────────────────────────────────────────────
This reads every chat of the account that you do not exclude: text, the names of the people
writing and the names of attached files, including what other people wrote to you. All of it
goes to your LLM and embedding providers. WAHA automates a personal WhatsApp account, which is
not an official WhatsApp API. Use a dedicated dataset so you can wipe it with a single
``cognee.forget``.

────────────────────────────────────────────────────────────────────────────
One-time setup
────────────────────────────────────────────────────────────────────────────
1. Run WAHA on the NOWEB engine (GOWS works too; the other engines keep no history the
   connector can read):

       docker run -it --rm -p 3000:3000 -e WHATSAPP_DEFAULT_ENGINE=NOWEB \
           -e WAHA_API_KEY=<a key you choose> -v $PWD/.waha:/app/.sessions devlikeapro/waha

2. Create a session with the message store on, then scan the QR code with your phone
   (WhatsApp > Linked devices). The store must be on when the session is first paired:

       curl -X POST http://localhost:3000/api/sessions -H "X-Api-Key: <key>" \
           -H "Content-Type: application/json" -d '{"name": "default", "config": {"noweb":
           {"store": {"enabled": true, "fullSync": true}, "markOnline": false}}}'

   The QR code is at http://localhost:3000/api/default/auth/qr (or in WAHA's dashboard).
   WhatsApp then delivers the account's history to WAHA over the next minutes.

3. Export the connection and set your LLM key (``LLM_API_KEY``) in ``.env``. The account id
   is your own number with ``@c.us``, as ``GET /api/sessions/default`` shows under ``me.id``:

       export WAHA_URL="http://localhost:3000"
       export WAHA_API_KEY="<the key>"
       export WAHA_SESSION="default"
       export WHATSAPP_ACCOUNT_ID="12025550123@c.us"

Run it:

    uv run python examples/guides/whatsapp.py
"""

import asyncio
import os

import cognee
from cognee.tasks.ingestion.connectors import whatsapp_source

# Keep the account in its own dataset so it is easy to inspect and forget.
DATASET_NAME = "whatsapp_chats"

# Routing kwargs for remember(). Pass the same ones on every later sync.
#   write_disposition="merge" is REQUIRED: the add pipeline defaults to "replace", which would
#     keep only the chat-days of the latest run.
#   max_rows_per_table=0 guarantees no per-table read cap applies, so a removed chat-day is
#     compared against the entire synced corpus.
WHATSAPP_REMEMBER_KWARGS = {
    "primary_key": "id",
    "write_disposition": "merge",
    "max_rows_per_table": 0,
    "self_improvement": False,
}


async def main():
    settings = {
        name: os.environ.get(name)
        for name in ("WAHA_URL", "WAHA_API_KEY", "WAHA_SESSION", "WHATSAPP_ACCOUNT_ID")
    }
    missing = [name for name, value in settings.items() if not value]
    if missing:
        print(
            f"{', '.join(missing)} not set.\n"
            "See the setup steps in this file's docstring, then re-run."
        )
        return

    # excluded_chats=["<chat id>", ...] leaves chats out; a chat id is "<phone>@c.us" for a
    # person and "...@g.us" for a group.
    source = whatsapp_source(
        base_url=settings["WAHA_URL"],
        api_key=settings["WAHA_API_KEY"],
        session=settings["WAHA_SESSION"],
        account_id=settings["WHATSAPP_ACCOUNT_ID"],
        # Names the staging table the source merges into: keep it the same on every sync.
        resource_name="whatsapp_my_account",
    )

    # ── Sync: one pass over what WAHA holds ───────────────────────────────
    print("\n=== WhatsApp sync ===")
    result = await cognee.remember(
        source,
        dataset_name=DATASET_NAME,
        **WHATSAPP_REMEMBER_KWARGS,
    )
    print(result)
    # failed_budget means the pass was cut after ten minutes; run again to continue it.
    print("Sync stats:", source.cognee_sync_stats)

    answer = await cognee.recall(
        query_text="What was discussed in my chats this week?",
        datasets=[DATASET_NAME],
    )
    print(answer[0].text if answer else "Nothing found.")


if __name__ == "__main__":
    asyncio.run(main())
