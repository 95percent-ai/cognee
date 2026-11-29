"""WhatsApp sync: one source per account, exclusions and marks handed to it, marks cleared
by stamp, a cut pass continued, failures classified.

The walk itself is ``whatsapp_source``'s (tested next to it); here the source factory and
``remember`` are stand-ins.
"""

from contextlib import ExitStack
from importlib import import_module
from types import SimpleNamespace
from unittest.mock import ANY, AsyncMock, Mock, patch
from uuid import UUID

import pytest

from cognee.modules.integrations import ingestion
from cognee.modules.integrations.whatsapp import sync as sync_module
from cognee.modules.integrations.whatsapp.sync import (
    CHANGED_CHATS_KEY,
    EXCLUDED_MESSAGES_KEY,
    WhatsAppSyncError,
    classify_error,
    degraded_reasons,
    excluded_chats,
    marked,
    sync_whatsapp,
    with_excluded,
    without_read,
)
from cognee.tasks.ingestion.connectors.whatsapp import (
    MESSAGES_ROUTE,
    SESSION_ROUTE,
    WahaAuthError,
    WahaSessionError,
    WahaUnavailableError,
)

ACCOUNT = "12025550100@c.us"
ANA = "12025550101@c.us"
TEAM = "120363000000000001@g.us"
SESSION = "cognee_0123456789abcdef"


def make_credential(**metadata):
    return SimpleNamespace(
        id=UUID("11111111-1111-1111-1111-111111111111"),
        provider="whatsapp",
        workspace_id=None,
        provider_account_id=ACCOUNT,
        user_id=UUID("22222222-2222-2222-2222-222222222222"),
        provider_metadata={"session": SESSION, **metadata},
        last_synced_at=None,
        sync_status=None,
    )


@pytest.fixture
def sync_mocks():
    """The seams of a sync. ``runs`` scripts what each run's source does: the stats it
    reports and the marked chats it leaves unread."""
    runs: list[dict] = []
    metadata_changes: list = []

    def source(**kwargs):
        script = runs.pop(0) if runs else {}
        kwargs["changed_chats"].intersection_update(script.get("unread", ()))
        return SimpleNamespace(cognee_sync_stats=script.get("stats", {}), **kwargs)

    async def change_metadata(provider, account_id, change):
        metadata_changes.append((provider, account_id, change))

    with ExitStack() as stack:
        mocks = SimpleNamespace(
            runs=runs,
            metadata_changes=metadata_changes,
            client=object(),
            source=Mock(side_effect=source),
            remember=AsyncMock(return_value=SimpleNamespace(status="completed")),
            record=AsyncMock(),
            spawn=Mock(side_effect=lambda coro, description: coro.close()),
        )
        for patcher in (
            patch.object(
                ingestion,
                "require_active_credential",
                AsyncMock(side_effect=lambda credential: credential),
            ),
            patch.object(ingestion, "source_factory", return_value=mocks.source),
            patch.object(sync_module, "build_client", lambda: mocks.client),
            patch.object(
                import_module("cognee.api.v1.remember.remember"), "remember", mocks.remember
            ),
            patch("cognee.modules.integrations.credentials.record_sync_result", mocks.record),
            patch(
                "cognee.modules.integrations.credentials.change_provider_metadata",
                change_metadata,
            ),
            patch("cognee.modules.integrations.background.spawn_background", mocks.spawn),
            patch("cognee.modules.users.methods.get_user", AsyncMock(return_value="owner")),
        ):
            stack.enter_context(patcher)
        yield mocks


def wrapped(error: Exception) -> RuntimeError:
    """The source's error as remember() raises it: wrapped by dlt and ingestion."""
    outer = RuntimeError("dlt step failed")
    outer.__cause__ = error
    return outer


def recorded(mocks) -> tuple[str, dict[str, int]]:
    kwargs = mocks.record.await_args.kwargs
    return kwargs["status"], kwargs["counts"]


def applied(mocks, metadata: dict) -> dict:
    """``metadata`` after every recorded change, as the credential store merges patches."""
    for _provider, _account, change in mocks.metadata_changes:
        metadata = {**metadata, **(change(metadata) or {})}
    return metadata


# --- the pure steps ---


def test_a_mark_adds_a_chat_and_restamps_one_already_marked():
    metadata = {CHANGED_CHATS_KEY: {ANA: "s1"}}
    assert marked(metadata, TEAM, "s2") == {CHANGED_CHATS_KEY: {ANA: "s1", TEAM: "s2"}}
    assert marked(metadata, ANA, "s3") == {CHANGED_CHATS_KEY: {ANA: "s3"}}
    assert metadata == {CHANGED_CHATS_KEY: {ANA: "s1"}}  # the input is not changed


def test_only_the_marks_a_sync_read_are_dropped():
    metadata = {CHANGED_CHATS_KEY: {ANA: "s1", TEAM: "marked-again"}}
    assert without_read(metadata, {ANA: "s1", TEAM: "s2"}) == {
        CHANGED_CHATS_KEY: {TEAM: "marked-again"}
    }
    assert without_read({}, {ANA: "s1"}) == {CHANGED_CHATS_KEY: {}}


def test_an_excluded_message_is_added_once_and_kept_sorted():
    metadata = {EXCLUDED_MESSAGES_KEY: {ANA: ["B"]}}
    patch_ = with_excluded(metadata, ANA, "A")
    assert patch_ == {EXCLUDED_MESSAGES_KEY: {ANA: ["A", "B"]}}
    assert with_excluded({**metadata, **patch_}, ANA, "A") == patch_
    assert with_excluded(metadata, TEAM, "G")[EXCLUDED_MESSAGES_KEY] == {ANA: ["B"], TEAM: ["G"]}


def test_excluded_chats_are_sorted_deduplicated_and_checked():
    assert excluded_chats({"excluded_chats": [TEAM, ANA, TEAM]}) == [ANA, TEAM]
    assert excluded_chats({}) == []
    with pytest.raises(ValueError):
        excluded_chats({"excluded_chats": "not-a-list"})


def test_degraded_reasons_name_each_failure_kind_or_the_general_one():
    reasons = degraded_reasons({"failed_session": 1, "failed_budget": 1, "failed": 2})
    assert len(reasons) == 2 and "Pair the account again" in reasons[0]
    assert degraded_reasons({"failed_ingestion": 1}) == [sync_module.DEGRADED_FALLBACK]


@pytest.mark.parametrize(
    ("error", "key"),
    [
        (WahaSessionError(SESSION_ROUTE, "session_not_working"), "failed_session"),
        (WahaAuthError(SESSION_ROUTE, "http_401"), "failed_auth"),
        (WahaUnavailableError(MESSAGES_ROUTE, "http_503"), "failed_unavailable"),
        (ValueError("anything else"), "failed_ingestion"),
    ],
)
def test_a_failure_is_classified_through_the_errors_that_wrap_it(error, key):
    assert classify_error(error) == key
    assert classify_error(wrapped(wrapped(error))) == key


# --- the sync ---


@pytest.mark.asyncio
async def test_an_account_is_one_source_in_its_own_dataset(sync_mocks):
    credential = make_credential(
        excluded_chats=[TEAM], excluded_messages={ANA: ["A1"]}, changed_chats={ANA: "s1"}
    )
    await sync_whatsapp(credential)

    assert [call.kwargs for call in sync_mocks.source.call_args_list] == [
        {
            "service": sync_mocks.client,
            "session": SESSION,
            "account_id": ACCOUNT,
            "resource_name": ingestion.resource_name("whatsapp", credential),
            "check_active": ANY,
            "excluded_chats": [TEAM],
            "excluded_messages": {ANA: ["A1"]},
            "changed_chats": ANY,
            "media_max_age_hours": 48,
        }
    ]
    dataset = ingestion.dataset_name_for_account("whatsapp", "", ACCOUNT)
    assert sync_module.dataset_name_for_credential(credential) == dataset
    (call,) = sync_mocks.remember.await_args_list
    assert call.kwargs["dataset_name"] == dataset and call.kwargs["user"] == "owner"
    assert call.kwargs["write_disposition"] == "merge" and call.kwargs["primary_key"] == "id"
    assert call.kwargs["max_rows_per_table"] == 0 and call.kwargs["self_improvement"] is False
    assert recorded(sync_mocks)[0] == "ok"


@pytest.mark.asyncio
async def test_the_marks_a_stored_run_read_are_cleared_and_the_rest_stay(sync_mocks):
    metadata = {"session": SESSION, CHANGED_CHATS_KEY: {ANA: "s1", TEAM: "s2"}}
    sync_mocks.runs.append({"unread": {TEAM}})  # the run was cut before it reached TEAM
    await sync_whatsapp(make_credential(**{CHANGED_CHATS_KEY: {ANA: "s1", TEAM: "s2"}}))
    assert applied(sync_mocks, metadata)[CHANGED_CHATS_KEY] == {TEAM: "s2"}

    # ANA is marked again while the sync runs: its new stamp is not the one that was read.
    again = {**metadata, CHANGED_CHATS_KEY: {ANA: "s9", TEAM: "s2"}}
    assert applied(sync_mocks, again)[CHANGED_CHATS_KEY] == {ANA: "s9", TEAM: "s2"}


@pytest.mark.asyncio
async def test_a_run_that_stored_nothing_keeps_its_marks(sync_mocks):
    sync_mocks.remember.return_value = SimpleNamespace(status="errored")
    await sync_whatsapp(make_credential(**{CHANGED_CHATS_KEY: {ANA: "s1"}}))
    assert sync_mocks.metadata_changes == []
    status, counts = recorded(sync_mocks)
    assert status == "degraded" and counts["failed_ingestion"] == 1


@pytest.mark.asyncio
async def test_a_connection_without_a_session_asks_to_pair_again(sync_mocks):
    credential = make_credential()
    credential.provider_metadata = {}
    with pytest.raises(WhatsAppSyncError, match="Pair WhatsApp again"):
        await sync_whatsapp(credential)
    assert sync_mocks.source.call_count == 0 and recorded(sync_mocks)[0] == "degraded"


@pytest.mark.asyncio
async def test_a_pass_cut_by_its_budget_continues_at_once(sync_mocks):
    cut = {"scanned": 500, "emitted": 3, "failed": 1, "failed_budget": 1}
    sync_mocks.runs.extend([{"stats": cut}, {"stats": cut}, {"stats": {"scanned": 20}}])
    await sync_whatsapp(make_credential())
    assert sync_mocks.source.call_count == 3
    assert recorded(sync_mocks) == ("ok", {"scanned": 20, "skipped": 0, "failed": 0})
    assert not ingestion.sync_is_running("whatsapp", ACCOUNT)


@pytest.mark.asyncio
async def test_a_cut_pass_that_read_nothing_is_reported_and_not_repeated(sync_mocks):
    sync_mocks.runs.append({"stats": {"scanned": 0, "failed": 1, "failed_budget": 1}})
    await sync_whatsapp(make_credential())
    assert sync_mocks.source.call_count == 1
    status, counts = recorded(sync_mocks)
    assert status == "degraded" and counts["failed_stalled"] == 1 and counts["failed_budget"] == 1


@pytest.mark.asyncio
async def test_a_failure_the_source_counted_is_counted_once(sync_mocks):
    sync_mocks.runs.append({"stats": {"failed": 1, "failed_session": 1}})
    sync_mocks.remember.side_effect = wrapped(
        WahaSessionError(SESSION_ROUTE, "session_not_working")
    )
    await sync_whatsapp(make_credential())
    status, counts = recorded(sync_mocks)
    assert status == "degraded" and counts["failed"] == 1 and counts["failed_session"] == 1


@pytest.mark.asyncio
async def test_an_outage_is_reported_under_its_own_key(sync_mocks):
    sync_mocks.remember.side_effect = wrapped(WahaUnavailableError(MESSAGES_ROUTE, "http_503"))
    await sync_whatsapp(make_credential())
    assert recorded(sync_mocks)[1]["failed_unavailable"] == 1


# --- changes from outside ---


@pytest.mark.asyncio
async def test_excluding_a_message_records_it_marks_its_chat_and_starts_a_sync(sync_mocks):
    credential = make_credential()
    with patch.object(ingestion, "sync_is_paused", AsyncMock(return_value=False)):
        await sync_module.exclude_message(credential, chat=ANA, message_id="A1")

    after = applied(sync_mocks, {"session": SESSION})
    assert after[EXCLUDED_MESSAGES_KEY] == {ANA: ["A1"]}
    assert list(after[CHANGED_CHATS_KEY]) == [ANA] and after[CHANGED_CHATS_KEY][ANA]
    assert {account for _provider, account, _change in sync_mocks.metadata_changes} == {ACCOUNT}
    assert sync_mocks.spawn.call_count == 1


@pytest.mark.asyncio
async def test_every_mark_carries_a_new_stamp(sync_mocks):
    await sync_module.mark_chat_changed(ACCOUNT, ANA)
    await sync_module.mark_chat_changed(ACCOUNT, ANA)
    first, second = (change({}) for _provider, _account, change in sync_mocks.metadata_changes)
    assert first[CHANGED_CHATS_KEY][ANA] != second[CHANGED_CHATS_KEY][ANA]


@pytest.mark.asyncio
async def test_a_paused_connection_starts_no_sync(sync_mocks):
    with patch.object(ingestion, "sync_is_paused", AsyncMock(return_value=True)):
        await sync_module.start_sync(make_credential(), "a removed message")
    assert sync_mocks.spawn.call_count == 0


@pytest.mark.asyncio
async def test_a_running_sync_is_asked_to_run_once_more(sync_mocks):
    with (
        patch.object(ingestion, "sync_is_paused", AsyncMock(return_value=False)),
        ingestion.exclusive_sync("whatsapp", ACCOUNT),
    ):
        await sync_module.start_sync(make_credential(), "a removed message")
        assert ("whatsapp", ACCOUNT) in ingestion._rerun_requested
    assert sync_mocks.spawn.call_count == 0
    ingestion._rerun_requested.discard(("whatsapp", ACCOUNT))


def test_the_client_is_built_from_the_operators_settings(monkeypatch):
    from cognee.modules.integrations.whatsapp import whatsapp_settings as settings_module
    from cognee.tasks.ingestion.connectors.whatsapp import WahaClient

    monkeypatch.setattr(settings_module.whatsapp_settings, "waha_url", "http://waha:3000")
    monkeypatch.setattr(settings_module.whatsapp_settings, "waha_api_key", "key")
    assert isinstance(sync_module.build_client(), WahaClient)

    monkeypatch.setattr(settings_module.whatsapp_settings, "waha_api_key", "")
    with pytest.raises(RuntimeError, match="WHATSAPP_WAHA_API_KEY is not configured"):
        sync_module.build_client()


# --- attachments ---


@pytest.mark.asyncio
async def test_the_media_window_setting_is_handed_to_the_source(sync_mocks, monkeypatch):
    monkeypatch.setattr(sync_module.whatsapp_settings, "media_max_age_hours", 72)
    await sync_whatsapp(make_credential())
    assert sync_mocks.source.call_args.kwargs["media_max_age_hours"] == 72


@pytest.mark.asyncio
async def test_attachments_a_budget_left_unread_are_read_by_another_run_at_once(sync_mocks):
    left = {"scanned": 9, "media_done": 1, "media_pending": 2}
    sync_mocks.runs.extend([{"stats": left}, {"stats": {"scanned": 9, "media_done": 2}}])
    await sync_whatsapp(make_credential())
    assert sync_mocks.source.call_count == 2
    assert recorded(sync_mocks)[0] == "ok"


@pytest.mark.asyncio
async def test_attachments_that_could_not_be_read_at_all_wait_for_the_next_sync(sync_mocks):
    stuck = {"scanned": 9, "media_pending": 2, "skipped_media_needs_llm": 2}
    sync_mocks.runs.append({"stats": stuck})
    await sync_whatsapp(make_credential())
    assert sync_mocks.source.call_count == 1
    status, counts = recorded(sync_mocks)
    assert status == "degraded" and counts["failed"] == 0
    assert degraded_reasons(counts) == [
        "Attachments are not read: images, audio and video need a configured LLM."
    ]


def test_the_media_window_setting_is_a_whole_number_of_hours(monkeypatch):
    from pydantic import ValidationError

    from cognee.modules.integrations.whatsapp.whatsapp_settings import WhatsAppSettings

    monkeypatch.setenv("WHATSAPP_MEDIA_MAX_AGE_HOURS", "24")
    assert WhatsAppSettings().media_max_age_hours == 24
    monkeypatch.delenv("WHATSAPP_MEDIA_MAX_AGE_HOURS")
    assert WhatsAppSettings().media_max_age_hours == 48
    monkeypatch.setenv("WHATSAPP_MEDIA_MAX_AGE_HOURS", "-1")
    with pytest.raises(ValidationError):
        WhatsAppSettings()
