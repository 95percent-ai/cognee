"""End-to-end: the WhatsApp connector through the real cognee pipeline, WAHA faked in memory.

Covers what the unit tests cannot: the node sets and metadata landing on the Data records, an
unchanged sync that keeps every document, a new message that replaces only its chat-day, a
forgotten message and an excluded chat leaving the dataset, and the chat container with its
``child_of`` edges after cognify.
"""

import pytest

import cognee
from cognee.context_global_variables import set_database_global_context_variables
from cognee.infrastructure.databases.graph import get_graph_engine
from cognee.modules.data.methods import get_authorized_existing_datasets
from cognee.modules.data.methods.get_dataset_data import get_dataset_data
from cognee.modules.users.methods import get_default_user
from cognee.tasks.ingestion.connectors import whatsapp_source
from cognee.tests.unit.tasks.connectors.fake_waha import ACCOUNT, ANA, BEN, SESSION, TEAM, FakeWaha

DATASET = "whatsapp_ingestion_test"
# 2026-11-05 10:00:00 UTC
T0 = 1793872800
DAY = 86_400
ANA_DAY = f"{ANA}:day:2026-11-05"
TEAM_DAY = f"{TEAM}:day:2026-11-05"
TEAM_NEXT_DAY = f"{TEAM}:day:2026-11-06"


@pytest.fixture
def mock_ai(monkeypatch):
    """Cognify over the journeys tier's deterministic LLM and embeddings."""
    from cognee.tests.journeys import mock_ai as mocks

    for name, value in {
        "LLM_API_KEY": "mock-key",
        "LLM_PROVIDER": "openai",
        "LLM_MODEL": "openai/gpt-5-mini",
        "EMBEDDING_PROVIDER": "openai",
        "EMBEDDING_MODEL": "openai/text-embedding-3-small",
        "EMBEDDING_DIMENSIONS": "256",
        "EMBEDDING_API_KEY": "mock-key",
        "COGNEE_SKIP_PREFLIGHT": "1",
    }.items():
        monkeypatch.setenv(name, value)
    from cognee.infrastructure.databases.vector.embeddings.config import get_embedding_config
    from cognee.infrastructure.llm.config import get_llm_config

    get_embedding_config.cache_clear()
    get_llm_config.cache_clear()
    llm = mocks.install_all({})
    yield llm
    mocks.uninstall_all()
    get_embedding_config.cache_clear()
    get_llm_config.cache_clear()


def _account() -> FakeWaha:
    fake = FakeWaha()
    fake.add_contact(ANA, name="Ana Lee")
    fake.add_contact(BEN, name="Ben Ortiz")
    fake.add_group(TEAM, "Launch team")
    fake.send(ANA, "A1", T0 + 60, "Ana asks where the Postgres migration plan is.")
    fake.send(ANA, "A2", T0 + 120, "It is in the infra folder.", from_me=True)
    fake.send(TEAM, "G1", T0 + 180, "Ben ships the release on Friday.", sender=BEN)
    fake.send(TEAM, "G2", T0 + DAY, "Ana confirms Friday.", sender=ANA)
    return fake


async def _sync(fake: FakeWaha, **kwargs) -> None:
    await cognee.add(
        whatsapp_source(
            service=fake,
            session=SESSION,
            account_id=ACCOUNT,
            resource_name="whatsapp_test",
            **kwargs,
        ),
        dataset_name=DATASET,
        primary_key="id",
        write_disposition="merge",
        max_rows_per_table=0,
    )


async def _records() -> dict[str, object]:
    user = await get_default_user()
    datasets = await get_authorized_existing_datasets(
        user=user, permission_type="read", datasets=[DATASET]
    )
    return {
        record.system_metadata["external_id"]: record
        for record in await get_dataset_data(datasets[0].id)
        if isinstance(record.system_metadata, dict)
        and record.system_metadata.get("source") == "whatsapp"
    }


@pytest.mark.asyncio
async def test_a_sync_stores_one_document_per_chat_day_tagged_with_its_chat(clean_environment):
    await _sync(_account())

    records = await _records()
    assert set(records) == {ANA_DAY, TEAM_DAY, TEAM_NEXT_DAY}
    assert (records[ANA_DAY].external_metadata or {}).get("node_set") == [
        f"whatsapp:chat:{ANA}",
        "whatsapp:direct",
    ]
    assert (records[TEAM_DAY].external_metadata or {}).get("node_set") == [
        f"whatsapp:chat:{TEAM}",
        "whatsapp:group",
    ]
    meta = records[TEAM_DAY].system_metadata
    assert meta["title"] == "Ben ships the release on Friday. — Ben Ortiz, 2026-11-05"
    assert meta["structure"] == {
        "ancestors": [{"kind": "whatsapp_chat", "id": TEAM, "name": "Launch team"}]
    }
    # WhatsApp has no link to a message.
    assert "url" not in meta


@pytest.mark.asyncio
async def test_an_unchanged_sync_keeps_every_document(clean_environment):
    fake = _account()
    await _sync(fake)
    before = {key: record.id for key, record in (await _records()).items()}

    await _sync(fake)

    assert {key: record.id for key, record in (await _records()).items()} == before


@pytest.mark.asyncio
async def test_a_new_message_replaces_only_its_chat_day(clean_environment):
    fake = _account()
    await _sync(fake)
    before = {key: record.id for key, record in (await _records()).items()}

    fake.send(TEAM, "G3", T0 + DAY + 300, "See you Monday.", sender=BEN)
    await _sync(fake)

    after = {key: record.id for key, record in (await _records()).items()}
    assert set(after) == set(before)
    assert after[TEAM_NEXT_DAY] != before[TEAM_NEXT_DAY]
    assert {key: after[key] for key in (ANA_DAY, TEAM_DAY)} == {
        key: before[key] for key in (ANA_DAY, TEAM_DAY)
    }


@pytest.mark.asyncio
async def test_a_store_that_was_reset_keeps_every_document(clean_environment):
    fake = _account()
    await _sync(fake)
    before = {key: record.id for key, record in (await _records()).items()}

    fake.reset_store()
    await _sync(fake)

    assert {key: record.id for key, record in (await _records()).items()} == before


@pytest.mark.asyncio
async def test_a_forgotten_message_and_an_excluded_chat_leave_the_dataset(clean_environment):
    fake = _account()
    await _sync(fake)
    before = {key: record.id for key, record in (await _records()).items()}

    # G2 is the only message of its day, and WAHA deleted it with the revoke.
    fake.revoke(f"false_{TEAM}_G2_{ANA}")
    await _sync(fake, excluded_messages={TEAM: ["G2"]}, changed_chats={TEAM})
    after = {key: record.id for key, record in (await _records()).items()}
    assert set(after) == {ANA_DAY, TEAM_DAY} and after[ANA_DAY] == before[ANA_DAY]

    await _sync(fake, excluded_messages={TEAM: ["G2"]}, excluded_chats={ANA})
    assert set(await _records()) == {TEAM_DAY}


@pytest.mark.asyncio
async def test_cognify_places_every_chat_day_under_its_chat(clean_environment, mock_ai):
    await _sync(_account())
    await cognee.cognify(datasets=[DATASET])

    user = await get_default_user()
    (dataset,) = await get_authorized_existing_datasets(
        user=user, permission_type="read", datasets=[DATASET]
    )
    documents = {str(record.id): key for key, record in (await _records()).items()}
    async with set_database_global_context_variables(dataset.id, user.id):
        nodes, edges = await (await get_graph_engine()).get_graph_data()
    properties = dict(nodes)

    def label(node_id) -> str:
        node_id = str(node_id)
        if node_id in documents:
            return documents[node_id]
        found = properties[node_id]
        assert found["type"] == "StructureContainer", found
        return f"{found['kind']}:{found['external_id']}:{found['name']}"

    team = f"whatsapp_chat:{TEAM}:Launch team"
    assert {(label(e[0]), label(e[1])) for e in edges if e[2] == "child_of"} == {
        (ANA_DAY, f"whatsapp_chat:{ANA}:Ana Lee"),
        (TEAM_DAY, team),
        (TEAM_NEXT_DAY, team),
    }


@pytest.mark.asyncio
async def test_a_chunk_search_can_be_scoped_to_one_chat(clean_environment, mock_ai):
    """The assistant answers in a chat from that chat alone: a node set filter on chunks."""
    from cognee.modules.search.types import SearchType

    await _sync(_account())
    await cognee.cognify(datasets=[DATASET])

    results = await cognee.search(
        "When does the release ship?",
        query_type=SearchType.CHUNKS,
        datasets=[DATASET],
        node_name=[f"whatsapp:chat:{TEAM}"],
    )

    texts = " ".join(str(result) for result in results)
    assert "Ben ships the release on Friday." in texts
    assert "Postgres migration plan" not in texts
