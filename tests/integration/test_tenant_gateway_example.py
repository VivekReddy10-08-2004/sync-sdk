"""The tenant-gateway example keeps its documented host-side guarantees."""

import importlib.util
from pathlib import Path
from uuid import uuid4

import httpx
from sqlalchemy.ext.asyncio import create_async_engine

EXAMPLE = Path(__file__).parents[2] / "examples" / "tenant_gateway.py"


def load_example():
    spec = importlib.util.spec_from_file_location("tenant_gateway_example", EXAMPLE)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


async def test_example_authenticates_isolates_and_reports_health(tmp_path):
    example = load_example()
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'server.db'}")
    await example.setup(engine)
    app = example.create_app(engine)

    def client(token: str | None) -> httpx.AsyncClient:
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        return httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://gateway",
            headers=headers,
        )

    async with app.router.lifespan_context(app):
        async with client("acme-phone-token") as acme:
            mutation = {
                "mutation_id": "00000000-0000-4000-8000-000000000001",
                "client_id": "acme-phone",
                "entity": "tasks",
                "entity_id": "1",
                "operation": "create",
                "payload": {"title": "acme only"},
                "base_version": 0,
                "created_at": "2026-12-05T00:00:00Z",
            }
            response = await acme.post(
                "/v1/sync/mutations", params={"layout": 0}, json=[mutation]
            )
            assert response.status_code == 200, response.text
            mixed = await acme.post(
                "/v1/sync/mutations",
                params={"layout": 0},
                json=[
                    {**mutation, "mutation_id": str(uuid4()), "entity_id": "2"},
                    {
                        **mutation,
                        "mutation_id": str(uuid4()),
                        "client_id": "globex-tablet",
                    },
                ],
            )
            assert mixed.status_code == 403
            page = await acme.get("/v1/sync/changes", params={"layout": 0})
            assert [item["entity_id"] for item in page.json()["changes"]] == ["1"]
            assert (await acme.get("/health/ready")).status_code == 200
        async with client("globex-tablet-token") as globex:
            page = await globex.get("/v1/sync/changes", params={"layout": 0})
            assert page.status_code == 200 and page.json()["changes"] == []
            lookup = {
                "mutation_id": mutation["mutation_id"],
                "client_id": "globex-tablet",
                "fingerprint_version": 1,
                "fingerprint": "0" * 64,
            }
            for body in (lookup, {**lookup, "mutation_id": str(uuid4())}):
                history = await globex.post(
                    "/v1/sync/mutation-history", params={"layout": 0}, json=body
                )
                assert history.status_code == 200
                assert history.json() == {
                    "state": "not_found_ambiguous",
                    "result": None,
                    "epoch": None,
                }
            unsupported = await globex.post(
                "/v1/sync/mutation-history",
                params={"layout": 0},
                json={**lookup, "fingerprint_version": 2},
            )
            assert unsupported.status_code == 422
        async with client(None) as anonymous:
            response = await anonymous.get("/v1/sync/changes", params={"layout": 0})
            assert response.status_code == 422  # missing credentials
        async with client("forged-token") as forged:
            response = await forged.get("/v1/sync/changes", params={"layout": 0})
            assert response.status_code == 401
