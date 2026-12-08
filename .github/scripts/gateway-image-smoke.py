"""Assert one durable business effect across the two Compose gateway replicas."""

import json
from datetime import UTC, datetime
from urllib.request import Request, urlopen
from uuid import uuid4


def request(port: int, path: str, body=None):
    encoded = json.dumps(body).encode() if body is not None else None
    with urlopen(
        Request(
            f"http://127.0.0.1:{port}{path}",
            data=encoded,
            headers={"Content-Type": "application/json"},
        ),
        timeout=10,
    ) as response:
        return json.load(response)


def main():
    for port in (8000, 8001):
        request(port, "/health/ready")
    mutation = {
        "mutation_id": str(uuid4()),
        "entity": "task",
        "entity_id": "image-smoke",
        "client_id": "image-qualification",
        "operation": "create",
        "payload": {"status": "open"},
        "created_at": datetime.now(UTC).isoformat(),
    }
    expected = request(8000, "/v1/sync/mutations", [mutation])
    assert len(expected) == 1 and expected[0]["status"] == "applied"
    assert request(8001, "/v1/sync/mutations", [mutation]) == expected
    feed = request(8001, "/v1/sync/changes?cursor=0")
    assert [row["entity_id"] for row in feed["changes"]] == ["image-smoke"]
    assert feed["cursor"] == 1
    print(
        json.dumps(
            {
                "passed": True,
                "replicas": 2,
                "feed_count": len(feed["changes"]),
                "replay_result_matches": True,
            }
        )
    )


if __name__ == "__main__":
    main()
