"""Create the fake teams from config/teams.seed.yaml and print a fresh API key for each.

    uv run python -m gateway.seed            (or: make seed)

Uses the gateway's admin API, so it works against any running gateway. Teams that
already exist are reused; each run issues new keys (old keys keep working).
"""

import asyncio
import os
from pathlib import Path

import httpx
import yaml

SEED_FILE = Path(__file__).resolve().parent.parent / "config" / "teams.seed.yaml"


def load_seed_teams(path: Path = SEED_FILE) -> list[dict]:
    return yaml.safe_load(path.read_text())["teams"]


async def ensure_teams_and_keys(gateway_url: str, admin_key: str) -> dict[str, str]:
    """Return {team name: new API key} for every seed team."""
    admin = {"X-Admin-Key": admin_key}
    async with httpx.AsyncClient(base_url=gateway_url, timeout=10) as client:
        for team in load_seed_teams():
            resp = await client.post("/admin/teams", headers=admin, json=team)
            if resp.status_code not in (201, 409):  # 409: already exists
                resp.raise_for_status()
        listed = await client.get("/admin/teams", headers=admin)
        listed.raise_for_status()
        ids = {t["name"]: t["id"] for t in listed.json()}
        keys = {}
        for team in load_seed_teams():
            body = {"team_id": ids[team["name"]]}
            resp = await client.post("/admin/keys", headers=admin, json=body)
            resp.raise_for_status()
            keys[team["name"]] = resp.json()["key"]
    return keys


async def main() -> None:
    url = os.getenv("GATEWAY_URL", "http://localhost:8000")
    keys = await ensure_teams_and_keys(url, os.getenv("ADMIN_API_KEY", "dev-admin-key"))
    print("API keys (shown once; paste one into the dashboard Playground):")
    for name, key in keys.items():
        print(f"  {name:<11} {key}")


if __name__ == "__main__":
    asyncio.run(main())
