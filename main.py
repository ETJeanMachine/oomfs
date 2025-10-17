import asyncio
import os
from datetime import datetime, timezone
import aiohttp
import json
from dotenv import load_dotenv

_ = load_dotenv()

HOST_DID = os.getenv("HOST_DID")
POSTER_DID = os.getenv("POSTER_DID")
POSTER_PASSWD = os.getenv("POSTER_PASSWD")
SERVICE = os.getenv("SERVICE")
PDS = os.getenv("PDS")


async def fetchGraph(nsid: str) -> set[str]:
    graph = set()
    endpoint = f"/xrpc/{nsid}"
    type = nsid.split("get")[-1].lower()
    async with aiohttp.ClientSession(trust_env=True) as session:
        cursor = None
        while True:
            url = f"{SERVICE}{endpoint}?actor={HOST_DID}"
            if cursor:
                url += f"&cursor={cursor}"

            async with session.get(url) as response:
                data = await response.json()
                graph_response = data[type]
                graph.update({record["did"] for record in graph_response})

                cursor = data.get("cursor")
                if not cursor:
                    break
    return graph


def buildPing(oomfs: set[str]):
    facets: list[dict[str, object]] = []
    for did in oomfs:
        facets.append(
            {
                "$type": "app.bsky.richtext.facet",
                "index": {
                    "byteStart": 0,
                    "byteEnd": 0,
                },
                "features": [
                    {
                        "$type": "app.bsky.richtext.facet#mention",
                        "did": did,
                    }
                ],
            }
        )

    data = {
        "text": "hi @oomfs",
        "$type": "app.bsky.feed.post",
        "langs": ["en"],
        "facets": facets,
        "createdAt": datetime.now(timezone.utc).isoformat(),
    }
    record = {
        "repo": POSTER_DID,
        "collection": "app.bsky.feed.post",
        "record": data,
    }
    return record


async def postRecord(record):
    async with aiohttp.ClientSession(trust_env=True) as session:
        auth_data = {
            "identifier": POSTER_DID,
            "password": POSTER_PASSWD,
        }
        async with session.post(
            f"{PDS}/xrpc/com.atproto.server.createSession", json=auth_data
        ) as auth_response:
            auth_response.raise_for_status()
            auth_result = await auth_response.json()
            access_token = auth_result["accessJwt"]

        headers = {"Authorization": f"Bearer {access_token}"}
        async with session.post(
            f"{PDS}/xrpc/com.atproto.repo.createRecord", json=record, headers=headers
        ) as response:
            response.raise_for_status()
            result = await response.json()

        return result


async def main():
    follows, followers = await asyncio.gather(
        fetchGraph("app.bsky.graph.getFollows"),
        fetchGraph("app.bsky.graph.getFollowers"),
    )
    oomfs = follows.intersection(followers)
    record = buildPing(oomfs)
    print(record)
    await postRecord(record)


asyncio.run(main())
