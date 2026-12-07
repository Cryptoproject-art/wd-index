"""Fetch public Workday job boards and forward each snapshot to FEED_URL."""
import asyncio
import os
import random
import sys

import httpx

UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/131.0 Safari/537.36", "Accept": "application/json", "Content-Type": "application/json"}
FEED, KEY = os.environ["FEED_URL"], os.environ["FEED_KEY"]
SHARD, SHARDS = int(os.environ.get("SHARD", 0)), int(os.environ.get("SHARDS", 1))
CONC, MAX = int(os.environ.get("CONC", 6)), 10000
stats = {"ok": 0, "empty": 0, "err": 0, "jobs": 0, "429": 0}


async def board(client, sem, slug):
    host, site = slug.split("/", 1)
    base = f"https://{host}.myworkdayjobs.com/wday/cxs/{host.split('.')[0]}/{site}/jobs"
    async with sem:
        posts, total, off = [], None, 0
        try:
            while total is None or off < min(total, MAX):
                for tries in range(5):
                    r = await client.post(base, headers=UA, timeout=40,
                                          json={"appliedFacets": {}, "limit": 20, "offset": off, "searchText": ""})
                    if r.status_code != 429:
                        break
                    stats["429"] += 1
                    await asyncio.sleep(10 * (tries + 1) + random.random() * 5)
                if r.status_code != 200:
                    stats["err"] += 1
                    print("wd", r.status_code, slug, flush=True)
                    return
                d = r.json()
                if total is None:
                    total = d.get("total") or 0
                page = d.get("jobPostings") or []
                if not page:
                    break
                posts += [{"path": j.get("externalPath"), "title": j.get("title"), "locationsText": j.get("locationsText"),
                           "postedOn": j.get("postedOn"), "remoteType": j.get("remoteType")}
                          for j in page if j.get("externalPath")]
                off += 20
                await asyncio.sleep(0.3)
            if not posts:
                stats["empty"] += 1
                return
            r = await client.post(FEED, headers={"x-feed-key": KEY}, timeout=120,
                                  json={"host": host, "site": site, "total": total, "jobs": posts, "full": len(posts) >= (total or 0)})
            stats["ok" if r.status_code == 200 else "err"] += 1
            stats["jobs"] += len(posts)
            if r.status_code != 200 or stats["ok"] % 50 == 1:
                print("feed", r.status_code, slug, len(posts), r.text[:80], stats, flush=True)
        except (httpx.HTTPError, ValueError) as e:
            stats["err"] += 1
            print("exc", slug, type(e).__name__, str(e)[:80], flush=True)


async def main():
    slugs = [s.strip() for s in open("boards.txt") if s.strip()]
    slugs = [s for i, s in enumerate(slugs) if i % SHARDS == SHARD]
    random.shuffle(slugs)
    sem = asyncio.Semaphore(CONC)
    async with httpx.AsyncClient(http2=False, follow_redirects=True) as client:
        await asyncio.gather(*(board(client, sem, s) for s in slugs))
    print(len(slugs), stats)


if __name__ == "__main__":
    asyncio.run(main())
    sys.exit(0)
