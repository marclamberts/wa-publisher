#!/usr/bin/env python3
"""Online scheduled poster: reads due posts from Neon `theme_planner_queue`, publishes to Bluesky + Buffer (X),
and deletes each post from Neon once published.

Designed to run on a 5-minute cron (e.g. GitHub Actions `.github/workflows/wa-social-poster.yml`) or locally:
  python3 online_poster.py          # publish due posts and delete from Neon
  python3 online_poster.py --dry    # show due posts without publishing or deleting
"""
from __future__ import annotations

import argparse
import io
import json
import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import psycopg
import requests
from PIL import Image

TZ = ZoneInfo(os.environ.get("WA_TIMEZONE", "Europe/Amsterdam"))
MAX_LATE_MIN = 360
MAX_BLOB_BYTES = 950_000
NEON_CFG = Path("/Users/marclamberts/Downloads/03 Apps & Agents/WA Match Hub 26-27/config/neon.json")
LOCAL_ENV = Path("/Users/marclamberts/Downloads/Agents/pipelines/eredivisie-opta-pipeline/.env")


def _load_env_fallback() -> None:
    if LOCAL_ENV.exists():
        for line in LOCAL_ENV.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def _neon_url() -> str:
    if os.environ.get("NEON_OWNER_URL"):
        return os.environ["NEON_OWNER_URL"]
    if NEON_CFG.exists():
        return json.loads(NEON_CFG.read_text())["owner_url"]
    raise RuntimeError("NEON_OWNER_URL is not set")


def _prepare_image(raw: bytes) -> tuple[bytes, str, int, int]:
    with Image.open(io.BytesIO(raw)) as img:
        w, h = img.size
        if len(raw) <= MAX_BLOB_BYTES:
            return raw, "image/png", w, h
        rgb = img.convert("RGB")
        for scale in (1.0, 0.85, 0.7):
            nw, nh = int(round(w * scale)), int(round(h * scale))
            cand = rgb if scale == 1.0 else rgb.resize((nw, nh), Image.Resampling.LANCZOS)
            for q in (95, 90, 84, 76):
                buf = io.BytesIO()
                cand.save(buf, format="JPEG", quality=q, optimize=True)
                data = buf.getvalue()
                if len(data) <= MAX_BLOB_BYTES:
                    return data, "image/jpeg", nw, nh
        buf = io.BytesIO()
        cand.save(buf, format="JPEG", quality=70, optimize=True)
        return buf.getvalue(), "image/jpeg", cand.width, cand.height


def _link_facets(text: str) -> list[dict[str, Any]]:
    facets = []
    for m in re.finditer(r"https?://[^\s]+", text):
        u = m.group(0).rstrip(".,!?;:)")
        s = len(text[: m.start()].encode("utf-8"))
        e = s + len(u.encode("utf-8"))
        facets.append({"index": {"byteStart": s, "byteEnd": e},
                       "features": [{"$type": "app.bsky.richtext.facet#link", "uri": u}]})
    return facets


def post_bluesky(text: str, png_bytes: bytes, alt_text: str) -> tuple[str, str]:
    handle = os.environ["BLUESKY_HANDLE"]
    pw = os.environ["BLUESKY_APP_PASSWORD"]
    pds = os.environ.get("BLUESKY_PDS_URL", "https://bsky.social").rstrip("/")
    sess = requests.Session()
    auth = sess.post(f"{pds}/xrpc/com.atproto.server.createSession",
                     json={"identifier": handle, "password": pw}, timeout=15)
    auth.raise_for_status()
    a = auth.json()
    did, jwt = a["did"], a["accessJwt"]
    hdr = {"Authorization": f"Bearer {jwt}"}

    payload, mime, w, h = _prepare_image(png_bytes)
    up = sess.post(f"{pds}/xrpc/com.atproto.repo.uploadBlob",
                   headers={**hdr, "Content-Type": mime}, data=payload, timeout=30)
    up.raise_for_status()
    blob = up.json()["blob"]
    cid = blob.get("ref", {}).get("$link", "")
    cdn_url = f"https://cdn.bsky.app/img/feed_fullsize/plain/{did}/{cid}" if cid else ""

    record: dict[str, Any] = {
        "$type": "app.bsky.feed.post",
        "text": text[:300],
        "createdAt": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z"),
        "embed": {"$type": "app.bsky.embed.images",
                  "images": [{"alt": (alt_text or text)[:1000], "image": blob,
                              "aspectRatio": {"width": w, "height": h}}]},
    }
    facets = _link_facets(text)
    if facets:
        record["facets"] = facets
    cr = sess.post(f"{pds}/xrpc/com.atproto.repo.createRecord", headers=hdr,
                   json={"repo": did, "collection": "app.bsky.feed.post", "record": record}, timeout=15)
    cr.raise_for_status()
    return cr.json()["uri"], cdn_url


def post_buffer(text: str, image_url: str) -> str:
    api_key = os.environ["BUFFER_API_KEY"]
    channel_id = os.environ["BUFFER_X_CHANNEL_ID"]
    x_text = text if len(text) <= 280 else text[:277] + "..."
    post_input: dict[str, Any] = {
        "text": x_text, "channelId": channel_id, "schedulingType": "automatic", "mode": "shareNow",
    }
    if image_url:
        post_input["assets"] = [{"image": {"url": image_url}}]
    mutation = """
    mutation CreatePost($input: CreatePostInput!) {
      createPost(input: $input) {
        ... on PostActionSuccess { post { id text status } }
        ... on MutationError { message }
      }
    }"""
    res = requests.post("https://api.buffer.com",
                        headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
                        json={"query": mutation, "variables": {"input": post_input}}, timeout=20)
    res.raise_for_status()
    data = res.json()
    payload = data.get("data", {}).get("createPost", {})
    if "message" in payload:
        raise RuntimeError(f"Buffer error: {payload['message']}")
    return str(payload.get("post", {}).get("id", ""))


def run(dry: bool = False) -> None:
    _load_env_fallback()
    url = _neon_url()
    now_local = datetime.now(TZ).replace(tzinfo=None)
    now_str = now_local.strftime("%Y-%m-%d %H:%M")

    with psycopg.connect(url, connect_timeout=20) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('public.theme_planner_queue')")
            if cur.fetchone()[0] is None:
                print("theme_planner_queue table does not exist yet; nothing to do.")
                return
            cur.execute(
                """SELECT id, scheduled_at, caption, alt_text, channels, player, image_png
                   FROM theme_planner_queue
                   WHERE status = 'pending' AND scheduled_at <= %s
                   ORDER BY scheduled_at ASC""",
                (now_str,),
            )
            rows = cur.fetchall()
            if not rows:
                print(f"[{now_str}] No due posts in Neon.")
                return

            for row_id, sched_at, caption, alt_text, channels, player, image_png in rows:
                at_dt = datetime.strptime(sched_at, "%Y-%m-%d %H:%M")
                if now_local - at_dt > timedelta(minutes=MAX_LATE_MIN):
                    print(f"[{row_id}] {player} ({sched_at}) is >{MAX_LATE_MIN}m overdue; deleting stale row from Neon.")
                    if not dry:
                        cur.execute("DELETE FROM theme_planner_queue WHERE id = %s", (row_id,))
                        conn.commit()
                    continue

                ch_list = channels if isinstance(channels, list) else json.loads(channels or "[]")
                if dry:
                    print(f"[{row_id}] DRY would post {player} ({sched_at}) to {ch_list}")
                    continue

                cdn_url = ""
                ok_any = False
                if "bluesky" in ch_list and os.environ.get("BLUESKY_HANDLE") and os.environ.get("BLUESKY_APP_PASSWORD"):
                    uri, cdn_url = post_bluesky(caption, bytes(image_png), alt_text)
                    print(f"[{row_id}] Bluesky posted {player}: {uri}")
                    ok_any = True
                if "buffer" in ch_list and os.environ.get("BUFFER_API_KEY") and os.environ.get("BUFFER_X_CHANNEL_ID"):
                    if cdn_url:
                        bid = post_buffer(caption, cdn_url)
                        print(f"[{row_id}] Buffer/X posted {player}: {bid}")
                        ok_any = True
                    else:
                        print(f"[{row_id}] Buffer skipped for {player}: no Bluesky CDN URL")

                if ok_any:
                    cur.execute("DELETE FROM theme_planner_queue WHERE id = %s", (row_id,))
                    conn.commit()
                    print(f"[{row_id}] Deleted from Neon theme_planner_queue.")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry", action="store_true")
    args = ap.parse_args()
    run(dry=args.dry)


if __name__ == "__main__":
    main()
