# wa-publisher

Online scheduled publisher for **WA Theme Planner**.

Every 5 minutes, `.github/workflows/wa-social-poster.yml` runs `online_poster.py`, which:
1. Queries Neon (`theme_planner_queue`) for pending posts due in `Europe/Amsterdam` time.
2. Publishes each due post (image + caption) to **Bluesky** and **X via Buffer**.
3. Deletes the post from `theme_planner_queue` in Neon once published.

## Required GitHub Secrets

Add these in **Settings → Secrets and variables → Actions**:
- `NEON_OWNER_URL`
- `BLUESKY_HANDLE`
- `BLUESKY_APP_PASSWORD`
- `BUFFER_API_KEY`
- `BUFFER_X_CHANNEL_ID`
