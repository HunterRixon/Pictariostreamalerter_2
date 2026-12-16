# Picarto stream logger for Railway

Keep the live Discord alert and let the watcher do the spreadsheet work. It edits that same alert when a session ends and adds one row to `Streamtimes.xlsx`. The workbook includes all completed sessions. You can pin one Discord message and always download the latest copy from it.

## Upgrade your existing Railway service

1. **Pick a quiet moment.** Switch over while the watched channel is offline if possible. The old script's JSON only tracked an active session. A first deployment during a stream starts timing from the first new check and may post another live alert.
2. **Add storage first.** On the [Railway project canvas](https://docs.railway.com/volumes), right-click an empty spot, create a **Volume**, select your existing watcher service and enter `/data` for its mount path. If that service already has a volume, keep it. The watcher reads Railway's mount path automatically. Apply the change. Railway charges for stored data.
3. **Set the variables** in the service's **Variables** tab. Keep `CHANNEL_NAME` and `DISCORD_WEBHOOK_URL`. Choose a workbook destination below. Keep webhook URLs private. Anyone who has one can post through it.
4. **Upload the extracted files** to the root of the repository or directory Railway builds. If you use GitHub, choose **Add file → Upload files**, select the contents of the unzipped folder and commit to the branch Railway watches. Include `Dockerfile`, `requirements.txt`, `template.xlsx` and all four Python files. Replace the old script of the same name. Uploading the ZIP alone won't deploy the app.
5. **Run one worker.** Leave Serverless off and clear any old cron schedule or HTTP health check. The Dockerfile supplies the start command. If you have a custom start command, clear it or use `python Pictariostreamalerter2.py`. There is no public website or port to configure. Deploy the changes. If combining several watchers into one, stop the old copies so you only get one alert per stream.
6. **Check Deploy Logs.** Look for `Watching`, an initial status for each channel and `Saved Streamtimes.xlsx`. An empty workbook is normal before the first session finishes. Once a stream ends, look for `Discord alert updated` and, if enabled, `Discord workbook updated`.

If you deploy using the Railway CLI, check `railway status` in the linked project and run `railway up --service YOUR_SERVICE` from the extracted folder. Choose your existing service. The variables and volume belong to that service.

## Where to get the spreadsheet

| Value of `REPORT_WEBHOOK_URL` | What happens |
| --- | --- |
| A webhook URL from a private Discord channel | Recommended. Only people who can read that channel get the workbook. The regular alerts stay in their current channel. |
| `same` | Everyone in the alerts channel can download the entire history, including any imported rows. Use this only if that is what you want. |
| Leave unset | The workbook stays on the Railway volume. No spreadsheet goes to Discord. |

To get a private webhook, open **Edit Channel → Integrations → Webhooks** in a private Discord text channel, create a webhook and copy its URL into the Railway variable. You can use an existing webhook too. No Discord bot account is needed.

The first completed session, or the first import with history, creates a **Picarto stream history** message. Pin that message once. The app replaces its attachment on each update. Download a fresh copy from the message when you want the latest rows. A file you already downloaded stays as it was. Edits to that copy never sync back.

To download without Discord, run this from a folder linked to the right Railway project, choose the watcher's volume when prompted and use a fresh destination filename.

```sh
railway volume files download /Streamtimes.xlsx ./Streamtimes-download.xlsx
```

The CLI uses paths relative to the volume root. With the default mount, the same file inside the container is `/data/Streamtimes.xlsx`.

## Bring over an existing Excel log (optional)

Keep the original safe. The importer reads only the first three columns of the first worksheet, using these exact headers in row 1.

| Streamer | Started | Ended |
| --- | --- | --- |
| ExampleInk | 2026-04-01 22:10:00 UTC | 2026-04-02 01:15:00 UTC |

It accepts the UTC text format shown above or Excel date/time values in UTC using the 1900 calendar. Extra columns are ignored. It recalculates dates, times and duration, leaving unknown viewer data blank. **Every imported streamer will appear in the shared workbook** if Discord workbook delivery is on. Importing history does not subscribe you to those channels.

1. Check that your local copy is saved and closed. If your latest file has another name, change the first path in the command. Keep the second path as shown.
2. From a linked project with the [Railway CLI](https://docs.railway.com/cli/volume), upload a copy to the watcher's volume. Keep personal history out of GitHub.

   ```sh
   railway volume files upload ./Streamtimes.xlsx /history.xlsx
   ```

3. Restart the service. Look for `History import added` in Deploy Logs. The import sends no individual historical alerts. It publishes one updated workbook if you enabled that option.
4. Check the totals in the new file. The original upload may stay on the volume. A repeat import skips matching streamer names and UTC starts, including case differences. It does not overwrite earlier rows. A malformed row cancels the whole import and the watcher keeps running.

The old script did not keep a list of completed sessions. Streams absent from both your spreadsheet and the new database cannot be reconstructed automatically.

## Settings

| Railway variable | Default | Meaning |
| --- | --- | --- |
| `CHANNEL_NAME` | Required | One Picarto name, or comma-separated names such as `ExampleInk,ExampleStudio`. All share the same alerts destination and workbook. |
| `DISCORD_WEBHOOK_URL` | Required | The existing alert webhook. An optional `thread_id` query parameter is supported. |
| `REPORT_WEBHOOK_URL` | Unset | Choose the workbook destination above. |
| `CHECK_INTERVAL_SECONDS` | `60` | Time between checks of each channel. A shorter interval makes more API calls. |
| `OFFLINE_CONFIRMATIONS` | `2` | Number of successful offline results needed. Set to `1` for the original immediate behaviour. |
| `DISPLAY_TIMEZONE` | `Australia/Sydney` | Time zone for the two additional local columns. Use an IANA name such as `Europe/London` or `UTC`. |
| `DATA_DIR` | `./data` | Local testing only. Railway supplies `RAILWAY_VOLUME_MOUNT_PATH` automatically. |

## Reading the workbook

**Streams** lists the newest starts first. The original eight columns stay in order. Started and Ended are UTC, as are the separate date and time columns. Duration uses the full UTC timestamps, so it works over midnight and daylight-saving changes. The local columns use the configured time zone. Filter using the arrows in the header row.

Title and category use the last available live information. Peak and average viewers use only live checks with a valid viewer count. A blank means unavailable. A zero is a real observation. The average gives each observation equal weight.

**Summary** counts completed streams and calculates total time and average duration for each streamer and across all streams. Overlapping streams count separately. The totals include rows hidden by filters.

### How accurate are the times?

The watcher checks Picarto once per minute by default. Start and end times are estimates. If a stream starts and finishes between checks, the watcher can miss it. A brief disconnect followed by another live check stays in the same row. Two successful offline checks confirm the end, using the time of the first one. Missing or invalid API replies never count as offline.

If monitoring begins mid-stream, timing starts at the first live observation. After a gap longer than three check intervals, an offline result uses one interval after the last known live check as an estimated end. Live results on both sides of a long gap stay in one session, which can overstate duration. The **Timing notes** column flags these cases.

## Keeping your history

`streams.sqlite3` on the volume holds the history, open sessions and Discord message IDs. The app builds a new workbook at startup and whenever the completed count changes. If Excel export fails, the last good file stays in place and the next check retries. It will also rebuild a missing workbook. Avoid deleting or detaching the volume. Consider [scheduled volume backups](https://docs.railway.com/volumes/backups) in Railway's **Backups** tab.

Discord failures do not erase saved sessions. The watcher backs off and retries pending alerts. A deleted message is recreated on its next update. If Discord accepts a new message but the reply is lost before the ID is saved, a retry can cause an extra message. The database still holds one stream.

| Symptom | Check |
| --- | --- |
| The worker stops with a volume warning | Attach a real volume to this service. Leave Railway's automatic mount variable alone. |
| Picarto HTTP 404 | Check the spelling in `CHANNEL_NAME`. Enter names without URLs. |
| Discord HTTP 401, 403 or 404 | Check the relevant webhook in Railway Variables. Replace it if it was removed or revoked. |
| Discord HTTP 413 | The workbook may exceed Discord's upload limit. Download it from the volume. |
| No workbook message | Check the report variable and confirm at least one row has been logged or imported. |
| Stream still appears live | Allow the confirmation interval. Check Deploy Logs for Picarto failures. |

## Local checks

Use Python 3.12 with the included requirements. These tests use simulated APIs and temporary databases.

```sh
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
```

With environment variables set, `python Pictariostreamalerter2.py --check` validates configuration and opens SQLite without contacting either service. Running without `--check` starts the real watcher and can post to Discord.

[Railway Dockerfile deployment](https://docs.railway.com/builds/dockerfiles) · [Railway volumes](https://docs.railway.com/volumes) · [Discord webhook API](https://docs.discord.com/developers/resources/webhook)
