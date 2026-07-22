# Grizzly SMS Hunter (Apple / Turkey)

Python script to grab an **Apple** SMS verification code on a **Turkish** virtual
number from [GrizzlySMS](https://grizzlysms.com) (sms-activate compatible API).

It hunts continuously, targets the providers that actually deliver the SMS
(skipping the "burned" ones that never do), keeps trying 24/7, beeps when it
catches a number, and polls for the code automatically.

## Easy install (Windows, no coding needed)

1. **Get the files:** on this GitHub page click the green **`Code`** button →
   **Download ZIP**. Unzip it anywhere (e.g. your Desktop).
2. **Install Python** (one time): https://www.python.org/downloads/ → run the
   installer → on the first screen **tick "Add python.exe to PATH"** → Install.
3. **Get your GrizzlySMS API key** from your GrizzlySMS account page (copy it).
4. **Double-click `START.bat`.** It installs what it needs, asks for your API
   key the first time (**right-click in the black window to paste it**, then
   Enter), and starts hunting. That's it.

When it beeps and shows a number, type it into Apple: country **+90**, then the
10 digits **without** the leading `90`. Leave the window open; it's normal for
it to run a long time before it catches one.

> Windows may show a blue "Windows protected your PC" box the first time —
> click **More info → Run anyway** (it's just an unsigned .bat script).

---

## Requirements (manual install)
- Python 3 ([python.org](https://www.python.org/downloads/) — tick "Add to PATH")
- One dependency: `pip install requests`
- A GrizzlySMS account with balance and an API key.

## Setup

**1. Your API key goes in an environment variable — NEVER in the code.**
PowerShell (Windows):
```powershell
setx GRIZZLY_API_KEY "your_real_key_here"
```
Close and reopen PowerShell after `setx`. (macOS/Linux: `export GRIZZLY_API_KEY="..."`.)

**2. Install the dependency:**
```powershell
pip install requests
```

**3. (Optional) tweak the config** at the top of `grizzly_apple_sms.py`:
- `SERVICE` / `COUNTRY` — `wx` = Apple, `62` = Turkey.
- `PRIORITY_PROVIDER_IDS` — providers hunted first. **406 and 393** are the ones
  confirmed to deliver the Apple SMS (they rotate in/out of stock — be patient).
- `EXCEPT_PROVIDER_IDS` — the "burned" providers to skip (they never text).
- `UNATTENDED = True` — run 24/7 without keyboard prompts.
- `NTFY_TOPIC` — optional free phone push (get the "ntfy" app, invent a topic).
- `REQUESTS_PER_SECOND` — lower it if you see `429` rate-limit lines.

## Run
```powershell
python grizzly_apple_sms.py
```
When it catches a number it beeps and prints it big. Type it into Apple
(country **+90**, then the 10 digits without the leading `90`), and wait — it
polls for the code and beeps again when it arrives.

## Notes
- The **good providers are scarce**: expect to leave it running for hours. It
  auto-restarts and keeps probing.
- A number that gets no SMS auto-expires and is **refunded**, so hunting the
  right providers is nearly risk-free (just costs time). In unattended mode the
  script also cancels a held number before giving up on it.
- The API does **not** return which provider a number came from — check your
  **web purchase history** to see the exact `provider_id`.

## Security
Your API key is read from the `GRIZZLY_API_KEY` env var and is **never stored in
these files**, so it's safe to fork/share. Don't paste your key into the code and
don't commit it.
