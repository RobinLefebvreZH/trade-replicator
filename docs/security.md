# Security

What this software protects against, what it does not, and how to run it so
that the difference matters as little as possible.

It places real orders on real accounts. The honest summary is that the code has
not been audited by anyone, and that the machine it runs on is the real
boundary. Everything below follows from that.

## What an attacker would be after

1. **Placing orders on your accounts.** The Hub cannot log in to a broker, but
   it can queue commands that an already-running Executor will carry out.
2. **The secrets in `.env`**: the Telegram token, the webhook URL, the Hub
   token, the dashboard password hash.
3. **Your trading record**, in `data/hub.db`.
4. **Turning the safety rails off**, which is worse than any single bad order:
   clearing the kill switch, raising risk, resetting a breaker, arming a live
   account.

## What it does not hold

The Hub never sees a broker password. Both EAs run inside terminals you logged
into yourself, and the only credentials that exist in this project are its own:
the dashboard password and the Hub token. A cloud copier has to hold the keys
to your accounts. This one has nothing to steal that would let someone log in
as you.

## Defences in place

| Attack | Defence |
|---|---|
| A page you visit sends writes to `127.0.0.1` in the background | Writes carrying a cross-site `Origin` or `Sec-Fetch-Site` are refused with 403 and logged. The EAs send neither header, so they are unaffected |
| A hostile domain resolves to `127.0.0.1` so its page is same-origin (DNS rebinding) | The `Host` header must name this machine, or be listed in `HUB_ALLOWED_HOSTS` |
| Anyone who reaches the page controls copying | Optional dashboard password. Once set, every route a person can reach needs a signed session cookie: `HttpOnly`, `SameSite=Strict` |
| The password is read from the config | Stored as a salted scrypt hash, never in clear |
| The token is guessed a character at a time by timing | Compared with `hmac.compare_digest` |
| Repeated guessing | Alert after ten failures from one address in five minutes |
| Request flooding | Per-address limit, 900 a minute by default, 429 beyond it |
| Secrets readable by other users of the machine | `.env`, `accounts.yaml` and the database are 0600, the data directory 0700, and anything already loose is tightened at startup |
| The Hub is exposed to a network by accident | It refuses to start on a non-loopback address without a token, an allowed host and an explicit `HUB_ALLOW_INSECURE` |
| A development server facing the internet | Served by waitress when installed |
| An oversized or malformed body | 256 KB cap, strict JSON parsing |
| SQL injection | Every query is parameterised. No string building with user input |
| Script injection into the dashboard | Every value from an EA, a broker or the calendar goes through escaping or `textContent` |
| A compromised dependency release | `requirements.txt` pins exact versions with hashes; install with `--require-hashes` |
| "Who armed the live account at 2am" | Append-only audit trail with time and address, shown under the profile icon, Security |

## What it does not protect against

- **Anyone with an account on the machine.** They can read the database, edit
  the config, and attach a debugger. Treat the machine as the boundary.
- **Anyone at an unlocked keyboard**, unless a dashboard password is set.
- **Network interception.** There is no TLS. On loopback that is fine. Across a
  network it is not, and the Hub says so when you make it listen on one.
- **A compromised MT5 terminal.** If an attacker controls the terminal, the Hub
  is the least of the problem.
- **Your broker account itself.** The Hub holds no broker credentials, so it
  cannot protect them either.
- **Deliberate misconfiguration.** Pointing a live account at the wrong login
  is still possible; arming exists to make it deliberate rather than silent.

## Running it safely

**On a laptop.** The defaults are right: loopback only, no token needed. Set a
dashboard password if anyone else uses the machine.

**On a VPS**, which is the setup worth being careful about:

1. Do not expose the Hub's port. Bind to `127.0.0.1` and reach it through an
   SSH tunnel: `ssh -L 5001:127.0.0.1:5001 user@vps`. Then browse to
   `http://127.0.0.1:5001` on your own machine.
2. If you must bind to a network address, set `HUB_AUTH_TOKEN`,
   `HUB_ALLOWED_HOSTS`, `HUB_ALLOW_INSECURE`, and put a TLS proxy in front.
   Without the proxy, the token and every trade cross the network in clear.
3. **Do not open RDP to the internet.** This is how these machines are actually
   lost, not through the application. Allowlist your own address in the
   firewall, or reach the desktop through a VPN.
4. Set a dashboard password.
5. Keep the machine updated, and do not use it for anything else.

**In both cases**

- Set an alert transport. A failure nobody hears about is the dangerous kind.
- Back up `data/hub.db`. It is your trading record and it is not replaceable.
- Never commit `.env` or `config/accounts.yaml`. Both are in `.gitignore`, and
  CI scans every push for secrets.
- In MT5, think about where passwords are saved. Anyone at that terminal can
  trade the account whatever this software does.

## Reporting something

If you find a hole, open an issue without the details and say you have one, or
reach me privately first.
