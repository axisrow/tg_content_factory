# CLI Dangerous-Operations Testing Guide

> **Disclaimer:** Operations described here write to real Telegram accounts.
> They may create channels, send messages, delete messages, send authentication
> codes via SMS, or interact with BotFather.  Always use a dedicated test
> account — never your primary personal account.

---

## Automated (gated) tests

The following operations have automated pytest tests in
`tests/cli_real_tg_integration/manual/`.  They are skipped by default and only
run when both gate environment variables are set:

```
RUN_CLI_REAL_TG_LIVE=1 RUN_REAL_TELEGRAM_MANUAL=1 pytest tests/cli_real_tg_integration/manual/ -v
```

| Test file | Operation | Cleanup |
|---|---|---|
| `test_dialogs_create_channel_cleanup.py` | Create private broadcast channel | `dialogs delete <id> --yes` on the channel the account created — `dialogs leave` refuses the creator (#2341) |
| `test_dialogs_create_group_cleanup.py` | Create a scratch group | `dialogs delete <id> --yes` on the group the account created — `dialogs leave` refuses the creator (#2341) |

### Test account requirements

- A connected Telegram account in the live database (check with `account list`);
  without one the tests skip.

---

## Manual-only runbooks

The operations below have **no automated tests**.  Run them manually in a
sandbox environment and follow the rollback steps before finishing.

### Setup: sandbox environment

1. Use a dedicated test Telegram account (separate SIM or virtual number).
2. Set `CLI_REAL_TG_ROOT` to the project root containing the live `config.yaml`
   and database.
3. Confirm the account is connected: `python -m tg_agent.main account list`.

---

### SMS authentication (`account send-code` / `verify-code`)

**Risk:** Sends a real SMS to the phone number.  Cannot be cancelled once sent.

**Steps:**

```bash
# 1. Request the code
python -m tg_agent.main account send-code --phone +1XXXXXXXXXX

# 2. Enter the code received via SMS
python -m tg_agent.main account verify-code --phone +1XXXXXXXXXX --code 12345
```

**Rollback:** If the session is not wanted, delete it.  The command takes the
account id (the `ID` column of `account list`), not the phone:

```bash
python -m tg_agent.main account list
python -m tg_agent.main account delete <ACCOUNT_ID>
```

---

### Admin rights mutation (`dialogs edit-admin`)

**Risk:** Grants or revokes admin rights in a group/supergroup.  Requires a
second participant in the sandbox group.

**Prerequisites:**

1. A sandbox supergroup or group created for testing.
2. A second test user ID (numeric Telegram user ID) who is already a member.

**Steps:**  The command takes the chat and the user as positional arguments
(`<chat> <user>`: a numeric ID or a `@username` for either).

```bash
# Grant admin rights (custom title, every right)
python -m tg_agent.main dialogs edit-admin \
  --phone +1XXXXXXXXXX \
  <GROUP_ID> <TARGET_USER_ID> \
  --title "Test Admin" \
  --yes

# Verify with participants list
python -m tg_agent.main dialogs participants --phone +1XXXXXXXXXX <GROUP_ID>
```

**Rollback:** Remove admin rights (`--no-admin` demotes):

```bash
python -m tg_agent.main dialogs edit-admin \
  --phone +1XXXXXXXXXX \
  <GROUP_ID> <TARGET_USER_ID> \
  --no-admin \
  --yes
```

---

### Permissions mutation (`dialogs edit-permissions`)

**Risk:** Changes send/media permissions of one member of a group.

**Prerequisites:** A sandbox group where you are the creator.

**Steps:**  `dialogs edit-permissions` restricts **one member** of the group:
the chat and the user are positional arguments (`<chat> <user>`), and each
permission is `--send-messages`/`--send-media` with an explicit value
(`true|false`, `yes|no`, `1|0`, `on|off`).  Repeat the command per member; it
does not change the rights of all members at once.

```bash
# Restrict one member from sending messages
python -m tg_agent.main dialogs edit-permissions \
  --phone +1XXXXXXXXXX \
  <GROUP_ID> <TARGET_USER_ID> \
  --send-messages false \
  --yes

# Verify effect
python -m tg_agent.main dialogs participants --phone +1XXXXXXXXXX <GROUP_ID>
```

**Rollback:** Restore the member's permissions:

```bash
python -m tg_agent.main dialogs edit-permissions \
  --phone +1XXXXXXXXXX \
  <GROUP_ID> <TARGET_USER_ID> \
  --send-messages true \
  --yes
```

---

### Kick participant (`dialogs kick`)

**Risk:** Removes a participant from a group.

**Prerequisites:** A sandbox group with a second test account as member.

**Steps:**  The chat and the user are positional arguments (`<chat> <user>`).

```bash
python -m tg_agent.main dialogs kick \
  --phone +1XXXXXXXXXX \
  <GROUP_ID> <TARGET_USER_ID> \
  --yes
```

**Rollback:** Re-invite the kicked user: `dialogs add-member` (below) or an invite link.

---

### Membership (`dialogs add-member` / `dialogs export-invite`)

**Risk:** Adds a user or bot to a group or channel; creates an invite link that
admits whoever holds it.  Neither has an automated test — they are covered
offline against a fake sender (`tests/test_dialogs_membership_writes.py`, #2301).

**Prerequisites:** A sandbox group or channel the test account created; a test
bot, or a second test account to join by the link.

**Steps:**

```bash
# Add a bot to a fresh group (a supergroup takes channels.inviteToChannel)
python -m tg_agent.main dialogs add-member <GROUP_ID> @<TEST_BOT> \
  --phone +1XXXXXXXXXX --yes

# Verify: the bot is listed, and it sees the chat
python -m tg_agent.main dialogs participants --phone +1XXXXXXXXXX <GROUP_ID>

# Export a one-off link, then join with the second account
python -m tg_agent.main dialogs export-invite <GROUP_ID> \
  --phone +1XXXXXXXXXX --title "QA" --usage-limit 1 --expire-date 2030-01-01T00:00:00Z
python -m tg_agent.main dialogs join https://t.me/<LINK> --phone +1<SECOND_ACCOUNT>
```

**Rollback:** Kick the member (`dialogs kick <GROUP_ID> @<TEST_BOT> --yes`).  A
link ends by its own `--expire-date`; one exported without limits has to be
revoked in the Telegram app.

---

### Notification bot setup (`notification setup` / `notification delete`)

**Risk:** Creates a real Telegram bot via BotFather interaction.  Requires the
connected account to initiate a BotFather session.

**Prerequisites:** A connected Telegram account with BotFather accessible.

**Steps:**  Neither command takes an option — the BotFather conversation runs on
the notification account (`notification set-account --phone …`; by default the
primary one).

```bash
# Interactive setup — follow BotFather prompts
python -m tg_agent.main notification setup

# Verify the bot is registered
python -m tg_agent.main notification status
```

**Rollback:** Delete the notification bot configuration:

```bash
python -m tg_agent.main notification delete
```

> To also delete the bot from Telegram, open a chat with @BotFather and use
> `/deletebot`, then select the bot created during the test.

---

## Verifying results and rollback checklist

After each manual scenario, confirm state is clean:

- [ ] `account list` — no unexpected accounts remain.
- [ ] `dialogs list` — test channels/groups are left or deleted.
- [ ] `notification status` — no stale bot configurations.
- [ ] Check Telegram client directly for any artefacts (test channels, test
      messages, admin badges).
