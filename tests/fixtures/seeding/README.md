# Seeding fixtures — SYNTHETIC

Everything in this directory is invented for the offline evidence of #1793 (epic #1751):

- `synthetic_chat.jsonl` — a hand-written chat history (a courtyard board-game club): invented
  speakers, lines, dates and ids. Nothing was collected from any chat, no real person is imitated.
  The first line is `_meta`; the chat is stored under the bare id `1900000001`
  (`-1001900000001` in the Telegram-marked spelling).
- `synthetic_personas.json`, `synthetic_scenario.json` — a composer output for that chat:
  the same invented speakers, placeholder phones (`+7900000000N`, no account behind them), and a
  dialogue on a topic none of the windows holds.

They are read by `tests/test_seeding_offline_chain.py` through the production CLI against a
throwaway project root. No Telegram, no real account.
