# omniLITE
Tiny OpenAI-compatible gateway. Add provider keys → build a combo (list of models) → get ONE API key for any coding agent.

No dependencies, no build step: just Node.js 18 or newer.

## Run
    git clone https://github.com/Torevar4X/OM-LITE.git
    cd OM-LITE
    node server.js
Open http://localhost:20128 and follow the two steps:
1. **Provider keys**: add an API key for each provider you want to use (OpenRouter, Groq, Cerebras, Gemini, Mistral, NVIDIA, GitHub Models, SambaNova, or any OpenAI-compatible URL).
2. **Combos**: pick models from the providers you have keys for, order them, save. Each combo gets its own `sk-omni-…` key.

Use **Test all models** on a combo to check every model in it, and remove the ones that fail.

## Use in an agent (OpenCode, Cline, Roo, Kilo, Continue, Aider…)
- Base URL: `http://localhost:20128/v1`
- API key: the combo's `sk-omni-…` key
- Model: the combo name (any value works – the key decides the combo)

**Connect an agent** on a combo shows ready-made config for each agent. For OpenCode, **Save to OpenCode** writes the combo into `opencode.json` for you (global or per project), keeping your other settings and saving the old file as `opencode.json.bak`.

## Behaviour
- **fallback**: tries models in order; **round-robin**: rotates start model; **race**: starts the next model in parallel if the current one hasn't answered after a few seconds (fastest wins).
- 429/402 → that key+model sleeps (Retry-After, doubling, max 15 min) and the next key/model is tried.
- 401 → the whole key sleeps 5 min. 403 → only that key+model sleeps 30 min (providers such as OpenRouter reject single models with 403).
- If everything is paused, only the 3 rate-limited candidates whose pause ends soonest are tried; 401/403-paused ones are never tried while paused.
- Other keys of the same provider are used automatically (rotation).
- Env: `PORT`, `HOST` (default 127.0.0.1), `ADMIN_TOKEN` (needed if you expose it beyond localhost), `OMNI_TIMEOUT`, `OMNI_STALL`, `OMNI_RESUME`.
- Keys are stored in plain text in `data/db.json` (git-ignored). Keep it local.
- The admin API rejects cross-site requests, so other websites open in your browser cannot change your providers or keys.
- If `data/db.json` is damaged, omniLITE refuses to start (it never overwrites it with an empty one) and saves a copy as `db.json.corrupt-<time>`.
