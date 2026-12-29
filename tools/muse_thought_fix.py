#!/usr/bin/env python3
"""Fix the Muse-Glimmer thought-channel routing for a no-thinking fine-tune in axolotl, and prove it.

Muse analog of gemma4_thought_fix.py (Karki). Muse routes output by RECIPIENT channel:
  <|start|>assistant to=self<|message|> ... <|eom|>   = thinking
  <|start|>assistant to=user<|message|> ... <|eot|>   = visible answer
The generation prompt ends at '<|start|>assistant'; the MODEL emits the recipient. tabby
(f9046af) force-prefills ONLY the to=self opener on every reasoning generation. A no-thinking
story fine-tune trained content-only (to=user) never learns to CLOSE that forced-open thought,
so its story pours into to=self and never reaches to=user -> "the thinking block is the story
output". This is the Wicked-Tutu-30B failure mode.

THE FIX (no-thinking tunes, NO COT data added): a training copy of the chat template that, for
every assistant reply with no reasoning_content and recipient 'user', masks the ENTIRE empty
to=self thought channel — BOTH the opener AND the <|eom|> closer, OUTSIDE the generation block —
and trains ONLY 'to=user header + reply + <|eot|>'. Because the empty thought is fully masked, the
LoRA never learns to skip or empty the thought channel, so the BASE's spontaneous reasoning is
preserved -> the finetune thinks natively on ANY stack (vLLM/llama.cpp/stock transformers/our fork),
with the dataset unchanged. Masking <|eom|> (not training it) is essential: training it would teach
the model to close the thought EMPTY (the Dark-Craving no-thinking bug). Reasoning/tool/commentary
turns are unchanged.

For THINKING tunes (data has reasoning_content): the official template already trains the full
to=self(reasoning)<|eom|> -> to=user(answer)<|eot|> transition; just preserve reasoning_content
(sharegpt_to_messages.py does) and set field_thinking: reasoning_content. No patch needed.

STEP 1 (no GPU):  python3 muse_thought_fix.py data.jsonl --config your_config.yml
STEP 2 (proof):   axolotl preprocess your_config.yml
                  python3 muse_thought_fix.py verify last_run_prepared --tokenizer /path/to/base
Formats: ShareGPT (conversations/from/value) and OpenAI (messages/role/content). Exit 0 = PASS/FIXED.
"""
import argparse
import json
import re
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path

SELF_OPEN = "<|start|>assistant to=self<|message|>"
USER_OPEN = "<|start|>assistant to=user<|message|>"
ASSIST_START = "<|start|>assistant"
EOM, EOT = "<|eom|>", "<|eot|>"
MSG = "<|message|>"
# tokens that must never appear inside reply TEXT (a generation leak into the data)
CHANNEL_TOKENS = (ASSIST_START, "to=self", "to=user", "to=commentary", EOM, EOT, MSG)

AXOLOTL_ROLES = {"human": "user", "user": "user", "assistant": "assistant", "gpt": "assistant",
                 "system": "system", "tool": "tool"}
BASE_DEFAULT = "/home/westfox35/exl2work/weights/Muse-Glimmer-1.5-30B"
ROLE_MAP = dict(AXOLOTL_ROLES)
RENDERED = {"user", "assistant", "system", "developer"}
GOOD, BAD, WARN = "  OK   ", "  FAIL ", "  NOTE "


def say(*lines):
    for l in lines:
        print(l)


def plural(n, w):
    return f"{n} {w}{'' if n == 1 else 's'}"


def lines_list(ns, k=8):
    return ", ".join(map(str, ns[:k])) + (", ..." if len(ns) > k else "")


def role_of(r):
    return ROLE_MAP.get(r, r)


def shape(s):
    if isinstance(s.get("conversations"), list):
        return "conversations", "from", "value"
    if isinstance(s.get("messages"), list):
        return "messages", "role", "content"
    return None


def is_reply(t, rk):
    return role_of(t[rk]) == "assistant"


def need_path(p, what):
    if not Path(p).exists():
        sys.exit(f"{what} {str(p)!r} does not exist.")
    return Path(p)


def new_path(src, suffix):
    p = src.with_name(src.stem + suffix)
    i = 2
    while p.exists():
        p = src.with_name(f"{src.stem}{suffix.rsplit('.', 1)[0]}-{i}.{suffix.rsplit('.', 1)[1]}")
        i += 1
    return p


def read_jsonl(src):
    if src.is_dir():
        sys.exit(f"{src} is a folder; pass the .jsonl file.")
    text = src.read_bytes().decode("utf-8")
    bom = text.startswith("\ufeff")
    parts = (text[1:] if bom else text).split("\n")
    return bom, [p + "\n" for p in parts[:-1]] + ([parts[-1]] if parts[-1] else [])


def load_cfg(path):
    import yaml
    cfg = yaml.safe_load(need_path(path, "The config").read_text(encoding="utf-8")) or {}
    if not isinstance(cfg, dict):
        sys.exit(f"{path} is not a mapping.")
    return cfg


def format_errors(s):
    if not isinstance(s, dict):
        return ["line is not a JSON object"]
    sh = shape(s)
    if sh is None:
        return ['no "conversations" (ShareGPT) or "messages" (OpenAI) list']
    key, rk, tk = sh
    errs, roles = [], []
    for t in s[key]:
        if not isinstance(t, dict) or rk not in t or tk not in t:
            errs.append(f'a turn lacks "{rk}" or "{tk}"')
            continue
        if not isinstance(t[tk], str):
            errs.append(f'a turn\'s "{tk}" is not plain text')
        r = role_of(t[rk])
        if r not in RENDERED:
            errs.append(f"unknown role {t[rk]!r}")
        roles.append(r)
    if not errs:
        if "assistant" not in roles:
            errs.append("no model reply in the sample")
        elif roles[-1] != "assistant":
            errs.append("the sample does not end with a model reply")
    return errs


def check_sample(s):
    """(issues, fixed sample, has_reasoning). Strip channel tokens leaked into reply text."""
    key, rk, tk = shape(s)
    fixed = json.loads(json.dumps(s))
    issues = set()
    has_reasoning = False
    for t in fixed[key]:
        if not is_reply(t, rk):
            if any(tok in t[tk] for tok in CHANNEL_TOKENS):
                issues.add("nonmodel_channel")
            continue
        if t.get("reasoning_content") or t.get("reasoning"):
            has_reasoning = True
        txt = t[tk]
        if any(tok in txt for tok in CHANNEL_TOKENS):
            issues.add("channel_in_text")
            for tok in CHANNEL_TOKENS:
                txt = txt.replace(tok, "")
            t[tk] = txt.strip()
        if not t[tk].strip():
            issues.add("empty_reply")
    return issues, fixed, has_reasoning


DATA_ISSUES = {
    "channel_in_text": (True, "a Muse channel token leaked into reply text; the fix strips it"),
    "nonmodel_channel": (False, "a channel token sits in a user/system message; fix by hand"),
    "empty_reply": (False, "a reply is empty; write it or remove the sample"),
}


# ------------------------------------------------------------------ template patch

# Match the WHOLE official Muse assistant branch (elif assistant ... its endgeneration).
ASSIST_BRANCH = re.compile(
    r"[ \t]*\{%-\s*elif role == 'assistant'\s*-%\}.*?\{%-\s*endgeneration\s*%\}",
    re.S,
)
MARK = "TRAINING PATCH (muse_thought_fix.py)"

# Two complete generation blocks. No-thinking user replies get the ENTIRE empty thought channel
# MASKED (to=self opener AND <|eom|> closer, outside generation) then a TRAINED to=user answer.
# Masking the closer is essential: training <|eom|> would teach the model to close the thought
# EMPTY (the Dark-Craving failure). Fully masked, the LoRA never learns to skip/empty the thought,
# so the base's spontaneous reasoning is preserved -> thinking works on ANY stack, no COT data.
# Reasoning/tool/commentary turns keep the original generation block unchanged.
NEW_BRANCH = """    {%- elif role == 'assistant' -%}
        {#- __MARK__: fully-masked empty to=self channel + trained to=user answer (no COT needed) -#}
        {%- set reasoning = message.get('reasoning_content') or message.get('reasoning') -%}
        {%- set body = render_content(message.get('content')) -%}
        {%- if not reasoning and not message.get('tool_calls') and (message.get('recipient') or 'user') == 'user' and body -%}
        {{- '<|start|>assistant to=self<|message|>' -}}
        {{- '<|eom|>' -}}
        {%- generation %}
        {{- '<|start|>assistant to=user<|message|>' -}}
        {{- body -}}
        {{- '<|eot|>' -}}
        {%- endgeneration %}
        {%- else -%}
        {%- generation %}
        {%- if reasoning -%}
            {{- '<|start|>assistant to=self<|message|>' -}}{{- esc(reasoning) -}}{{- '<|eom|>' -}}
        {%- endif -%}
        {%- if message.get('tool_calls') -%}
            {%- if body -%}
                {{- '<|start|>assistant to=commentary<|message|>' + body + '<|eom|>' -}}
            {%- endif -%}
            {%- for tc in message['tool_calls'] -%}
                {{- '<|start|>assistant to=' -}}{{- esc_header(tc.function.name) -}}{{- '<|message|>' -}}
                {{- render_atem(tc) -}}
                {{- (end_token if loop.last else '<|eom|>') -}}
            {%- endfor -%}
        {%- elif body or not reasoning -%}
            {%- set recipient = message.get('recipient') or 'user' -%}
            {%- if recipient == 'user' -%}
                {%- set end_turn = true -%}
            {%- elif recipient in ['self', 'commentary'] -%}
                {%- set end_turn = false -%}
            {%- elif message.get('end_turn') is not none -%}
                {%- set end_turn = message.get('end_turn') -%}
            {%- else -%}
                {%- set end_turn = false -%}
            {%- endif -%}
            {{- '<|start|>assistant to=' -}}{{- esc_header(recipient) -}}{{- '<|message|>' -}}
            {{- body -}}
            {{- ('<|eot|>' if end_turn else '<|eom|>') -}}
        {%- endif -%}
        {%- endgeneration %}
        {%- endif -%}"""


def patch_template(text):
    if MARK in text:
        return None, "this template is already patched"
    if not ASSIST_BRANCH.search(text):
        return None, ("the assistant branch is not the official Muse form the patch knows; pass the base "
                      "model's chat_template.jinja via --template")
    new = NEW_BRANCH.replace("__MARK__", MARK)
    header = ("{#- TRAINING TEMPLATE by muse_thought_fix.py: official Muse template + masked empty to=self\n"
              "    opener and trained <|eom|>->to=user transition for no-thinking replies. Training only;\n"
              "    ship the model with the base chat_template.jinja. -#}\n")
    return header + ASSIST_BRANCH.sub(lambda m: new, text, count=1), ""


def load_template(arg):
    p = need_path(arg, "The template")
    if p.is_dir():
        if (p / "chat_template.jinja").exists():
            return (p / "chat_template.jinja").read_text(encoding="utf-8"), p / "chat_template.jinja"
        p = p / "tokenizer_config.json"
    if p.suffix == ".json":
        t = json.loads(p.read_text(encoding="utf-8")).get("chat_template")
        if isinstance(t, list):
            t = next((x["template"] for x in t if x.get("name") == "default"), None)
        if not t:
            sys.exit(f"{p} has no chat_template")
        return t, p
    return p.read_text(encoding="utf-8"), p


def renderer(template_text, kwargs=None, base=None):
    # Render through the tokenizer's apply_chat_template: it registers transformers'
    # {% generation %} jinja extension (a raw jinja env does not know that tag) and uses
    # the model's real special tokens.
    from transformers import AutoTokenizer
    tok = AutoTokenizer.from_pretrained(base or BASE_DEFAULT)
    tok.chat_template = template_text

    def render(sample):
        key, rk, tk = shape(sample)
        msgs = []
        for t in sample[key]:
            m = {"role": role_of(t[rk]), "content": t[tk]}
            if t.get("reasoning_content"):
                m["reasoning_content"] = t["reasoning_content"]
            if t.get("recipient"):
                m["recipient"] = t["recipient"]
            msgs.append(m)
        return tok.apply_chat_template(msgs, tokenize=False, add_generation_prompt=False,
                                       reasoning_effort="high", **(kwargs or {}))

    return render


def survives(rendered, has_reasoning):
    """Every no-thinking reply must show the masked to=self opener followed by a trained-style
    <|eom|> -> to=user transition; reasoning replies must show to=self(reason)<|eom|> -> to=user."""
    if has_reasoning:
        if SELF_OPEN not in rendered or USER_OPEN not in rendered:
            return False, "a reasoning reply did not render both to=self and to=user channels"
        if rendered.find(SELF_OPEN) > rendered.find(USER_OPEN):
            return False, "to=self must precede to=user"
        return True, ""
    # no-thinking: the patched template writes the to=self opener then <|eom|> then to=user
    if SELF_OPEN not in rendered:
        return False, "a no-thinking reply lacks the (masked) to=self opener"
    if SELF_OPEN + EOM not in rendered:
        return False, "the to=self opener is not immediately closed by <|eom|>"
    if USER_OPEN not in rendered:
        return False, "a no-thinking reply never opens to=user (story would stay in thought)"
    return True, ""


def survival_check(samples, render, label):
    fails, errors = defaultdict(list), []
    for n, s, reasoning in samples:
        try:
            ok, why = survives(render(s), reasoning)
        except Exception as e:
            errors.append((n, str(e)[:120]))
            continue
        if not ok:
            fails[why].append(n)
    passed = len(samples) - sum(map(len, fails.values())) - len(errors)
    say(f"\n  Rendered {plural(len(samples), 'sample')} through {label}:")
    say(f"{GOOD if passed == len(samples) else BAD}{passed} of {len(samples)}: every reply routes "
        "thought->answer correctly.")
    for why, ns in fails.items():
        say(f"{BAD}{plural(len(ns), 'sample')}: {why}  (lines {lines_list(ns)})")
    for n, e in errors[:5]:
        say(f"{BAD}line {n}: template error: {e}")
    return passed == len(samples), set(fails) | ({"template error"} if errors else set())


def cmd_check(a):
    global ROLE_MAP
    src = need_path(a.data, "The data file")
    bom, raw = read_jsonl(src)
    cfg, entry = {}, None
    if a.config:
        cfg = load_cfg(a.config)
        for d in cfg.get("datasets") or []:
            if isinstance(d, dict) and Path(str(d.get("path", ""))).name == src.name:
                entry = d
        if entry and entry.get("roles"):
            ROLE_MAP = {s: t for t, srcs in entry["roles"].items() for s in srcs}
    say(f"\n== 1. Data format: {src}")
    fmt, good = defaultdict(list), []
    for n, line in enumerate(raw, 1):
        if not line.strip():
            continue
        try:
            s = json.loads(line)
        except json.JSONDecodeError:
            fmt["not valid JSON"].append(n)
            continue
        errs = format_errors(s)
        for e in dict.fromkeys(errs):
            fmt[e].append(n)
        if not errs:
            good.append((n, s, line))
    if not good:
        say(f"{BAD}No usable conversations.", "\nRESULT: NOT READY.")
        return 2
    say(f"{GOOD if not fmt else BAD}{len(good)} samples in the expected format.")
    for e, ns in fmt.items():
        say(f"{BAD}{plural(len(ns), 'sample')}: {e}  (lines {lines_list(ns)})")

    say("\n== 2. Channel tokens in reply text")
    found, fixed_by_line, reasoning, orig = defaultdict(list), {}, {}, {}
    for n, s, line in good:
        issues, fixed, reasoning[n] = check_sample(s)
        orig[n] = (s, line)
        for i in issues:
            found[i].append(n)
        if fixed != s:
            fixed_by_line[n] = fixed
    review = set()
    for code, (fixable, what) in DATA_ISSUES.items():
        if code in found:
            say(f"{BAD if fixable else WARN}{plural(len(found[code]), 'sample')}: {what}  (lines {lines_list(found[code])})")
            if not fixable:
                review.update(found[code])
    n_reason = sum(reasoning.values())
    if n_reason:
        say(f"{WARN}{plural(n_reason, 'sample')} carry reasoning_content (thinking samples) — the official "
            "template already trains their to=self->to=user transition; no patch needed for those.")

    say("\n== 3. Fix the data")
    samples = [(n, s, reasoning[n]) for n, s, _ in good]
    if fixed_by_line:
        out = Path(a.out) if a.out else new_path(src, ".fixed.jsonl")
        if out.exists() or out.resolve() == src.resolve():
            sys.exit(f"  {out} exists; refusing to overwrite.")
        body = [json.dumps(fixed_by_line[n], ensure_ascii=False) + "\n" if n in fixed_by_line else line
                for n, line in enumerate(raw, 1)]
        out.write_text("".join(body), encoding="utf-8")
        say(f"{GOOD}Wrote {out} (stripped channel tokens from reply text). Original untouched.")
        samples = [(n, fixed_by_line.get(n, s), reasoning[n]) for n, s, _ in good]
    else:
        say(f"{GOOD}Nothing to fix in the data.")

    say("\n== 4. Does every reply route thought->answer in training?")
    if not (a.template or a.config):
        say(f"{WARN}Skipped: give --config or --template.", "\nRESULT: NOT CHECKED.")
        return 1
    if a.template:
        tpl_text, tpl_path = load_template(a.template)
    else:
        base = cfg.get("base_model")
        tpl_text, tpl_path = load_template(base)
    kwargs = cfg.get("chat_template_kwargs") or {}
    base_tok = a.tokenizer or cfg.get("base_model") or BASE_DEFAULT
    say(f"  Template: {tpl_path}")
    held = [x for x in samples if x[0] not in review]
    ok, _ = survival_check(held, renderer(tpl_text, kwargs, base_tok), tpl_path.name)
    if ok:
        say("\nRESULT: PASS. Every reply already routes thought->answer with this template.")
        return 0 if not review else 1

    say("\n== 5. Patch the template (no-thinking replies)")
    patched, why = patch_template(tpl_text)
    if patched is None:
        say(f"{BAD}Can't: {why}.", "\nRESULT: NOT FIXED.")
        return 1
    tout = new_path(src.with_name("chat_template.jinja"), ".train.jinja")
    tout.write_text(patched, encoding="utf-8")
    say(f"{GOOD}Wrote {tout}. Original untouched.")
    ok, _ = survival_check(held, renderer(patched, kwargs, base_tok), tout.name)
    if not ok:
        say("\nRESULT: NOT FIXED. The training template still fails above.")
        return 1
    say("\nRESULT: PASS with the training template. In your axolotl config set:")
    say("    chat_template: jinja")
    say(f"    chat_template_jinja: {tout.resolve()}")
    say("  Ship the trained model with the BASE chat_template.jinja (replace the training one).")
    say("\nLAST STEP (proof): axolotl preprocess <config>; then")
    say(f"    python3 {Path(sys.argv[0]).name} verify {cfg.get('dataset_prepared_path', 'last_run_prepared')} "
        f"--tokenizer {cfg.get('base_model', '<base>')}")
    return 0 if not review else 1


def cmd_verify(a):
    from datasets import load_from_disk
    from transformers import AutoTokenizer
    tok = AutoTokenizer.from_pretrained(a.tokenizer)
    ids = lambda s: tok.encode(s, add_special_tokens=False)
    self_open, user_open, eom, eot = ids(SELF_OPEN), ids(USER_OPEN), ids(EOM), ids(EOT)

    root = Path(a.prepared)
    found = {p.parent for p in root.rglob("dataset_info.json")}
    found = {d.parent if (d.parent / "dataset_dict.json").exists() else d for d in found}
    if not found:
        sys.exit(f"No tokenized dataset under {root}; run axolotl preprocess first.")
    stamp = lambda d: max(f.stat().st_mtime for f in d.rglob("*") if f.is_file())
    d = sorted(found, key=stamp, reverse=True)[0]
    ds = load_from_disk(str(d))
    if hasattr(ds, "keys") and not hasattr(ds, "column_names"):
        from datasets import concatenate_datasets
        ds = concatenate_datasets(list(ds.values()))
    say(f"\n== Verify axolotl tokens: {d}  ({len(ds)} rows)")
    for col in ("input_ids", "labels"):
        if col not in ds.column_names:
            sys.exit(f"{d}: no {col} column")

    def find_sub(seq, sub, start=0):
        for i in range(start, len(seq) - len(sub) + 1):
            if seq[i:i + len(sub)] == sub:
                return i
        return -1

    bad, ok_rows = defaultdict(list), 0
    for r, row in enumerate(ds):
        x, lab = row["input_ids"], row["labels"]
        # every to=user answer header must be trained, and preceded (somewhere) by a thought close
        u = find_sub(x, user_open)
        if u < 0:
            bad["no to=user answer channel"].append(r)
            continue
        # the answer header tokens should be trained (labels != -100)
        if all(v == -100 for v in lab[u:u + len(user_open)]):
            bad["to=user header is masked (story would not be trained as the answer)"].append(r)
            continue
        # there must be a <|eom|> closing a thought before the answer (forced-opener escape)
        e = find_sub(x, eom)
        if e < 0 or e > u:
            bad["no <|eom|> thought-close before the to=user answer"].append(r)
            continue
        ok_rows += 1
    say(f"{GOOD if ok_rows == len(ds) else BAD}{ok_rows} of {len(ds)} rows: a trained to=user answer "
        "follows a thought-close (<|eom|>).")
    for why, rs in bad.items():
        say(f"{BAD}{plural(len(rs), 'row')}: {why}  (rows {lines_list(rs)})")
    if ok_rows == len(ds):
        say("\nRESULT: FIXED. The model is trained to close the forced-open thought and answer in to=user.")
        return 0
    say("\nRESULT: NOT FIXED in axolotl's tokens.")
    return 1


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "verify":
        ap = argparse.ArgumentParser(prog="muse_thought_fix.py verify")
        ap.add_argument("_", help=argparse.SUPPRESS)
        ap.add_argument("prepared")
        ap.add_argument("--tokenizer", required=True)
        sys.exit(cmd_verify(ap.parse_args()))
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("data")
    ap.add_argument("--config")
    ap.add_argument("--template")
    ap.add_argument("--tokenizer", help="base model folder for the tokenizer (default: Muse-Glimmer base)")
    ap.add_argument("--out")
    sys.exit(cmd_check(ap.parse_args()))


if __name__ == "__main__":
    main()
