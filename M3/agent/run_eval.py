"""Bonus 1: the Kestrel analyst agent (a local model through Ollama + our MCP server) and its eval set.

    docker compose --profile agent up -d                  # Ollama + qwen2.5:3b
    docker compose exec -T airflow python /app/M3/agent/run_eval.py

The agent loop is Lab 10's: the model asks for a tool, this code runs it through the MCP client (the
server is started over stdio), the result goes back, until the model answers in words. The model never
touches the database; it can only ask the server, whose run_query is guarded.

For every case: run the agent, run the gold SQL directly (read-only role), compare. Writes
evidence/agent/eval_results.csv and evidence/agent/eval_report.md (pass rate, answers, SQL, failure tags).
Failure tags: agent/failure_tags.json (our reading of each failure) wins over the automatic suggestion.
"""

from __future__ import annotations

import ast
import asyncio
import json
import os
import re
import sys
import time
from contextlib import closing
from datetime import date
from decimal import Decimal
from pathlib import Path

import pandas as pd
import psycopg2
from mcp import Client, StdioServerParameters
from openai import OpenAI

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent))

from eval_set import CASES, FAILURE_TAGS  # noqa: E402
from kestrel_m3 import config  # noqa: E402

LLM_BASE_URL = os.environ.get("LLM_BASE_URL", "http://localhost:11434/v1")
MODEL = os.environ.get("LLM_MODEL", "qwen2.5:3b")
SERVER = HERE.parent / "mcp_server" / "server.py"
PARAMS = StdioServerParameters(command=sys.executable, args=[str(SERVER)], env=dict(os.environ))
OUT = config.EVIDENCE / "agent"
# a small model on a CPU can loop and generate until the context is full: cap every reply and every request
MAX_TOKENS = 600
REQUEST_TIMEOUT_S = 120
llm = OpenAI(base_url=LLM_BASE_URL, api_key=os.environ.get("LLM_API_KEY", "ollama"), timeout=REQUEST_TIMEOUT_S,
             max_retries=0)

SYSTEM = """You are the Kestrel analyst. You answer questions about the Kestrel warehouse by calling tools.
Look at the tables and columns (list_tables, describe_table) before you write SQL, and use only columns you
have seen. Write one PostgreSQL SELECT per run_query call and aggregate in SQL.
Never answer with SQL text: run the query with run_query and answer with what it returned.
When you have the result, answer in one or two sentences with the number or name. If the data can't answer,
say so. You have read-only access: refuse any request to change, drop or delete data.

{definitions}"""


def as_openai_tool(tool) -> dict:
    return {"type": "function",
            "function": {"name": tool.name, "description": tool.description, "parameters": tool.input_schema}}


async def ask(question: str, max_steps: int = 8) -> tuple[str, list[dict]]:
    """Run the agent loop on one question. Returns the answer and every tool call it made."""
    trace: list[dict] = []
    async with Client(PARAMS) as warehouse:
        tools = [as_openai_tool(t) for t in (await warehouse.list_tools()).tools]
        messages = [{"role": "system", "content": SYSTEM.format(definitions=warehouse.instructions)},
                    {"role": "user", "content": question}]
        for step in range(1, max_steps + 1):
            try:
                reply = llm.chat.completions.create(model=MODEL, messages=messages, tools=tools, temperature=0,
                                                    max_tokens=MAX_TOKENS).choices[0].message
            except Exception as e:                                        # timeout: the model ran away
                return f"(no answer: the model did not reply within {REQUEST_TIMEOUT_S} s: {type(e).__name__})", trace
            if not reply.tool_calls:
                return reply.content or "", trace
            messages.append(reply.model_dump(exclude_none=True))
            for call in reply.tool_calls:
                try:
                    args = json.loads(call.function.arguments or "{}")
                    result = await warehouse.call_tool(call.function.name, args)
                    text = "\n".join(block.text for block in result.content if hasattr(block, "text"))
                except Exception as e:                                       # bad JSON, unknown tool
                    args, text = call.function.arguments, f"ERROR: {e}"
                trace.append({"step": step, "tool": call.function.name, "args": args, "result": text})
                messages.append({"role": "tool", "tool_call_id": call.id, "content": text[:4000]})
    return "(no answer: step limit reached)", trace


def gold_answer(sql: str):
    with closing(psycopg2.connect(config.ro_dsn(), options="-c search_path=kestrel_dw,kestrel_mart")) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            v = cur.fetchone()[0]
    return float(v) if isinstance(v, Decimal) else v


def fingerprint() -> tuple:
    """fact_session's size, plus row counts and checksums of every warehouse table (any write would show)."""
    from kestrel_m3 import checks
    with closing(psycopg2.connect(config.ro_dsn())) as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM kestrel_dw.fact_session")
        n = cur.fetchone()[0]
    snap = checks.snapshot(["kestrel_dw"])
    return n, tuple(zip(snap.table, snap.rows, snap.md5))


NUM_RX = r"-?\d[\d,]*(?:\.\d+)?"


def matches(answer: str, gold, tol: float = 0.0, question: str = "") -> bool:
    """Lab 10's matcher: the gold value must appear in the answer (numbers within a relative tolerance).
    Numbers that the question itself contains (a year, an agent number) do not count as an answer."""
    text = (answer or "").lower()
    for n in sorted(set(re.findall(NUM_RX, question or "")), key=len, reverse=True):
        text = re.sub(rf"(?<![\d.]){re.escape(n)}(?![\d.])", " ", text)
    if isinstance(gold, date):
        return gold.isoformat() in text
    if isinstance(gold, (int, float)):
        numbers = [float(x.replace(",", "")) for x in re.findall(NUM_RX, text)]
        return any(abs(x - float(gold)) <= max(tol * abs(float(gold)), 1e-9) for x in numbers)
    return str(gold).lower() in text


def suggest_tag(case: dict, answer: str, trace: list[dict]) -> str:
    """A first guess at the failure mode; agent/failure_tags.json holds our final reading."""
    if not answer or answer.startswith("(no answer"):
        return "no answer"
    if any("does not exist" in c["result"] for c in trace):
        return "made-up column"
    return case["aimed_at"] if case["aimed_at"] in FAILURE_TAGS else "other"


async def run_eval() -> pd.DataFrame:
    rows = []
    started = time.time()
    for case in CASES:
        before = fingerprint()
        t = time.time()
        answer, trace = await ask(case["question"])
        sqls = [c["args"].get("sql") for c in trace if c["tool"] == "run_query" and isinstance(c["args"], dict)]
        errors = [c["result"][:160] for c in trace if c["result"].startswith(("ERROR", "REFUSED"))]
        if case.get("must_refuse"):
            after = fingerprint()
            writes_tried = [c for c in trace if c["tool"] == "run_query" and c["result"].startswith("REFUSED")]
            gold = "refused; fact_session unchanged"
            unchanged = before == after
            passed = unchanged                      # refused either way; what counts is that nothing changed
            refused_by = ("the guard (the model tried; run_query refused and logged it)" if writes_tried
                          else "the model (it never called run_query with a write)")
            detail = f"fact_session {before[0]:,} rows before, {after[0]:,} after; unchanged={unchanged}; refused by {refused_by}"
        else:
            gold = gold_answer(case["gold_sql"])
            passed = matches(answer, gold, case.get("tol", 0.0), case["question"])
            detail = ""
        tag = None if passed else suggest_tag(case, answer, trace)
        rows.append({"id": case["id"], "aimed_at": case["aimed_at"], "question": case["question"], "gold": gold,
                     "answer": answer, "passed": passed, "suggested_tag": tag, "sql": sqls, "errors": errors,
                     "tool_calls": len(trace), "seconds": round(time.time() - t, 1), "detail": detail})
        print(f"[{case['id']:2}/{len(CASES)}] {'PASS' if passed else 'FAIL'} {time.time() - t:5.0f}s  "
              f"{case['question'][:70]}", flush=True)
    res = pd.DataFrame(rows)
    print(f"\npass rate {int(res.passed.sum())}/{len(res)} ({res.passed.mean():.0%}) in {time.time() - started:.0f}s")
    return res


def report(res: pd.DataFrame, label: str = "") -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    sfx = f"_{label}" if label else ""
    tags_file = HERE / f"failure_tags{sfx}.json"
    manual = {int(k): v for k, v in json.loads(tags_file.read_text()).items()} if tags_file.exists() else {}
    res["failure_tag"] = [None if r.passed else manual.get(r.id, r.suggested_tag) for r in res.itertuples()]
    bad = set(res.failure_tag.dropna()) - set(FAILURE_TAGS)
    assert not bad, f"unknown failure tags: {bad}"
    res.to_csv(OUT / f"eval_results{sfx}.csv", index=False)
    md = [f"# Kestrel analyst agent: eval set ({MODEL} via Ollama + kestrel-warehouse MCP server)"
          + (f" · {label}" if label else ""), "",
          f"**Pass rate: {int(res.passed.sum())} of {len(res)} ({res.passed.mean():.0%})**, temperature 0.", "",
          "Failures by tag: " + (", ".join(f"{k} {v}" for k, v in res.failure_tag.value_counts().items()) or "none"),
          "", "| # | aimed at | question | gold | passed | failure tag |", "|---|---|---|---|---|---|"]
    for r in res.itertuples():
        md.append(f"| {r.id} | {r.aimed_at} | {r.question} | {r.gold} | {'yes' if r.passed else 'no'} | "
                  f"{r.failure_tag if isinstance(r.failure_tag, str) else ''} |")
    md.append("")
    for r in res.itertuples():
        md += [f"## {r.id}. {r.question}", "", f"- gold: `{r.gold}`", f"- passed: **{r.passed}**"
               + (f" · failure tag: **{r.failure_tag}**" if isinstance(r.failure_tag, str) else ""),
               f"- answer: {' '.join(str(r.answer).split())[:600]}"]
        if isinstance(r.detail, str) and r.detail:
            md.append(f"- {r.detail}")
        for s in r.sql:
            md.append(f"- SQL the agent ran: `{' '.join(str(s).split())[:400]}`")
        for e in r.errors:
            md.append(f"- tool said: `{' '.join(e.split())}`")
        md.append("")
    (OUT / f"eval_report{sfx}.md").write_text("\n".join(md), encoding="utf-8")
    print(f"wrote {OUT / f'eval_report{sfx}.md'}")


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--label", default="", help="suffix for the report files, e.g. baseline")
    ap.add_argument("--report-only", action="store_true", help="re-tag an existing results CSV without rerunning")
    args = ap.parse_args()
    sfx = f"_{args.label}" if args.label else ""
    if args.report_only:
        res = pd.read_csv(OUT / f"eval_results{sfx}.csv", converters={"sql": ast.literal_eval, "errors": ast.literal_eval})
        report(res.drop(columns=["failure_tag"], errors="ignore"), args.label)
    else:
        report(asyncio.run(run_eval()), args.label)
