#!/usr/bin/env python3
"""
Upload sealed bundles (DATA_DIR/ready/<id>/) to the Internet Archive.

Items: bundles are added to  <IA_ITEM_PREFIX><N>  (default bulk-futaba-archive1, ...). After
IA_BUNDLES_PER_ITEM (7) bundles have been added to an item, the next bundle starts item N+1.
Each bundle adds two files to its item:
    futaba_<bundle id>.zip            the big bundle (every thread inside)
    futaba_<bundle id>_manifest.txt   host/path <TAB> thread_id <TAB> replies

The counter {"n": N, "count": bundles assigned to item N} is kept in DATA_DIR/item.json and saved to the state
branch with the archived-thread state, so it carries over from job to job. A bundle is counted when it is assigned
to its item (just before its upload starts); if a job dies before its bundle is accepted, that item can end up
with 6 bundles instead of 7. With no saved counter the first
item is IA_ITEM_START (default 1). A bundle's item is fixed the first time it is attempted (progress.json),
so retries never move it, and the counter only advances once IA accepted the bundle.

This runs as its own process, so archiving keeps going while a (possibly long) upload is in progress.
Up to IA_UPLOAD_CONCURRENCY (2) bundles upload at the same time, oldest first (a bundle that starts the next item can
upload next to the last bundle of the previous one). Only one uploader PROCESS runs at a time (file lock). Progress per file is remembered, so a failed manifest upload
never re-sends GBs. A bundle directory is deleted only after IA accepted every file.

Env: IA_ACCESS_KEY, IA_SECRET_KEY (required), DATA_DIR, IA_UPLOAD_CONCURRENCY [2], IA_ITEM_PREFIX [bulk-futaba-archive],
IA_BUNDLES_PER_ITEM [7], IA_ITEM_START [1], IA_COLLECTION [opensource], IA_MEDIATYPE [data],
IA_UPLOAD_TIMEOUT_SECONDS [7200], IA_ATTEMPTS [6], IA_RETRY_BASE_MS [30000], IA_CHECK_LIMIT,
IA_OVERLOAD_WAIT_SECONDS, IA_OVERLOAD_POLL_SECONDS, IA_VERIFY, IA_PROGRESS_SECONDS [15, 0 = off], IA_PROXY, IA_ENDPOINT.
A file DATA_DIR/stop_uploads (written by worker.py when the job ends) stops it from starting new uploads.
Exit code 0 = nothing left / all uploaded, 1 = something failed (stays on disk, retried next time).
"""
import fcntl
import json
import re
import os
import shutil
import sys
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait

from archiver import env_int, env_on, env_float, fmt_bytes, log, log_error, parse_proxy_list
from bundle import file_stem, list_ready
import handoff
import state_sync
from ia import IaConfig, upload_bundle_file


def load_ia() -> IaConfig:
    key, secret = os.environ.get("IA_ACCESS_KEY", ""), os.environ.get("IA_SECRET_KEY", "")
    if not key or not secret:
        raise RuntimeError("IA_ACCESS_KEY / IA_SECRET_KEY are not set (repo secrets)")
    return IaConfig(
        access_key=key, secret_key=secret,
        endpoint=(os.environ.get("IA_ENDPOINT") or "https://s3.us.archive.org").rstrip("/"),
        collection=os.environ.get("IA_COLLECTION") or "opensource",
        mediatype=os.environ.get("IA_MEDIATYPE") or "data",
        item_prefix="", shard="none",
        timeout_s=max(60, env_int("IA_UPLOAD_TIMEOUT_SECONDS", 7200)),
        check_limit=env_on("IA_CHECK_LIMIT", True),
        overload_wait_s=env_float("IA_OVERLOAD_WAIT_SECONDS", 120),
        overload_poll_s=max(0.05, env_float("IA_OVERLOAD_POLL_SECONDS", 15)),
        verify_md5=env_on("IA_VERIFY", True),
        log=log,
    )


def _prefix() -> str:
    p = re.sub(r"[^a-z0-9_.-]+", "-", (os.environ.get("IA_ITEM_PREFIX") or "bulk-futaba-archive").lower()).strip("-.")
    return p or "bulk-futaba-archive"


def load_counter(data_dir: str) -> dict:
    try:
        with open(os.path.join(data_dir, state_sync.ITEM_FILE)) as f:
            c = json.load(f)
        return {"n": int(c["n"]), "count": int(c["count"])}
    except (OSError, ValueError, KeyError, TypeError):
        return {"n": max(1, env_int("IA_ITEM_START", 1)), "count": 0}


_assign_lock = threading.Lock()   # item assignment must be one bundle at a time
_state_lock = threading.Lock()    # committed state + git push, one at a time


def _save_counter(data_dir: str, c: dict) -> None:
    tmp = os.path.join(data_dir, state_sync.ITEM_FILE + ".tmp")
    with open(tmp, "w") as f:
        json.dump(c, f)
    os.replace(tmp, os.path.join(data_dir, state_sync.ITEM_FILE))


def assign_item(data_dir: str, bdir: str) -> str:
    """The item this bundle goes to. Bundles are assigned strictly oldest-first, so with several uploads
    running at once the order is still 7 bundles per item, then the next number. Assigning counts the
    bundle against the item right away (the choice is stored in the bundle's progress.json, so retries and
    restarts reuse it and never count it twice)."""
    prog_path = os.path.join(bdir, "progress.json")
    with _assign_lock:
        done = json.load(open(prog_path)) if os.path.exists(prog_path) else {}
        if done.get("item"):
            return done["item"]
        c = load_counter(data_dir)
        if c["count"] >= max(1, env_int("IA_BUNDLES_PER_ITEM", 7)):
            c = {"n": c["n"] + 1, "count": 0}
        c["count"] += 1
        _save_counter(data_dir, c)
        done["item"] = f"{_prefix()}{c['n']}"
        json.dump(done, open(prog_path, "w"))
        return done["item"]


def upload_one(cfg: IaConfig, data_dir: str, bdir: str, ident: str, attempts: int, base_s: float, proxies: list) -> bool:
    bid = open(os.path.join(bdir, "SEALED")).read().strip()
    stem = file_stem(bid)
    prog_path = os.path.join(bdir, "progress.json")
    done = json.load(open(prog_path)) if os.path.exists(prog_path) else {}
    meta = {
        "collection": cfg.collection, "mediatype": cfg.mediatype,
        "title": os.environ.get("IA_ITEM_TITLE") or f"Futaba bulk archive {ident[len(_prefix()):]}",
        "description": os.environ.get("IA_ITEM_DESCRIPTION") or (
            "Futaba Channel threads, many threads per ZIP (futaba_<date>.zip). Each thread is a folder "
            "<board>/<threadid>_r<replies>/ with index.html + assets/. Every ZIP has a matching "
            "_manifest.txt listing host/path, thread id and reply count."),
        "subject": "futaba;2chan;imageboard;archive",
    }
    files = [(f"{stem}.zip", os.path.join(bdir, "bundle.zip")),                # big one first
             (f"{stem}_manifest.txt", os.path.join(bdir, "manifest.txt"))]
    proxy = None
    for name, path in files:
        if done.get(name) is True:
            continue
        size = os.path.getsize(path)
        for attempt in range(1, attempts + 1):
            log(f"uploading {name} ({fmt_bytes(size)}) to item {ident} - attempt {attempt}/{attempts}")
            t0 = time.time()
            r = upload_bundle_file(cfg, ident, path, name, meta, proxy=proxy, progress_s=env_float("IA_PROGRESS_SECONDS", 15))
            if r.ok:
                log(f"  done in {time.time() - t0:.0f}s ({fmt_bytes(size / max(1, time.time() - t0))}/s)")
                done[name] = True
                json.dump(done, open(prog_path, "w"))
                break
            log_error(f"  {name}: {r.reason}")
            if r.fatal:
                log_error("IA rejected our credentials (401/403) - check IA_ACCESS_KEY / IA_SECRET_KEY")
                return False
            if not r.retryable:
                return False
            if attempt < attempts:
                # SlowDown / overload: back off longer
                time.sleep(base_s * attempt * (2 if r.overloaded or r.status in (429, 503) else 1))
                if proxies and r.status in (429, 503):
                    proxy = proxies[(attempt - 1) % len(proxies)]
        else:
            return False
    # Save the threads of this bundle as "archived" for future jobs, only now that IA has them.
    try:
        with _state_lock:
            n = state_sync.apply_manifest(data_dir, os.path.join(bdir, "manifest.txt"), ident, f"{stem}.zip")
            state_sync.push(data_dir)
        log(f"state: {n} thread(s) of {bid} recorded as archived")
    except Exception as e:  # noqa: BLE001
        log_error(f"could not save state after upload (will be re-saved next time): {e}")
    if os.path.exists(os.path.join(bdir, "handoff.json")):
        try:
            handoff.cleanup(bid)        # this bundle came from the hand-off release: IA has it now, free the copy
        except Exception as e:  # noqa: BLE001
            log_error(f"could not delete hand-off assets of {bid}: {e}")
    trash = os.path.join(os.path.dirname(bdir), f".{os.path.basename(bdir)}.done")
    os.rename(bdir, trash)               # atomic: a half-deleted bundle can never look like a ready one
    shutil.rmtree(trash, ignore_errors=True)
    log(f"bundle {bid} fully uploaded -> https://archive.org/details/{ident} ; local copy deleted")
    return True


def main() -> int:
    data_dir = (os.environ.get("DATA_DIR") or "data").rstrip("/")
    os.makedirs(data_dir, exist_ok=True)
    lock_f = open(os.path.join(data_dir, "upload.lock"), "w")
    try:
        fcntl.flock(lock_f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        log("another upload is already running - nothing to do")
        return 0
    if not list_ready(data_dir):
        log("no sealed bundles waiting for upload")
        return 0
    try:
        cfg = load_ia()
    except RuntimeError as e:
        log_error(str(e))
        return 1
    attempts = max(1, env_int("IA_ATTEMPTS", 6))
    base_s = env_int("IA_RETRY_BASE_MS", 30000) / 1000
    proxies = parse_proxy_list(os.environ.get("IA_PROXY", ""))
    for leftover in os.listdir(os.path.join(data_dir, "ready")) if os.path.isdir(os.path.join(data_dir, "ready")) else []:
        if leftover.startswith(".") and leftover.endswith(".done"):
            shutil.rmtree(os.path.join(data_dir, "ready", leftover), ignore_errors=True)
    stop_flag = os.path.join(data_dir, "stop_uploads")
    slots = max(1, env_int("IA_UPLOAD_CONCURRENCY", 2))
    log(f"uploader started: up to {slots} bundle(s) at the same time, oldest first")
    ok = True
    failed = set()
    inflight = {}   # future -> bundle dir
    with ThreadPoolExecutor(max_workers=slots) as pool:
        while True:
            # start as many waiting bundles as there are free slots (the archiver may seal new ones any time)
            for bdir in list_ready(data_dir):
                if os.path.exists(stop_flag):      # the job is ending: no new uploads, let the running ones finish
                    break
                if len(inflight) >= slots:
                    break
                if bdir in failed or bdir in inflight.values():
                    continue
                ident = assign_item(data_dir, bdir)
                log(f"bundle {os.path.basename(bdir)} -> item {ident} "
                    f"({len(inflight) + 1}/{slots} upload slot(s) in use)")
                inflight[pool.submit(upload_one, cfg, data_dir, bdir, ident, attempts, base_s, proxies)] = bdir
            if not inflight:
                break
            finished, _ = wait(list(inflight), timeout=5, return_when=FIRST_COMPLETED)
            for fut in finished:
                bdir = inflight.pop(fut)
                try:
                    good = fut.result()
                except Exception as e:  # noqa: BLE001
                    log_error(f"upload of {os.path.basename(bdir)} crashed: {e}")
                    good = False
                if not good:
                    failed.add(bdir)
                    ok = False
    return 0 if ok else 1

if __name__ == "__main__":
    try:
        code = main()
    except Exception as e:  # noqa: BLE001
        log_error(f"unhandled error: {e}")
        code = 1
    sys.stdout.flush()
    sys.exit(code)
