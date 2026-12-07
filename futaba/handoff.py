"""
Hand-off of unfinished bundles between jobs, through GitHub *release assets*.

At the end of a job (time limit, cancel) nothing has to finish uploading to the Internet Archive any more:
everything not yet accepted by IA is parked on a release (tag HANDOFF_TAG, default `futaba-handoff`), and the
next job downloads it into its empty disk and carries on:
  * sealed bundles waiting for (or part-way through) their IA upload -> restored into ready/<id>/
  * the OPEN bundle that was still being filled                     -> restored into current/ and filled on
    (so a job ending never forces a tiny bundle / a tiny item)

GitHub caps a release asset at 2 GiB, so every file is split into parts of HANDOFF_PART_MB (1900) MiB:
    handoff-<id>.<stamp>.<role>.<NNN>      role = data | index | manifest
    handoff-<id>.<stamp>.meta.json         LAST, the commit marker: lists the parts, sizes and a sha256
A bundle only exists for the next job once its meta file is there, so a job killed half way through publishing
leaves the previous complete version intact. Older versions / unreferenced parts of an id are deleted after the
new meta is up; all assets of an id are deleted once IA has accepted that bundle (uploader.py -> cleanup()).

Uses the `gh` CLI (preinstalled on GitHub-hosted runners) with GH_TOKEN / GITHUB_TOKEN and GITHUB_REPOSITORY.
`available()` is False without them, and the worker then falls back to uploading everything before it exits.
"""
import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
import time

from archiver import log, log_error
from bundle import DATA_NAME, INDEX_NAME, META_NAME

PREFIX = "handoff-"
CHUNK = 1 << 20
META_RE = re.compile(r"^handoff-(?P<id>.+)\.(?P<stamp>\d+)\.meta\.json$")


def _tag() -> str:
    return os.environ.get("HANDOFF_TAG") or "futaba-handoff"


def _part_bytes() -> int:
    return max(1024, int(float(os.environ.get("HANDOFF_PART_MB") or 1900) * 1024 * 1024))


def available() -> bool:
    return bool(shutil.which("gh") and os.environ.get("GITHUB_REPOSITORY")
                and (os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")))


class Gh:
    def __init__(self):
        self.repo = os.environ["GITHUB_REPOSITORY"]
        self.env = dict(os.environ)
        self.env.setdefault("GH_TOKEN", os.environ.get("GITHUB_TOKEN", ""))
        self.env["GH_PROMPT_DISABLED"] = "1"

    def run(self, args, retries=1):
        last = None
        for attempt in range(1, retries + 1):
            p = subprocess.run(["gh", *args, "--repo", self.repo], capture_output=True, text=True, env=self.env)
            if p.returncode == 0:
                return p
            last = p
            if attempt < retries:
                time.sleep(5 * attempt)
        return last

    def release_exists(self) -> bool:
        p = self.run(["release", "view", _tag(), "--json", "assets"])
        if p.returncode == 0:
            return True
        if "not found" in (p.stderr + p.stdout).lower():
            return False
        raise RuntimeError("gh release view failed: " + p.stderr.strip()[:300])

    def assets(self) -> dict:
        """name -> size, {} if the release does not exist yet."""
        p = self.run(["release", "view", _tag(), "--json", "assets"])
        if p.returncode != 0:
            if "not found" in (p.stderr + p.stdout).lower():
                return {}
            raise RuntimeError("gh release view failed: " + p.stderr.strip()[:300])
        return {a["name"]: a["size"] for a in json.loads(p.stdout or "{}").get("assets", [])}

    def ensure_release(self) -> None:
        if self.release_exists():
            return
        p = self.run(["release", "create", _tag(), "--title", "Futaba hand-off (temporary)", "--prerelease",
                      "--notes", "Temporary storage for bundles that were not uploaded to the Internet Archive "
                                 "before a job ended. The next job picks them up and deletes them. Do not delete."])
        if p.returncode != 0 and "already exists" not in p.stderr.lower():
            raise RuntimeError("gh release create failed: " + p.stderr.strip()[:300])

    def upload(self, path: str) -> None:
        p = self.run(["release", "upload", _tag(), path, "--clobber"], retries=4)
        if p.returncode != 0:
            raise RuntimeError(f"gh release upload {os.path.basename(path)} failed: {p.stderr.strip()[:300]}")

    def download(self, name: str, dest_dir: str) -> str:
        p = self.run(["release", "download", _tag(), "--pattern", name, "--dir", dest_dir, "--clobber"], retries=4)
        path = os.path.join(dest_dir, name)
        if p.returncode != 0 or not os.path.exists(path):
            raise RuntimeError(f"gh release download {name} failed: {(p.stderr or '').strip()[:300]}")
        return path

    def delete(self, name: str) -> None:
        p = self.run(["release", "delete-asset", _tag(), name, "--yes"], retries=3)
        if p.returncode != 0 and "not found" not in (p.stderr + p.stdout).lower():
            log_error(f"could not delete release asset {name}: {p.stderr.strip()[:200]}")


# ---------- publishing ----------

def _split_upload(gh: Gh, src: str, base: str, tmp: str) -> dict:
    """Stream `src` into <=HANDOFF_PART_MB parts, upload each as soon as it is written, delete it. One pass
    also computes the sha256 of the whole file. Only one part is ever on disk besides the source."""
    limit = _part_bytes()
    sha, total, parts = hashlib.sha256(), 0, []
    with open(src, "rb") as f:
        n = 0
        while True:
            n += 1
            name = f"{base}.{n:03d}"
            path = os.path.join(tmp, name)
            written = 0
            with open(path, "wb") as out:
                while written < limit:
                    chunk = f.read(min(CHUNK, limit - written))
                    if not chunk:
                        break
                    sha.update(chunk)
                    out.write(chunk)
                    written += len(chunk)
            if written == 0:
                os.remove(path)
                break
            gh.upload(path)
            os.remove(path)
            parts.append({"name": name, "size": written})
            total += written
            if written < limit:
                break
    return {"size": total, "sha256": sha.hexdigest(), "parts": parts}


def _read_json(path: str):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def _referenced(meta: dict) -> set:
    names = set()
    for fobj in meta["files"].values():
        names.update(p["name"] for p in fobj["parts"])
    return names


def publish(data_dir: str, open_bundle) -> int:
    """Park every unfinished bundle on the release. Returns how many bundles are parked (0 = nothing to do).
    Raises on any failure (the caller then falls back to uploading to IA directly)."""
    from bundle import list_ready
    todo = []   # (kind, id, dir)
    for d in list_ready(data_dir):
        todo.append(("sealed", os.path.basename(d), d))
    if open_bundle is not None and open_bundle.thread_count:
        todo.append(("open", open_bundle.id, open_bundle.dir))
    if not todo:
        return 0

    gh = Gh()
    gh.ensure_release()
    tmp = tempfile.mkdtemp(prefix="futaba-handoff-", dir=data_dir)
    try:
        for kind, bid, d in todo:
            marker = _read_json(os.path.join(d, "handoff.json"))
            progress = _read_json(os.path.join(d, "progress.json")) or {}
            if kind == "sealed":
                srcs = {"data": os.path.join(d, "bundle.zip"), "manifest": os.path.join(d, "manifest.txt")}
            else:
                srcs = {"data": os.path.join(d, DATA_NAME), "index": os.path.join(d, INDEX_NAME)}
            sizes = {role: os.path.getsize(p) for role, p in srcs.items()}

            data_stamp = str(int(time.time()))
            files = {}
            for role, path in srcs.items():
                reuse = (marker and marker.get("kind") == kind
                         and marker.get("sizes", {}).get(role) == sizes[role] and role in marker.get("files", {}))
                if reuse:
                    files[role] = marker["files"][role]       # unchanged since it was restored: parts are still up
                else:
                    log(f"hand-off: {kind} bundle {bid}: uploading {role} ({sizes[role] / 1e6:.1f} MB) in parts")
                    files[role] = _split_upload(gh, path, f"{PREFIX}{bid}.{data_stamp}.{role}", tmp)
            meta = {"v": 1, "id": bid, "kind": kind, "files": files, "progress": progress, "sizes": sizes}
            meta_stamp = str(max(int(time.time()), int(data_stamp)))
            meta_name = f"{PREFIX}{bid}.{meta_stamp}.meta.json"
            meta_path = os.path.join(tmp, meta_name)
            with open(meta_path, "w") as f:
                json.dump(meta, f)
            gh.upload(meta_path)                               # commit marker, always last
            os.remove(meta_path)
            with open(os.path.join(d, "handoff.json"), "w") as f:
                json.dump(meta, f)
            # drop what the new version no longer references (older versions of this id)
            keep = _referenced(meta) | {meta_name}
            for name in gh.assets():
                if name.startswith(f"{PREFIX}{bid}.") and name not in keep:
                    gh.delete(name)
            log(f"hand-off: {kind} bundle {bid} is on release {_tag()} ({sum(len(x['parts']) for x in files.values())} part(s))")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    return len(todo)


# ---------- restoring ----------

def _assemble(gh: Gh, fobj: dict, assets: dict, target: str, tmp: str) -> None:
    for p in fobj["parts"]:
        if assets.get(p["name"]) != p["size"]:
            raise RuntimeError(f"release asset {p['name']} is missing or has the wrong size")
    sha = hashlib.sha256()
    with open(target, "wb") as out:
        for p in fobj["parts"]:
            path = gh.download(p["name"], tmp)
            with open(path, "rb") as f:
                while True:
                    chunk = f.read(CHUNK)
                    if not chunk:
                        break
                    sha.update(chunk)
                    out.write(chunk)
            os.remove(path)            # keeps the extra disk use to one part
        out.flush()
        os.fsync(out.fileno())
    if sha.hexdigest() != fobj["sha256"] or os.path.getsize(target) != fobj["size"]:
        raise RuntimeError("checksum mismatch after reassembly")


def restore(data_dir: str) -> str:
    """Download every complete hand-off bundle into this (empty) disk. Raises if the release cannot be read."""
    gh = Gh()
    assets = gh.assets()
    latest = {}
    for name in assets:
        m = META_RE.match(name)
        if m and (m["id"] not in latest or int(m["stamp"]) > latest[m["id"]][0]):
            latest[m["id"]] = (int(m["stamp"]), name)
    if not latest:
        return "hand-off: nothing waiting on the release"
    ready_root = os.path.join(data_dir, "ready")
    os.makedirs(ready_root, exist_ok=True)
    tmp = tempfile.mkdtemp(prefix="futaba-restore-", dir=data_dir)
    done = []
    try:
        for bid, (_, meta_name) in sorted(latest.items()):
            try:
                meta = _read_json(gh.download(meta_name, tmp))
                kind = meta["kind"]
                final = os.path.join(ready_root, bid) if kind == "sealed" else os.path.join(data_dir, "current")
                if os.path.exists(final):
                    log(f"hand-off: {kind} bundle {bid} is already on this disk - keeping the local copy")
                    continue
                build = final + ".restoring"
                shutil.rmtree(build, ignore_errors=True)
                os.makedirs(build)
                names = {"sealed": {"data": "bundle.zip", "manifest": "manifest.txt"},
                         "open": {"data": DATA_NAME, "index": INDEX_NAME}}[kind]
                for role, fname in names.items():
                    _assemble(gh, meta["files"][role], assets, os.path.join(build, fname), tmp)
                if meta.get("progress"):
                    with open(os.path.join(build, "progress.json"), "w") as f:
                        json.dump(meta["progress"], f)
                with open(os.path.join(build, "handoff.json"), "w") as f:
                    json.dump(meta, f)
                if kind == "sealed":
                    with open(os.path.join(build, "SEALED"), "w") as f:
                        f.write(bid + "\n")
                else:
                    with open(os.path.join(build, META_NAME), "w") as f:
                        json.dump({"id": bid}, f)
                os.rename(build, final)
                done.append(f"{kind} {bid}")
            except Exception as e:  # noqa: BLE001
                log_error(f"hand-off: could not restore {bid}: {e} - leaving it on the release")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    return "hand-off: restored " + (", ".join(done) if done else "nothing")


def cleanup(bundle_id: str) -> None:
    """IA accepted this bundle: delete every release asset of it."""
    if not available():
        return
    gh = Gh()
    for name in gh.assets():
        if name.startswith(f"{PREFIX}{bundle_id}."):
            gh.delete(name)
    log(f"hand-off: released assets of bundle {bundle_id} deleted")
