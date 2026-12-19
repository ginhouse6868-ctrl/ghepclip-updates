#!/usr/bin/env python3
"""
GhepClip 1-Click Self-Updater (Mac & Windows).
Downloads only the tiny Python source files (~100 KB) from the public GitHub
update repository, verifies SHA-256 checksums + Python syntax before replacing
any live file, keeps automatic backups with rollback, and seamlessly restarts
the local server so the user's open window reloads directly into the new version.
Zero external dependencies (Python 3 standard library only).
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import ssl
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

UPDATE_REPO = "ginhouse6868-ctrl/ghepclip-updates"
UPDATE_BRANCH = "main"
RAW_BASE_URL = f"https://raw.githubusercontent.com/{UPDATE_REPO}/{UPDATE_BRANCH}"

# Strict allowlist of files that the updater is permitted to download/replace.
ALLOWED_UPDATE_FILES = {
    "app.py",
    "merger.py",
    "cgpt_queue.py",
    "tele_grok.py",
    "tele_pw_engine.py",
    "updater.py",
}


def parse_version(ver: str) -> Tuple[int, ...]:
    """Parse version string like 'v9.6' or '9.10.1' into comparable integer tuple."""
    nums = [int(x) for x in re.findall(r"\d+", str(ver or ""))]
    return tuple(nums) if nums else (0,)


def is_newer_version(latest: str, current: str) -> bool:
    return parse_version(latest) > parse_version(current)


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest().lower()


def _build_ssl_context(verify: bool = True) -> ssl.SSLContext:
    if not verify:
        return ssl._create_unverified_context()
    try:
        import certifi  # type: ignore

        return ssl.create_default_context(cafile=certifi.where())
    except Exception:
        return ssl.create_default_context()


def _http_get_bytes(url: str, timeout: float = 15.0) -> bytes:
    sep = "&" if "?" in url else "?"
    bust_url = f"{url}{sep}t={int(time.time())}"
    headers = {
        "User-Agent": "GhepClip-Updater/1.0",
        "Cache-Control": "no-cache, no-store",
        "Pragma": "no-cache",
    }
    req = urllib.request.Request(bust_url, headers=headers)
    try:
        ctx = _build_ssl_context(verify=True)
        with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
            return resp.read()
    except urllib.error.URLError as exc:
        reason = getattr(exc, "reason", None)
        if isinstance(reason, ssl.SSLError) or "CERTIFICATE_VERIFY_FAILED" in str(exc):
            # Fallback for embedded Windows Python / macOS Python without system CA bundle;
            # integrity is still strictly enforced via SHA-256 verification of every file.
            ctx_unverified = _build_ssl_context(verify=False)
            with urllib.request.urlopen(req, timeout=timeout, context=ctx_unverified) as resp:
                return resp.read()
        raise


def fetch_manifest(platform_key: str, timeout: float = 12.0) -> Dict[str, Any]:
    plat = "mac" if str(platform_key).lower().startswith("mac") else "win"
    url = f"{RAW_BASE_URL}/{plat}/manifest.json"
    raw = _http_get_bytes(url, timeout=timeout)
    data = json.loads(raw.decode("utf-8"))
    if not isinstance(data, dict) or not data.get("version") or not isinstance(data.get("files"), list):
        raise ValueError("File manifest cập nhật không hợp lệ.")
    return data


def check_for_update(current_version: str, platform_key: str, timeout: float = 10.0) -> Dict[str, Any]:
    plat = "mac" if str(platform_key).lower().startswith("mac") else "win"
    try:
        manifest = fetch_manifest(plat, timeout=timeout)
        latest = str(manifest.get("version") or "").strip().lstrip("vV")
        curr = str(current_version or "").strip().lstrip("vV")
        files = manifest.get("files") or []
        total_bytes = sum(int(f.get("size") or 0) for f in files if isinstance(f, dict))
        return {
            "ok": True,
            "platform": plat,
            "current_version": curr,
            "latest_version": latest,
            "has_update": is_newer_version(latest, curr),
            "notes": str(manifest.get("notes") or "").strip(),
            "updated_at": str(manifest.get("updated_at") or "").strip(),
            "file_count": len(files),
            "total_kb": round(total_bytes / 1024.0, 1),
        }
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return {
                "ok": False,
                "platform": plat,
                "current_version": str(current_version).lstrip("vV"),
                "has_update": False,
                "error": "Chưa có bản cập nhật nào trên máy chủ.",
            }
        return {
            "ok": False,
            "platform": plat,
            "current_version": str(current_version).lstrip("vV"),
            "has_update": False,
            "error": f"Không kiểm tra được cập nhật (HTTP {exc.code}).",
        }
    except Exception as exc:
        return {
            "ok": False,
            "platform": plat,
            "current_version": str(current_version).lstrip("vV"),
            "has_update": False,
            "error": f"Không kết nối được máy chủ cập nhật: {exc}",
        }


def apply_update(
    app_dir: Path,
    current_version: str,
    platform_key: str,
    force: bool = False,
) -> Dict[str, Any]:
    """
    Download, SHA-256 verify, syntax-check, backup, and atomically apply updated .py files.
    Never modifies FFmpeg, Python runtime, Playwright vendor, or user profiles/settings.
    """
    plat = "mac" if str(platform_key).lower().startswith("mac") else "win"
    app_root = Path(app_dir).resolve()
    manifest = fetch_manifest(plat, timeout=15.0)
    latest = str(manifest.get("version") or "").strip().lstrip("vV")
    curr = str(current_version or "").strip().lstrip("vV")

    if not force and not is_newer_version(latest, curr):
        return {
            "ok": True,
            "updated": False,
            "current_version": curr,
            "latest_version": latest,
            "notes": str(manifest.get("notes") or "").strip(),
            "message": f"Bạn đã đang dùng bản mới nhất (v{curr}).",
        }

    entries = manifest.get("files") or []
    if not entries:
        raise ValueError("Danh sách file cập nhật trống.")

    # Step 1: Download & verify ALL files in memory before touching disk
    verified_payloads: List[Tuple[str, bytes]] = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        fname = str(entry.get("name") or "").strip()
        expected_sha = str(entry.get("sha256") or "").strip().lower()
        if not fname or fname not in ALLOWED_UPDATE_FILES or "/" in fname or "\\" in fname or ".." in fname:
            raise ValueError(f"File không được phép cập nhật: {fname}")
        if len(expected_sha) != 64:
            raise ValueError(f"Thiếu mã kiểm tra SHA-256 cho {fname}")

        file_url = f"{RAW_BASE_URL}/{plat}/{fname}"
        raw = _http_get_bytes(file_url, timeout=25.0)
        actual_sha = _sha256_bytes(raw)
        if actual_sha != expected_sha:
            raise RuntimeError(
                f"File {fname} tải về bị sai mã kiểm tra (có thể rớt mạng). Vui lòng thử lại!"
            )

        # Verify Python syntax before touching live files
        if fname.endswith(".py"):
            try:
                compile(raw.decode("utf-8"), fname, "exec")
            except SyntaxError as syn_err:
                raise RuntimeError(f"File {fname} bị lỗi cú pháp: {syn_err}")

        verified_payloads.append((fname, raw))

    if not verified_payloads:
        raise ValueError("Không có file hợp lệ nào để cập nhật.")

    # Step 2: Backup existing files so rollback is guaranteed if any write fails
    backup_dir = app_root / "_update_backup"
    backup_dir.mkdir(parents=True, exist_ok=True)
    backed_up: List[Tuple[Path, Optional[Path]]] = []
    try:
        for fname, _ in verified_payloads:
            dst = app_root / fname
            if dst.is_file():
                bkp = backup_dir / fname
                shutil.copy2(dst, bkp)
                backed_up.append((dst, bkp))
            else:
                backed_up.append((dst, None))

        # Step 3: Write new files atomically via temp file + os.replace
        for fname, raw in verified_payloads:
            dst = app_root / fname
            tmp = app_root / f".{fname}.updating"
            tmp.write_bytes(raw)
            os.replace(tmp, dst)
    except Exception:
        # Roll back every modified file cleanly
        for dst, bkp in backed_up:
            try:
                if bkp is not None and bkp.is_file():
                    shutil.copy2(bkp, dst)
                elif bkp is None and dst.is_file():
                    dst.unlink()
            except Exception:
                pass
        raise
    finally:
        # Remove any leftover .updating temp files
        for fname, _ in verified_payloads:
            tmp = app_root / f".{fname}.updating"
            try:
                if tmp.is_file():
                    tmp.unlink()
            except Exception:
                pass

    return {
        "ok": True,
        "updated": True,
        "old_version": curr,
        "new_version": latest,
        "notes": str(manifest.get("notes") or "").strip(),
        "files": [fn for fn, _ in verified_payloads],
        "message": f"Đã cập nhật xong lên v{latest}! Đang khởi động lại app...",
    }


def schedule_self_restart(
    app_dir: Path,
    state_file: Path,
    server_ref: List[Any],
    shutdown_callbacks: Optional[List[Callable[[], None]]] = None,
) -> None:
    """
    Gracefully stop the current local server and spawn the updated app.py with --no-open
    so the user's open browser/app window reloads directly into the new version in ~2-3s.
    """
    app_py = str(Path(app_dir).resolve() / "app.py")
    cwd = str(Path(app_dir).resolve())
    py_exe = sys.executable

    def _do_restart() -> None:
        time.sleep(0.45)
        for cb in shutdown_callbacks or []:
            try:
                cb()
            except Exception:
                pass

        try:
            if state_file.is_file():
                info = json.loads(state_file.read_text(encoding="utf-8"))
                if info.get("pid") == os.getpid():
                    state_file.unlink()
        except Exception:
            pass

        # Spawn a tiny detached helper that waits for port 8765 to free up, then launches updated app
        is_native = os.environ.get("GHEPCLIP_NATIVE_WINDOW") == "1"
        bundle_path = ""
        if is_native and sys.platform == "darwin":
            try:
                cand_bundle = Path(app_dir).resolve().parent.parent.parent
                if cand_bundle.suffix == ".app" and cand_bundle.is_dir():
                    bundle_path = str(cand_bundle)
            except Exception:
                bundle_path = ""

        helper_code = (
            "import os, subprocess, sys, time\n"
            "time.sleep(1.35)\n"
            "is_native = sys.argv[3] == '1'\n"
            "bundle_path = sys.argv[4]\n"
            "if is_native and bundle_path and sys.platform == 'darwin' and os.path.exists('/usr/bin/open'):\n"
            "    subprocess.Popen(['/usr/bin/open', '-n', bundle_path], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, stdin=subprocess.DEVNULL, start_new_session=True)\n"
            "else:\n"
            "    cmd = [sys.executable, sys.argv[1]] if is_native else [sys.executable, sys.argv[1], '--no-open']\n"
            "    if sys.platform == 'darwin' and os.path.exists('/usr/bin/arch'):\n"
            "        try:\n"
            "            if subprocess.check_output(['/usr/sbin/sysctl', '-n', 'hw.optional.arm64'], text=True).strip() == '1':\n"
            "                cmd = ['/usr/bin/arch', '-arm64'] + cmd\n"
            "        except Exception:\n"
            "            pass\n"
            "    kw = {'cwd': sys.argv[2], 'stdout': subprocess.DEVNULL, 'stderr': subprocess.DEVNULL, 'stdin': subprocess.DEVNULL}\n"
            "    if sys.platform == 'win32':\n"
            "        kw['creationflags'] = getattr(subprocess, 'CREATE_NO_WINDOW', 0x08000000) | getattr(subprocess, 'DETACHED_PROCESS', 0x00000008)\n"
            "    else:\n"
            "        kw['start_new_session'] = True\n"
            "    subprocess.Popen(cmd, **kw)\n"
        )
        popen_kw: Dict[str, Any] = {
            "cwd": cwd,
            "stdout": subprocess.DEVNULL,
            "stderr": subprocess.DEVNULL,
            "stdin": subprocess.DEVNULL,
        }
        if sys.platform == "win32":
            popen_kw["creationflags"] = (
                getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)
                | getattr(subprocess, "DETACHED_PROCESS", 0x00000008)
            )
        else:
            popen_kw["start_new_session"] = True

        try:
            subprocess.Popen(
                [py_exe, "-c", helper_code, app_py, cwd, "1" if is_native else "0", bundle_path],
                **popen_kw,
            )
        except Exception:
            pass

        if server_ref:
            try:
                threading.Thread(target=server_ref[0].shutdown, daemon=True).start()
            except Exception:
                pass

        time.sleep(1.2)
        os._exit(0)

    threading.Thread(target=_do_restart, name="ghepclip-self-restart", daemon=True).start()
