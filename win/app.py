#!/usr/bin/env python3
"""
GhepClip for Windows - Local Web UI + Background Worker.
Uses Python 3 standard library only (zero pip installs required).
"""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
import webbrowser
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional

_HERE = str(Path(__file__).resolve().parent)
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

from cgpt_queue import ChatGPTImageQueue, scan_image_folder
from tele_grok import TelegramWebQueue
from tele_pw_engine import TelegramPlaywrightQueue
from updater import apply_update, check_for_update, schedule_self_restart
from merger import (
    IS_WINDOWS,
    _hidden_popen_kwargs,
    detect_windows_gpu_encoder,
    find_binary,
    generate_thumbnail,
    merge_clips,
    resolve_music_file,
    scan_folder,
    send_notification,
)

DEFAULT_PORT = 8765
APP_VERSION = "10.07"
APP_DIR = Path(__file__).resolve().parent
DEFAULT_MUSIC_FILE = APP_DIR / "nhac_nen_mac_dinh.mp3"
DEFAULT_ALERT_VOICE_FILE = APP_DIR / "xong_roi_ni_oi.mp3"
STATE_FILE = Path.home() / ".ghepclip_win_server.json"


class JobManager:
    """Thread-safe background job queue for batch or single-clip merging."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._worker: Optional[threading.Thread] = None
        self._cancel_event = threading.Event()
        self.state: Dict[str, Any] = {
            "running": False,
            "done": False,
            "cancelled": False,
            "mode": "auto",
            "output_dir": "",
            "started_at": 0.0,
            "finished_at": 0.0,
            "total": 0,
            "completed": 0,
            "succeeded": 0,
            "failed": 0,
            "skipped": 0,
            "current_index": -1,
            "current_id": "",
            "current_progress": 0.0,
            "current_stage": "",
            "overall_progress": 0.0,
            "items": [],
            "logs": [],
        }

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            snap = json.loads(json.dumps(self.state))
            if snap["running"] and snap["started_at"]:
                snap["elapsed_sec"] = round(time.time() - snap["started_at"], 1)
            elif snap["finished_at"] and snap["started_at"]:
                snap["elapsed_sec"] = round(snap["finished_at"] - snap["started_at"], 1)
            else:
                snap["elapsed_sec"] = 0.0
            return snap

    def _log(self, msg: str) -> None:
        ts = time.strftime("%H:%M:%S")
        with self._lock:
            self.state["logs"].append(f"[{ts}] {msg}")
            if len(self.state["logs"]) > 200:
                self.state["logs"] = self.state["logs"][-200:]

    def start_batch(
        self,
        items: List[Dict[str, Any]],
        output_dir: str,
        mode: str = "auto",
        low_priority: bool = True,
        skip_existing: bool = True,
        music_path: str = "",
        music_volume: float = 0.05,
        speed: float = 1.0,
        mute_original: bool = False,
        best_hook_first: bool = False,
        trim_tail: bool = False,
    ) -> None:
        with self._lock:
            if self.state["running"]:
                raise RuntimeError("Đang có tiến trình ghép chạy ngầm. Hãy đợi xong hoặc bấm Dừng.")
            if not items:
                raise ValueError("Chưa chọn bộ clip nào để ghép.")

            self._cancel_event.clear()
            out_dir_resolved = str(Path(output_dir).expanduser().resolve())
            prepared_items = []
            for it in items:
                out_path = str(Path(out_dir_resolved) / it["output_name"])
                prepared_items.append(
                    {
                        "id": it["id"],
                        "clips": list(it["clips"]),
                        "output_name": it["output_name"],
                        "output_path": out_path,
                        "status": "pending",
                        "progress": 0.0,
                        "message": "Đang chờ...",
                        "elapsed_sec": 0.0,
                        "size_mb": 0.0,
                        "method": "",
                    }
                )

            self.state = {
                "running": True,
                "done": False,
                "cancelled": False,
                "mode": mode,
                "output_dir": out_dir_resolved,
                "started_at": time.time(),
                "finished_at": 0.0,
                "total": len(prepared_items),
                "completed": 0,
                "succeeded": 0,
                "failed": 0,
                "skipped": 0,
                "current_index": -1,
                "current_id": "",
                "current_progress": 0.0,
                "current_stage": "Đang khởi động...",
                "overall_progress": 0.0,
                "items": prepared_items,
                "logs": [],
            }

        self._worker = threading.Thread(
            target=self._run_worker,
            args=(mode, low_priority, skip_existing, music_path, music_volume, speed, mute_original, best_hook_first, trim_tail),
            daemon=True,
        )
        self._worker.start()

    def cancel(self) -> None:
        self._cancel_event.set()
        self._log("Đang yêu cầu dừng...")

    def _run_worker(
        self,
        mode: str,
        low_priority: bool,
        skip_existing: bool,
        music_path: str = "",
        music_volume: float = 0.05,
        speed: float = 1.0,
        mute_original: bool = False,
        best_hook_first: bool = False,
        trim_tail: bool = False,
    ) -> None:
        bgm_note = f" | Nhạc nền: {os.path.basename(music_path)} ({int(round(music_volume * 100))}%)" if music_path else ""
        spd_note = f" | Tốc độ: x{speed:g}" if abs(speed - 1.0) > 1e-3 else ""
        hook_note = " | 🔥 Hook #1: Bật" if best_hook_first else ""
        trim_note = " | ✂️ Cắt dư cuối: Bật" if trim_tail else ""
        self._log(
            f"Bắt đầu ghép {self.state['total']} video | Chế độ: {mode}{spd_note}{hook_note}{trim_note} | "
            f"Chạy nền êm ái: {'Bật' if low_priority else 'Tắt'}{bgm_note}"
        )
        total = self.state["total"]

        for idx in range(total):
            if self._cancel_event.is_set():
                with self._lock:
                    for rem in range(idx, total):
                        self.state["items"][rem]["status"] = "cancelled"
                        self.state["items"][rem]["message"] = "Đã hủy"
                    self.state["cancelled"] = True
                break

            with self._lock:
                item = self.state["items"][idx]
                item["status"] = "running"
                item["message"] = "Đang kiểm tra clip..."
                self.state["current_index"] = idx
                self.state["current_id"] = item["id"]
                self.state["current_progress"] = 0.0
                self.state["current_stage"] = f"Đang xử lý {item['id']}..."

            out_path = Path(item["output_path"])
            if skip_existing and out_path.is_file() and out_path.stat().st_size > 0:
                size_mb = round(out_path.stat().st_size / (1024 * 1024), 2)
                self._log(f"Bỏ qua {item['id']} (đã có sẵn {out_path.name})")
                with self._lock:
                    item["status"] = "skipped"
                    item["progress"] = 100.0
                    item["size_mb"] = size_mb
                    item["message"] = f"Đã có sẵn ({size_mb} MB)"
                    self.state["skipped"] += 1
                    self.state["completed"] += 1
                    self.state["overall_progress"] = round((self.state["completed"] / total) * 100.0, 1)
                continue

            self._log(f"[{idx + 1}/{total}] Đang ghép {item['id']} ({len(item['clips'])} clip)...")

            def _on_progress(pct: float, stage: str, item_idx: int = idx) -> None:
                with self._lock:
                    self.state["items"][item_idx]["progress"] = round(pct, 1)
                    self.state["items"][item_idx]["message"] = f"{stage} ({pct:.0f}%)"
                    self.state["current_progress"] = round(pct, 1)
                    self.state["current_stage"] = stage
                    overall = ((self.state["completed"] + (pct / 100.0)) / total) * 100.0
                    self.state["overall_progress"] = round(min(99.9, overall), 1)

            try:
                track = resolve_music_file(music_path, idx) if music_path else None
                res = merge_clips(
                    item["clips"],
                    item["output_path"],
                    mode=mode,
                    low_priority=low_priority,
                    on_progress=_on_progress,
                    on_log=lambda m: self._log(f"  {m}"),
                    cancel_event=self._cancel_event,
                    music_file=track,
                    music_volume=music_volume,
                    speed=speed,
                    mute_original=mute_original,
                    best_hook_first=best_hook_first,
                    trim_tail=trim_tail,
                )
                method_vi = str(res["method"])
                self._log(
                    f"  ✓ Xong {item['output_name']} ({res['size_mb']} MB, {res['elapsed_sec']}s, {method_vi})"
                )
                with self._lock:
                    item["status"] = "done"
                    item["progress"] = 100.0
                    item["elapsed_sec"] = res["elapsed_sec"]
                    item["size_mb"] = res["size_mb"]
                    item["method"] = method_vi
                    item["message"] = f"Xong ({res['size_mb']} MB • {res['elapsed_sec']}s • {method_vi})"
                    self.state["succeeded"] += 1
                    self.state["completed"] += 1
                    self.state["overall_progress"] = round((self.state["completed"] / total) * 100.0, 1)
            except Exception as exc:
                err_msg = str(exc).strip() or "Lỗi không xác định"
                if self._cancel_event.is_set():
                    with self._lock:
                        item["status"] = "cancelled"
                        item["message"] = "Đã hủy"
                        self.state["cancelled"] = True
                    self._log(f"Đã dừng tại {item['id']}.")
                    continue
                self._log(f"  ✗ LỖI {item['id']}: {err_msg}")
                with self._lock:
                    item["status"] = "error"
                    item["message"] = err_msg[:180]
                    self.state["failed"] += 1
                    self.state["completed"] += 1
                    self.state["overall_progress"] = round((self.state["completed"] / total) * 100.0, 1)

        with self._lock:
            self.state["running"] = False
            self.state["done"] = True
            self.state["finished_at"] = time.time()
            if not self.state["cancelled"]:
                self.state["overall_progress"] = 100.0
            ok = self.state["succeeded"]
            sk = self.state["skipped"]
            fl = self.state["failed"]
            cancelled = self.state["cancelled"]

        if cancelled:
            self._log("Đã dừng ghép theo yêu cầu.")
        else:
            summary = f"Xong {ok}/{total} video"
            if sk:
                summary += f" (bỏ qua {sk} đã có sẵn)"
            if fl:
                summary += f", {fl} lỗi"
            self._log(f"Hoàn tất! {summary}.")
            if ok == 0 and fl > 0:
                _notify_with_error_sound("⚠️ GhepClip gặp lỗi ghép!", summary)
            else:
                send_notification("GhepClip đã xong!", summary)


_ERROR_ALERT_LOCK = threading.Lock()
_LAST_ERROR_SPEAK_AT = 0.0


def _build_error_voice_vn(reason: str) -> str:
    low = (reason or "").lower()
    if "ổ cứng" in low or "đầy" in low or "no space" in low or "dung lượng" in low:
        return "Báo lỗi ní ơi! Ổ cứng gần đầy rồi, dọn trống máy để chạy tiếp nha!"
    if "hết lượt" in low or "gia hạn" in low or "quota" in low or "mua thêm" in low:
        return "Báo lỗi ní ơi! Bot đã hết lượt rồi, kiểm tra lại tài khoản giúp em nha!"
    if "qr" in low or "đăng nhập" in low or "khung chat" in low:
        return "Báo lỗi ní ơi! Telegram chưa kết nối hoặc chưa mở khung chat, kiểm tra lại giúp em nha!"
    if "4 clip lỗi" in low or "liên tiếp" in low:
        return "Báo lỗi ní ơi! Bị lỗi liên tiếp nên máy đã tự dừng, kiểm tra lại giúp em nha!"
    return "Báo lỗi ní ơi! App gặp lỗi không thể chạy tiếp, kiểm tra lại máy giúp em nha!"


def play_error_alert_os(reason: str = "", force: bool = False) -> str:
    """Play unmistakable Windows system alarm beeps even when browser is minimized."""
    global _LAST_ERROR_SPEAK_AT
    spoken = _build_error_voice_vn(reason)
    now = time.time()
    with _ERROR_ALERT_LOCK:
        if not force and (now - _LAST_ERROR_SPEAK_AT) < 6.0:
            return spoken
        _LAST_ERROR_SPEAK_AT = now

    def _run() -> None:
        try:
            import winsound  # type: ignore
            for _ in range(2):
                winsound.Beep(880, 170)
                winsound.Beep(660, 170)
                winsound.Beep(520, 280)
                time.sleep(0.18)
        except Exception:
            try:
                import winsound  # type: ignore
                winsound.MessageBeep(winsound.MB_ICONHAND)
            except Exception:
                pass

    threading.Thread(target=_run, daemon=True).start()
    return spoken


def _notify_with_error_sound(title: str, body: str) -> None:
    send_notification(title, body)
    low_t = (title or "").lower()
    if "lỗi" in low_t or "⚠" in low_t:
        play_error_alert_os(body, force=False)


JOB_MANAGER = JobManager()
CGPT_QUEUE = ChatGPTImageQueue(
    notify_fn=_notify_with_error_sound,
    state_file=Path.home() / ".ghepclip_cgpt_queue.json",
    default_engine="chatgpt",
)
FLOW_QUEUE = ChatGPTImageQueue(
    notify_fn=_notify_with_error_sound,
    state_file=Path.home() / ".ghepclip_flow_queue.json",
    default_engine="flow",
)
TELE_WEB = TelegramWebQueue(notify_fn=_notify_with_error_sound)
TELE_PW = TelegramPlaywrightQueue(notify_fn=_notify_with_error_sound)
CGPT_EXT_DIR = APP_DIR / "GhepClip-ChatGPT-Extension"
SERVER_REF: List[ThreadingHTTPServer] = []


import importlib.util

_HAS_TKINTER = importlib.util.find_spec("tkinter") is not None

_PS_TOPMOST_SETUP = (
    "[Console]::OutputEncoding = [System.Text.Encoding]::UTF8; "
    "Add-Type -AssemblyName System.Windows.Forms; "
    "Add-Type -AssemblyName System.Drawing; "
    "[System.Windows.Forms.Application]::EnableVisualStyles(); "
    "Add-Type -TypeDefinition 'using System; using System.Runtime.InteropServices; "
    "public static class GcWin32 { "
    "[DllImport(\"user32.dll\")] public static extern bool SetForegroundWindow(IntPtr hWnd); "
    "[DllImport(\"user32.dll\")] public static extern bool BringWindowToTop(IntPtr hWnd); "
    "}' -ErrorAction SilentlyContinue; "
    "$owner = New-Object System.Windows.Forms.Form; "
    "$owner.TopMost = $true; "
    "$owner.StartPosition = 'CenterScreen'; "
    "$owner.FormBorderStyle = 'None'; "
    "$owner.Size = New-Object System.Drawing.Size(1, 1); "
    "$owner.Opacity = 0; "
    "$owner.ShowInTaskbar = $false; "
    "$owner.Show(); "
    "$owner.Activate(); "
    "try { [GcWin32]::BringWindowToTop($owner.Handle) | Out-Null; [GcWin32]::SetForegroundWindow($owner.Handle) | Out-Null } catch {}; "
)


def _run_tk_picker(mode: str, title: str) -> Optional[str]:
    """Run native Windows folder/file picker in an isolated subprocess (thread-safe)."""
    if not _HAS_TKINTER:
        return None
    code = (
        "import sys, tkinter as tk\n"
        "from tkinter import filedialog\n"
        "root = tk.Tk()\n"
        "root.withdraw()\n"
        "root.attributes('-topmost', True)\n"
        "root.lift()\n"
        "root.focus_force()\n"
        "if sys.argv[1] == 'folder':\n"
        "    res = filedialog.askdirectory(parent=root, title=sys.argv[2])\n"
        "elif sys.argv[1] == 'audio':\n"
        "    res = filedialog.askopenfilename(parent=root, title=sys.argv[2], "
        "filetypes=[('Audio', '*.mp3 *.m4a *.wav *.aac *.flac *.ogg'), ('All files', '*.*')])\n"
        "else:\n"
        "    res = filedialog.askopenfilename(parent=root, title=sys.argv[2], "
        "filetypes=[('Video', '*.mp4 *.mov *.m4v *.mkv'), ('All files', '*.*')])\n"
        "root.destroy()\n"
        "print(res or '')\n"
    )
    res = subprocess.run(
        [sys.executable, "-c", code, mode, title],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
        **_hidden_popen_kwargs(),
    )
    if res.returncode == 0:
        picked = (res.stdout or "").strip()
        if picked:
            return os.path.normpath(picked)
    return None


def _run_ps_picker(mode: str, title: str) -> Optional[str]:
    """PowerShell topmost native picker (ALWAYS pops in front of app window + UTF-8 Vietnamese paths)."""
    if not IS_WINDOWS:
        return None
    safe_title = title.replace("'", "''")
    if mode == "folder":
        ps = (
            _PS_TOPMOST_SETUP
            + "$d = New-Object System.Windows.Forms.FolderBrowserDialog; "
            + f"$d.Description = '{safe_title}'; "
            + "$d.UseDescriptionForTitle = $true; "
            + "if ($d.ShowDialog($owner) -eq 'OK') { Write-Output $d.SelectedPath }; "
            + "$owner.Close(); $owner.Dispose()"
        )
    elif mode == "audio":
        ps = (
            _PS_TOPMOST_SETUP
            + "$d = New-Object System.Windows.Forms.OpenFileDialog; "
            + f"$d.Title = '{safe_title}'; "
            + "$d.Filter = 'Audio (*.mp3;*.m4a;*.wav;*.aac;*.flac;*.ogg)|*.mp3;*.m4a;*.wav;*.aac;*.flac;*.ogg|All files (*.*)|*.*'; "
            + "if ($d.ShowDialog($owner) -eq 'OK') { Write-Output $d.FileName }; "
            + "$owner.Close(); $owner.Dispose()"
        )
    else:
        ps = (
            _PS_TOPMOST_SETUP
            + "$d = New-Object System.Windows.Forms.OpenFileDialog; "
            + f"$d.Title = '{safe_title}'; "
            + "$d.Filter = 'Video (*.mp4;*.mov;*.m4v;*.mkv)|*.mp4;*.mov;*.m4v;*.mkv|All files (*.*)|*.*'; "
            + "if ($d.ShowDialog($owner) -eq 'OK') { Write-Output $d.FileName }; "
            + "$owner.Close(); $owner.Dispose()"
        )
    res = subprocess.run(
        ["powershell", "-NoProfile", "-STA", "-Command", ps],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
        **_hidden_popen_kwargs(),
    )
    picked = (res.stdout or "").strip()
    return os.path.normpath(picked) if picked else None



_PICKER_LOCK = threading.Lock()
_PICKER_JOBS: Dict[str, Dict[str, Any]] = {}
_ACTIVE_PICKER_ID: str = ""


def _start_async_picker(endpoint: str, prompt_text: str) -> str:
    global _ACTIVE_PICKER_ID
    with _PICKER_LOCK:
        if _ACTIVE_PICKER_ID and _ACTIVE_PICKER_ID in _PICKER_JOBS:
            cur = _PICKER_JOBS[_ACTIVE_PICKER_ID]
            if not cur.get("done") and cur.get("endpoint") == endpoint:
                return _ACTIVE_PICKER_ID
        jid = f"pk_{int(time.time() * 1000)}_{len(_PICKER_JOBS) + 1}"
        if len(_PICKER_JOBS) > 40:
            for old_k in list(_PICKER_JOBS.keys())[:-15]:
                _PICKER_JOBS.pop(old_k, None)
        _PICKER_JOBS[jid] = {"done": False, "endpoint": endpoint, "result": None, "error": ""}
        _ACTIVE_PICKER_ID = jid

    def _worker() -> None:
        global _ACTIVE_PICKER_ID
        res_obj: Dict[str, Any] = {}
        err_msg = ""
        try:
            if endpoint == "/api/pick_folder":
                res_obj = {"path": pick_folder(prompt_text or "Chọn thư mục") or ""}
            elif endpoint == "/api/pick_file":
                res_obj = {"path": pick_file(prompt_text or "Chọn file video") or ""}
            elif endpoint == "/api/pick_videos":
                res_obj = {"paths": pick_videos(prompt_text or "Chọn 1 hoặc nhiều clip cần ghép")}
            elif endpoint == "/api/pick_audio":
                res_obj = {"path": pick_audio(prompt_text or "Chọn file nhạc nền") or ""}
            elif endpoint == "/api/cgpt/pick_images":
                res_obj = {"paths": pick_images(prompt_text or "Chọn 1 hoặc nhiều ảnh sản phẩm")}
            else:
                err_msg = f"Unknown picker endpoint: {endpoint}"
        except Exception as exc:
            err_msg = str(exc)
        with _PICKER_LOCK:
            job = _PICKER_JOBS.get(jid)
            if job is not None:
                job["result"] = res_obj
                job["error"] = err_msg
                job["done"] = True
            if _ACTIVE_PICKER_ID == jid:
                _ACTIVE_PICKER_ID = ""

    threading.Thread(target=_worker, name=f"ghepclip-picker-{jid}", daemon=True).start()
    return jid


def _poll_async_picker(jid: str) -> Dict[str, Any]:
    with _PICKER_LOCK:
        job = _PICKER_JOBS.get(jid)
        if not job:
            return {"done": True, "result": {}, "error": ""}
        return {
            "done": bool(job.get("done")),
            "result": job.get("result") or {},
            "error": str(job.get("error") or ""),
        }


def pick_folder(prompt: str = "Chọn thư mục chứa clip") -> Optional[str]:
    if IS_WINDOWS:
        return _run_ps_picker("folder", prompt)
    return _run_tk_picker("folder", prompt)


def pick_file(prompt: str = "Chọn file video") -> Optional[str]:
    if IS_WINDOWS:
        return _run_ps_picker("file", prompt)
    return _run_tk_picker("file", prompt)


def pick_audio(prompt: str = "Chọn file nhạc nền") -> Optional[str]:
    if IS_WINDOWS:
        return _run_ps_picker("audio", prompt)
    return _run_tk_picker("audio", prompt)


def pick_videos(prompt: str = "Chọn 1 hoặc nhiều clip cần ghép") -> List[str]:
    if IS_WINDOWS:
        safe_title = prompt.replace("'", "''")
        ps = (
            _PS_TOPMOST_SETUP
            + "$d = New-Object System.Windows.Forms.OpenFileDialog; "
            + f"$d.Title = '{safe_title}'; "
            + "$d.Multiselect = $true; "
            + "$d.Filter = 'Video (*.mp4;*.mov;*.m4v;*.mkv)|*.mp4;*.mov;*.m4v;*.mkv|All files (*.*)|*.*'; "
            + "if ($d.ShowDialog($owner) -eq 'OK') { $d.FileNames | ForEach-Object { Write-Output $_ } }; "
            + "$owner.Close(); $owner.Dispose()"
        )
        ps_res = subprocess.run(
            ["powershell", "-NoProfile", "-STA", "-Command", ps],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
            **_hidden_popen_kwargs(),
        )
        return [os.path.normpath(ln.strip()) for ln in (ps_res.stdout or "").splitlines() if ln.strip()]
    one = pick_file(prompt)
    return [one] if one else []


STAGED_CLIPS_DIR = Path.home() / "GhepClip_ChonLe"
_STAGE_VIDEO_EXTS = {".mp4", ".mov", ".m4v", ".mkv"}


def stage_selected_clips(paths: List[str], append: bool) -> Dict[str, Any]:
    """Gather individually picked clips into one working folder (hardlink = 0 MB extra, fallback copy keeps mtime)."""
    import shutil as _sh
    STAGED_CLIPS_DIR.mkdir(parents=True, exist_ok=True)
    if not append:
        for f in STAGED_CLIPS_DIR.iterdir():
            if f.is_file():
                try:
                    f.unlink()
                except Exception:
                    pass
    added = 0
    valid = [Path(p) for p in paths if Path(p).is_file() and Path(p).suffix.lower() in _STAGE_VIDEO_EXTS]
    for src in valid:
        dst = STAGED_CLIPS_DIR / src.name
        if dst.exists():
            try:
                if dst.samefile(src) or dst.stat().st_size == src.stat().st_size:
                    continue
            except Exception:
                pass
            n = 2
            while dst.exists():
                dst = STAGED_CLIPS_DIR / f"{src.stem}_lan{n}{src.suffix}"
                n += 1
        try:
            os.link(src, dst)
        except Exception:
            _sh.copy2(src, dst)
        added += 1
    total = sum(1 for f in STAGED_CLIPS_DIR.iterdir() if f.is_file() and f.suffix.lower() in _STAGE_VIDEO_EXTS)
    out_base = valid[0].parent if valid else STAGED_CLIPS_DIR
    return {"folder": str(STAGED_CLIPS_DIR), "output_dir": str(out_base / "output_merged"), "added": added, "total": total}


def clear_staged_clips() -> None:
    if STAGED_CLIPS_DIR.is_dir():
        for f in STAGED_CLIPS_DIR.iterdir():
            if f.is_file():
                try:
                    f.unlink()
                except Exception:
                    pass


def pick_images(prompt: str = "Chọn 1 hoặc nhiều ảnh sản phẩm") -> List[str]:
    if IS_WINDOWS:
        safe_title = prompt.replace("'", "''")
        ps = (
            _PS_TOPMOST_SETUP
            + "$d = New-Object System.Windows.Forms.OpenFileDialog; "
            + f"$d.Title = '{safe_title}'; "
            + "$d.Multiselect = $true; "
            + "$d.Filter = 'Images (*.jpg;*.jpeg;*.png;*.webp;*.heic)|*.jpg;*.jpeg;*.png;*.webp;*.heic|All files (*.*)|*.*'; "
            + "if ($d.ShowDialog($owner) -eq 'OK') { $d.FileNames | ForEach-Object { Write-Output $_ } }; "
            + "$owner.Close(); $owner.Dispose()"
        )
        ps_res = subprocess.run(
            ["powershell", "-NoProfile", "-STA", "-Command", ps],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
            **_hidden_popen_kwargs(),
        )
        return [os.path.normpath(ln.strip()) for ln in (ps_res.stdout or "").splitlines() if ln.strip()]
    if _HAS_TKINTER:
        code = (
            "import sys, tkinter as tk\n"
            "from tkinter import filedialog\n"
            "root = tk.Tk()\n"
            "root.withdraw()\n"
            "root.attributes('-topmost', True)\n"
            "res = filedialog.askopenfilenames(parent=root, title=sys.argv[1], "
            "filetypes=[('Images', '*.jpg *.jpeg *.png *.webp *.heic'), ('All files', '*.*')])\n"
            "root.destroy()\n"
            "for p in res:\n"
            "    print(p)\n"
        )
        res = subprocess.run(
            [sys.executable, "-c", code, prompt],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
            **_hidden_popen_kwargs(),
        )
        if res.returncode == 0:
            return [os.path.normpath(ln.strip()) for ln in (res.stdout or "").splitlines() if ln.strip()]
    return []


def open_in_explorer(path: str) -> None:
    if not os.path.exists(path):
        return
    if IS_WINDOWS:
        os.startfile(path)  # type: ignore[attr-defined]
    else:
        subprocess.Popen(["open", path], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def _find_win_chrome_or_edge() -> Optional[str]:
    if not IS_WINDOWS:
        return None
    pf = os.environ.get("ProgramFiles", r"C:\Program Files")
    pf86 = os.environ.get("ProgramFiles(x86)", r"C:\Program Files (x86)")
    lad = os.environ.get("LOCALAPPDATA", "")
    for exe in (
        os.path.join(pf, r"Google\Chrome\Application\chrome.exe"),
        os.path.join(pf86, r"Google\Chrome\Application\chrome.exe"),
        os.path.join(lad, r"Google\Chrome\Application\chrome.exe"),
        os.path.join(pf86, r"Microsoft\Edge\Application\msedge.exe"),
        os.path.join(pf, r"Microsoft\Edge\Application\msedge.exe"),
    ):
        if exe and os.path.isfile(exe):
            return exe
    return None


def set_worker_window_hidden(service: str, hidden: bool) -> Dict[str, Any]:
    """Hide (move off-screen without throttling JS) or restore dedicated ChatGPT/Telegram app window on Windows."""
    if not IS_WINDOWS:
        return {"ok": True, "status": "non_windows", "hidden": hidden}
    title_kw = "Telegram" if service == "telegram" else "ChatGPT"
    if hidden:
        pos_expr = "Add-Type -AssemblyName System.Windows.Forms; $b=[System.Windows.Forms.Screen]::PrimaryScreen.Bounds; $tx=$b.Width-10; $ty=$b.Height-10;"
        bring = ""
    else:
        pos_expr = "$tx=110; $ty=70;"
        bring = "[GcWinMove]::ShowWindow($h, 9) | Out-Null; [GcWinMove]::SetForegroundWindow($h) | Out-Null;"
    ps = (
        "Add-Type -TypeDefinition 'using System; using System.Runtime.InteropServices; "
        "public static class GcWinMove { "
        "[DllImport(\"user32.dll\")] public static extern bool MoveWindow(IntPtr hWnd, int X, int Y, int nWidth, int nHeight, bool bRepaint); "
        "[DllImport(\"user32.dll\")] public static extern bool ShowWindow(IntPtr hWnd, int nCmdShow); "
        "[DllImport(\"user32.dll\")] public static extern bool SetForegroundWindow(IntPtr hWnd); "
        "}' -ErrorAction SilentlyContinue; "
        + pos_expr + " "
        f"$procs = Get-Process chrome,msedge -ErrorAction SilentlyContinue | Where-Object {{ $_.MainWindowHandle -ne 0 -and $_.MainWindowTitle -like '*{title_kw}*' }}; "
        "if ($procs) { foreach ($p in $procs) { $h = $p.MainWindowHandle; "
        f"[GcWinMove]::MoveWindow($h, $tx, $ty, 1020, 760, $true) | Out-Null; {bring} }} Write-Output 'found' }} else {{ Write-Output 'not_found' }}"
    )
    try:
        r = subprocess.run(
            ["powershell", "-NoProfile", "-Command", ps],
            capture_output=True, text=True, timeout=8, check=False, **_hidden_popen_kwargs()
        )
        st = (r.stdout or "").strip() or "ok"
        return {"ok": True, "status": st, "hidden": hidden}
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


def open_worker_window(service: str, hidden: bool = True) -> Dict[str, Any]:
    url = "https://web.telegram.org/a/#@GrokKian4_bot" if service == "telegram" else "https://chatgpt.com/"
    res = set_worker_window_hidden(service, hidden=hidden)
    if res.get("status") == "found":
        return res
    exe = _find_win_chrome_or_edge()
    if exe:
        args = [exe, f"--app={url}", "--window-size=1020,760"]
        if hidden:
            args.append("--window-position=-2400,100")
        else:
            args.append("--window-position=110,70")
        subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if hidden:
            def _tuck() -> None:
                for d in (1.5, 3.0):
                    time.sleep(d)
                    set_worker_window_hidden(service, hidden=True)
            threading.Thread(target=_tuck, daemon=True).start()
        return {"ok": True, "status": "launched", "hidden": hidden}
    webbrowser.open(url)
    return {"ok": True, "status": "browser_fallback", "hidden": False}


HTML_PAGE = r"""<!DOCTYPE html>
<html lang="vi">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>GhepClip Windows — Ghép 3 clip (1-2-3)</title>
<style>
  :root {
    --bg-outer: #090b09;
    --bg-panel: #101410;
    --card: #161b15;
    --card-2: #1c221b;
    --border: rgba(198, 236, 164, 0.12);
    --border-strong: rgba(198, 236, 164, 0.28);
    --text: #f1f5ee;
    --muted: #8f9e8b;
    --accent: #c3eb97;
    --accent-hover: #d2f3ad;
    --accent-ink: #11190e;
    --accent-soft: rgba(195, 235, 151, 0.12);
    --accent-glow: 0 0 24px rgba(195, 235, 151, 0.30);
    --warm: #e6c28c;
    --warm-soft: rgba(230, 194, 140, 0.12);
    --red: #f08c84;
    --red-soft: rgba(240, 140, 132, 0.13);
    --radius: 18px;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    font-family: "Segoe UI", system-ui, -apple-system, Roboto, sans-serif;
    background: var(--bg-outer);
    color: var(--text);
    line-height: 1.5;
    min-height: 100vh;
  }
  code { background: var(--accent-soft); color: var(--accent); padding: 1px 6px; border-radius: 6px; font-size: 0.9em; }
  ::-webkit-scrollbar { width: 7px; height: 7px; }
  ::-webkit-scrollbar-thumb { background: rgba(195, 235, 151, 0.18); border-radius: 999px; }

  .shell { display: grid; grid-template-columns: 232px 1fr; min-height: 100vh; gap: 14px; padding: 14px; max-width: 1440px; margin: 0 auto; }
  @media (max-width: 900px) { .shell { grid-template-columns: 1fr; padding: 10px; } .sidebar { position: static !important; height: auto !important; } }

  .sidebar {
    position: sticky; top: 14px; height: calc(100vh - 28px);
    display: flex; flex-direction: column; justify-content: space-between;
    padding: 20px 14px 16px; border-radius: 20px; background: #0d100d;
    border: 1px solid rgba(198, 236, 164, 0.08);
  }
  .side-brand { display: flex; align-items: center; gap: 11px; padding: 4px 8px 16px; border-bottom: 1px solid rgba(198, 236, 164, 0.08); margin-bottom: 18px; }
  .logo { width: 36px; height: 36px; border-radius: 10px; background: var(--accent); color: var(--accent-ink); display: grid; place-items: center; box-shadow: 0 0 18px rgba(195, 235, 151, 0.35); flex-shrink: 0; }
  .brand-title { font-size: 13.5px; font-weight: 800; letter-spacing: 0.12em; }
  .brand-sub { font-size: 10.5px; color: var(--muted); }
  .side-status { display: flex; align-items: center; gap: 7px; font-size: 11px; color: var(--muted); padding: 0 8px 16px; }
  .dot { width: 7px; height: 7px; border-radius: 50%; background: var(--accent); box-shadow: 0 0 10px var(--accent); flex-shrink: 0; }
  .side-label { font-size: 10px; letter-spacing: 0.14em; text-transform: uppercase; color: #5e6d5b; padding: 0 10px 8px; font-weight: 700; }
  .side-nav { display: flex; flex-direction: column; gap: 4px; }
  .nav-item {
    display: flex; align-items: center; justify-content: space-between; width: 100%;
    border: 1px solid transparent; background: transparent; color: var(--muted);
    padding: 10px 12px; border-radius: 11px; font-size: 13px; font-weight: 600;
    cursor: pointer; text-align: left; transition: all 0.16s ease;
  }
  .nav-item:hover { color: var(--text); background: rgba(195, 235, 151, 0.05); border-color: transparent; }
  .nav-item.active { background: rgba(195, 235, 151, 0.11); border-color: rgba(195, 235, 151, 0.22); color: var(--accent); }
  .nav-num { font-size: 10px; font-family: monospace; opacity: 0.65; }
  .side-foot { padding-top: 14px; border-top: 1px solid rgba(198, 236, 164, 0.08); display: flex; flex-direction: column; gap: 8px; }

  .main-panel {
    background: radial-gradient(ellipse 65% 28% at 50% 0%, rgba(195, 235, 151, 0.07) 0%, transparent 70%), var(--bg-panel);
    border: 1px solid var(--border); border-radius: 22px; overflow: hidden; display: flex; flex-direction: column;
  }
  .topbar { display: flex; align-items: center; justify-content: space-between; gap: 14px; padding: 14px 28px; border-bottom: 1px solid rgba(198, 236, 164, 0.09); }
  .topbar-kicker { display: flex; align-items: center; gap: 9px; font-size: 10.5px; font-weight: 600; letter-spacing: 0.14em; text-transform: uppercase; color: #9cad98; }
  .close-btn { display: inline-flex; align-items: center; gap: 8px; border: none; background: transparent; color: var(--muted); font-size: 12px; padding: 4px 4px 4px 10px; cursor: pointer; border-radius: 999px; }
  .close-btn:hover { color: var(--text); background: rgba(255,255,255,0.04); }
  .close-circle { width: 26px; height: 26px; border-radius: 50%; border: 1px solid rgba(255,255,255,0.16); display: grid; place-items: center; font-size: 13px; color: var(--text); }
  .close-btn:hover .close-circle { border-color: var(--red); color: var(--red); }

  .canvas-body { padding: 30px 32px 44px; }
  .hero { display: grid; grid-template-columns: 1.15fr 1fr; gap: 28px; align-items: end; margin-bottom: 28px; padding-bottom: 24px; border-bottom: 1px solid rgba(198, 236, 164, 0.09); }
  @media (max-width: 780px) { .hero { grid-template-columns: 1fr; gap: 16px; } .canvas-body { padding: 20px 18px 36px; } }
  .hero-kicker { font-size: 10.5px; font-weight: 700; letter-spacing: 0.16em; text-transform: uppercase; color: var(--accent); margin-bottom: 10px; }
  .hero h1 { margin: 0; font-size: clamp(28px, 3.3vw, 40px); font-weight: 800; line-height: 1.08; letter-spacing: -0.03em; }
  .hero h1 em { font-style: italic; color: var(--accent); font-weight: 700; }
  .hero-desc { margin: 0 0 16px; font-size: 13.5px; color: var(--muted); max-width: 440px; }
  .preset-pills { display: flex; gap: 8px; flex-wrap: wrap; margin-bottom: 12px; }
  .preset-pill { border: 1px solid rgba(255,255,255,0.15); background: transparent; color: #c5d1c1; padding: 8px 16px; border-radius: 999px; font-size: 12.5px; font-weight: 600; cursor: pointer; transition: all 0.18s ease; }
  .preset-pill:hover { border-color: rgba(195,235,151,0.45); color: var(--text); background: rgba(195,235,151,0.06); }
  .preset-pill.active-matcha { background: var(--accent); border-color: var(--accent); color: var(--accent-ink); font-weight: 700; box-shadow: var(--accent-glow); }
  .preset-pill.active-warm { background: var(--warm); border-color: var(--warm); color: #1c1409; font-weight: 700; box-shadow: 0 0 22px rgba(230,194,140,0.30); }
  .hero-meta { font-size: 10.5px; letter-spacing: 0.14em; text-transform: uppercase; color: #6f7f6c; font-weight: 600; }

  .pill { font-size: 11.5px; font-weight: 600; padding: 4px 11px; border-radius: 999px; border: 1px solid var(--border); background: var(--card); color: var(--muted); }
  .pill.ok { color: var(--accent); border-color: rgba(195,235,151,0.3); background: var(--accent-soft); }
  .pill.warn { color: var(--warm); border-color: rgba(230,194,140,0.32); background: var(--warm-soft); }
  .pill.run { color: var(--accent); border-color: rgba(195,235,151,0.45); background: rgba(195,235,151,0.16); }

  .card { background: var(--card); border: 1px solid var(--border); border-radius: var(--radius); padding: 20px 22px; margin-bottom: 16px; }
  .row { display: flex; gap: 10px; align-items: center; flex-wrap: wrap; }
  .row + .row { margin-top: 12px; }
  label.field-label { font-size: 12.5px; color: var(--muted); min-width: 108px; font-weight: 600; }
  input[type="text"], select { background: #121611; border: 1px solid rgba(198,236,164,0.14); color: var(--text); border-radius: 11px; padding: 9px 13px; font-size: 13px; outline: none; }
  input[type="text"] { flex: 1; min-width: 210px; }
  input[type="text"]:focus, select:focus { border-color: var(--accent); box-shadow: 0 0 0 3px rgba(195,235,151,0.12); }
  input[type="checkbox"] { accent-color: var(--accent); width: 15px; height: 15px; cursor: pointer; }

  button { font-family: inherit; border: 1px solid rgba(255,255,255,0.14); background: transparent; color: var(--text); padding: 8px 15px; border-radius: 999px; font-size: 13px; font-weight: 600; cursor: pointer; transition: all 0.16s ease; }
  button:hover:not(:disabled) { border-color: rgba(195,235,151,0.45); background: rgba(195,235,151,0.08); color: var(--accent); }
  button:disabled { opacity: 0.38; cursor: not-allowed; }
  button.primary { background: var(--accent); border-color: var(--accent); color: var(--accent-ink); padding: 11px 24px; font-size: 13.5px; font-weight: 700; box-shadow: var(--accent-glow); }
  button.primary:hover:not(:disabled) { background: var(--accent-hover); color: var(--accent-ink); transform: translateY(-1px); }
  button.soft-matcha { background: var(--accent-soft); border-color: rgba(195,235,151,0.30); color: var(--accent); }
  button.soft-warm { background: var(--warm-soft); border-color: rgba(230,194,140,0.35); color: var(--warm); }
  button.danger { background: var(--red-soft); border-color: rgba(240,140,132,0.32); color: var(--red); }
  button.small { padding: 6px 13px; font-size: 12px; }

  .banner { padding: 11px 14px; border-radius: 12px; font-size: 12.5px; margin-bottom: 14px; border: 1px solid rgba(230,194,140,0.3); background: var(--warm-soft); color: var(--warm); }
  .banner.err { border-color: rgba(240,140,132,0.35); background: var(--red-soft); color: #ffb8b2; }
  .hidden { display: none !important; }

  .group-toolbar { display: flex; justify-content: space-between; align-items: center; margin-bottom: 10px; flex-wrap: wrap; gap: 10px; }
  .group-list { max-height: 620px; overflow-y: auto; border: 1px solid var(--border); border-radius: 16px; background: #111510; padding: 10px; display: flex; flex-direction: column; gap: 12px; }
  .group-list.compact-mode { padding: 0; gap: 0; }
  .group-item { display: grid; grid-template-columns: 26px 150px 1fr auto; gap: 12px; align-items: center; padding: 11px 14px; border-bottom: 1px solid rgba(198,236,164,0.07); font-size: 13px; }
  .group-item:hover { background: rgba(195,235,151,0.04); }
  .group-item:last-child { border-bottom: none; }
  .group-visual-card { background: var(--card); border: 1px solid rgba(198,236,164,0.12); border-radius: 15px; padding: 12px 14px 14px; }
  .group-visual-head { display: flex; align-items: center; justify-content: space-between; gap: 10px; flex-wrap: wrap; margin-bottom: 11px; }
  .group-visual-left { display: flex; align-items: center; gap: 10px; min-width: 0; }
  .group-visual-grid { display: grid; grid-template-columns: repeat(6, minmax(0, 1fr)); gap: 10px; }
  @media (max-width: 1120px) { .group-visual-grid { grid-template-columns: repeat(4, minmax(0, 1fr)); } }
  @media (max-width: 720px) { .group-visual-grid { grid-template-columns: repeat(3, minmax(0, 1fr)); } }
  .gv-clip { position: relative; background: #121611; border: 1.5px solid rgba(198,236,164,0.12); border-radius: 12px; overflow: hidden; cursor: grab; user-select: none; transition: transform 0.14s ease, border-color 0.14s ease, opacity 0.14s ease; }
  .gv-clip:active { cursor: grabbing; }
  .gv-clip:hover { border-color: rgba(195,235,151,0.45); transform: translateY(-2px); }
  .gv-clip.is-dragging, .clip-pill.is-dragging { opacity: 0.32; transform: scale(0.95); border-style: dashed; }
  .gv-clip.drag-over-clip { border-color: var(--accent) !important; box-shadow: -4px 0 0 0 var(--accent), 0 0 18px rgba(195,235,151,0.35); transform: scale(1.02); }
  .clip-pill[draggable="true"] { cursor: grab; user-select: none; }
  .clip-pill.drag-over-clip { border-color: var(--accent) !important; box-shadow: -3px 0 0 0 var(--accent); }
  .group-visual-card.drag-over-group, .group-item.drag-over-group { border-color: var(--accent) !important; background: rgba(195,235,151,0.08) !important; box-shadow: 0 0 0 1px rgba(195,235,151,0.35); }
  .split-dropzone { display: flex; align-items: center; justify-content: center; gap: 8px; padding: 9px 14px; margin-bottom: 10px; border-radius: 12px; border: 1.5px dashed rgba(195,235,151,0.24); background: rgba(195,235,151,0.04); color: var(--muted); font-size: 12.5px; transition: all 0.16s ease; }
  .split-dropzone.dragging-active { border-color: rgba(195,235,151,0.55); background: rgba(195,235,151,0.10); color: var(--accent); padding: 13px 16px; font-weight: 600; }
  .split-dropzone.drag-over-new { border-color: var(--accent); border-style: solid; background: rgba(195,235,151,0.22); color: #fff; box-shadow: var(--accent-glow); }
  .group-list.is-drag-scrolling { box-shadow: inset 0 28px 24px -22px rgba(195,235,151,0.45), inset 0 -28px 24px -22px rgba(195,235,151,0.45); border-color: rgba(195,235,151,0.40); }
  .group-visual-card.is-held-group, .group-item.is-held-group { border-color: var(--accent) !important; box-shadow: 0 0 0 2px rgba(195,235,151,0.55), 0 0 24px rgba(195,235,151,0.22); background: rgba(195,235,151,0.06); }
  .group-drag-handle { display: inline-flex; align-items: center; gap: 6px; cursor: grab; user-select: none; padding: 3px 8px 3px 5px; border-radius: 9px; border: 1px solid transparent; }
  .group-drag-handle:hover { background: rgba(195,235,151,0.10); border-color: rgba(195,235,151,0.28); }
  .group-drag-handle:active { cursor: grabbing; }
  .group-grip { color: var(--accent); font-weight: 800; font-size: 13px; letter-spacing: -1px; opacity: 0.85; }
  .gv-clip.is-held { border-color: var(--accent) !important; box-shadow: 0 0 0 2px rgba(195,235,151,0.65), 0 0 22px rgba(195,235,151,0.35) !important; transform: translateY(-2px); }
  .gv-act-btn.hold.active { background: var(--accent); color: var(--accent-ink); }
  .drop-here-btn { border: 1.5px solid var(--accent); background: rgba(195,235,151,0.16); color: var(--accent); padding: 4px 11px; border-radius: 999px; font-size: 11.5px; font-weight: 700; cursor: pointer; }
  .drop-here-btn:hover { background: var(--accent); color: var(--accent-ink); }
  .hold-dock { position: fixed; left: 50%; bottom: 20px; transform: translateX(-50%); display: flex; align-items: center; gap: 12px; max-width: calc(100vw - 32px); padding: 9px 14px; border-radius: 16px; background: rgba(18,24,17,0.96); border: 1.5px solid rgba(195,235,151,0.55); box-shadow: 0 16px 42px rgba(0,0,0,0.72), 0 0 24px rgba(195,235,151,0.22); z-index: 960; }
  .hold-dock img { width: 34px; height: 50px; border-radius: 8px; object-fit: cover; border: 1px solid rgba(195,235,151,0.45); flex-shrink: 0; }
  .hold-dock-info { min-width: 0; }
  .hold-dock-title { font-size: 12.5px; font-weight: 700; color: var(--accent); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; max-width: 340px; }
  .hold-dock-sub { font-size: 11px; color: var(--muted); }
  .rename-btn { border: none; background: transparent; color: var(--muted); padding: 2px 6px; font-size: 12px; border-radius: 6px; cursor: pointer; margin-left: 4px; }
  .rename-btn:hover { background: rgba(195,235,151,0.14); color: var(--accent); border: none; }
  .gv-thumb { width: 100%; aspect-ratio: 9 / 14; object-fit: cover; display: block; background: #0a0d0a; }
  .gv-num { position: absolute; top: 7px; left: 7px; min-width: 24px; height: 24px; padding: 0 6px; border-radius: 999px; background: rgba(195,235,151,0.94); color: var(--accent-ink); font-weight: 800; font-size: 11.5px; display: inline-flex; align-items: center; justify-content: center; box-shadow: 0 3px 10px rgba(0,0,0,0.48); }
  .gv-actions { position: absolute; top: 6px; right: 6px; display: flex; gap: 3px; }
  .gv-act-btn { border: none; background: rgba(10,13,10,0.78); color: #eef4ec; width: 23px; height: 23px; padding: 0; border-radius: 7px; font-size: 11px; font-weight: 700; display: grid; place-items: center; cursor: pointer; }
  .gv-act-btn:hover { background: var(--accent); color: var(--accent-ink); }
  .gv-act-btn.del:hover { background: var(--red); color: #190908; }
  .gv-play-btn { position: absolute; right: 7px; bottom: 34px; border: 1px solid rgba(195,235,151,0.35); background: rgba(10,14,10,0.84); color: var(--accent); height: 26px; padding: 0 9px; border-radius: 999px; font-size: 11.5px; font-weight: 700; display: inline-flex; align-items: center; gap: 4px; cursor: pointer; z-index: 2; }
  .gv-play-btn:hover, .gv-play-btn.playing { background: var(--accent); color: var(--accent-ink); border-color: var(--accent); }
  .gv-clip.now-playing { border-color: var(--accent) !important; box-shadow: 0 0 0 2px rgba(195,235,151,0.55), 0 0 22px rgba(195,235,151,0.28) !important; }
  .preview-dock { position: fixed; right: 20px; bottom: 20px; width: 326px; max-width: calc(100vw - 24px); background: rgba(16,21,16,0.96); border: 1px solid rgba(195,235,151,0.34); border-radius: 18px; box-shadow: 0 18px 48px rgba(0,0,0,0.68); padding: 12px 14px 13px; z-index: 999; }
  .preview-dock-head { display: flex; align-items: center; justify-content: space-between; gap: 8px; margin-bottom: 8px; }
  .preview-dock-title { font-size: 12.5px; font-weight: 700; color: var(--accent); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .preview-dock-sub { font-size: 11px; color: var(--muted); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .preview-dock video { width: 100%; max-height: 185px; border-radius: 11px; background: #080a08; display: block; outline: none; }
  .preview-dock-bar { display: flex; align-items: center; justify-content: space-between; gap: 8px; margin-top: 9px; flex-wrap: wrap; }
  .gv-cap { padding: 7px 8px; font-size: 11px; font-weight: 500; color: #dbe5d7; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; background: #141913; }
  .view-toggle { display: inline-flex; background: #121611; border: 1px solid var(--border); border-radius: 999px; padding: 2px; gap: 2px; }
  .view-toggle button { border: none; padding: 4px 10px; font-size: 11.5px; border-radius: 999px; color: var(--muted); background: transparent; }
  .view-toggle button.active { background: var(--accent); color: var(--accent-ink); font-weight: 700; }
  .group-name { font-weight: 700; color: var(--text); word-break: break-word; }
  .clip-pills { display: flex; flex-wrap: wrap; gap: 6px; }
  .clip-pill { background: var(--card-2); border: 1px solid rgba(198,236,164,0.11); border-radius: 10px; padding: 4px 8px; font-size: 12px; color: #d8e2d4; }
  .clip-pill b { color: var(--accent); margin-right: 4px; }
  .badge { font-size: 11px; font-weight: 700; padding: 4px 10px; border-radius: 999px; white-space: nowrap; }
  .badge.ready { background: var(--accent-soft); color: var(--accent); }
  .badge.incomplete { background: var(--warm-soft); color: var(--warm); }
  .badge.extra { background: rgba(195,235,151,0.16); color: #d8f4ba; }
  .badge.exists { background: rgba(255,255,255,0.07); color: var(--muted); }

  .options-grid { display: flex; gap: 18px; flex-wrap: wrap; align-items: center; padding-top: 14px; margin-top: 14px; border-top: 1px solid rgba(198,236,164,0.09); }
  label.check { display: inline-flex; align-items: center; gap: 7px; font-size: 13px; color: #d6dfd3; cursor: pointer; user-select: none; }

  .slot { display: grid; grid-template-columns: 74px 1fr auto; gap: 10px; align-items: center; padding: 11px 14px; background: var(--card-2); border: 1px solid var(--border); border-radius: 13px; margin-bottom: 10px; }
  .slot-num { font-weight: 700; color: var(--accent); font-size: 13px; }
  .slot-path { font-size: 13px; color: var(--text); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .slot-path.empty { color: var(--muted); font-style: italic; }

  .progress-track { width: 100%; height: 10px; background: #111510; border-radius: 999px; overflow: hidden; border: 1px solid var(--border); margin: 12px 0; }
  .progress-fill { height: 100%; width: 0%; background: linear-gradient(90deg, #98cf67, #d0f2a7); box-shadow: 0 0 14px rgba(195,235,151,0.4); transition: width 0.25s ease; }
  .job-rows { margin-top: 12px; max-height: 240px; overflow-y: auto; border: 1px solid var(--border); border-radius: 14px; background: #111510; }
  .job-row { display: flex; justify-content: space-between; align-items: center; gap: 12px; padding: 9px 14px; border-bottom: 1px solid rgba(198,236,164,0.07); font-size: 12.5px; }
  .job-row:last-child { border-bottom: none; }
  .st-done { color: var(--accent); font-weight: 600; }
  .st-running { color: #d8f4ba; font-weight: 700; }
  .st-error { color: var(--red); font-weight: 600; }
  .st-skipped { color: var(--muted); }
  .st-pending { color: var(--muted); }
  .st-cancelled { color: var(--warm); }

  pre.logs { background: #0c0f0c; border: 1px solid var(--border); border-radius: 12px; padding: 11px 13px; font-size: 12px; color: #97a893; max-height: 170px; overflow-y: auto; margin: 10px 0 0; white-space: pre-wrap; word-break: break-word; }
  textarea { background: #121611; border: 1px solid rgba(198,236,164,0.14); color: var(--text); border-radius: 12px; padding: 10px 13px; font-size: 13px; font-family: inherit; line-height: 1.48; width: 100%; resize: vertical; outline: none; }
  textarea:focus { border-color: var(--accent); box-shadow: 0 0 0 3px rgba(195,235,151,0.12); }
  input[type="password"] { background: #121611; border: 1px solid rgba(198,236,164,0.14); color: var(--text); border-radius: 11px; padding: 9px 13px; font-size: 13px; outline: none; flex: 1; min-width: 210px; }
  .cgpt-img-grid { display: grid; grid-template-columns: repeat(6, minmax(0, 1fr)); gap: 10px; max-height: 310px; overflow-y: auto; padding: 10px; border: 1px solid var(--border); border-radius: 14px; background: #111510; margin-top: 12px; }
  @media (max-width: 1120px) { .cgpt-img-grid { grid-template-columns: repeat(4, minmax(0, 1fr)); } }
  .cgpt-ext-bar { display: flex; align-items: center; justify-content: space-between; gap: 12px; flex-wrap: wrap; padding: 12px 15px; border-radius: 14px; background: var(--card-2); border: 1px solid var(--border); margin-bottom: 14px; }
  .cgpt-ext-bar.connected { border-color: rgba(195,235,151,0.48); background: rgba(195,235,151,0.08); }
  .cgpt-steps { font-size: 12px; color: var(--muted); line-height: 1.55; margin-top: 10px; padding: 10px 13px; border-radius: 11px; background: rgba(195,235,151,0.05); border: 1px dashed rgba(195,235,151,0.22); }
  .divider-top { margin-top: 12px; padding-top: 12px; border-top: 1px solid rgba(198,236,164,0.09); }
  .empty-state { text-align: center; padding: 36px 18px; color: var(--muted); font-size: 13.5px; }

  /* v7.0 SUPERVEO COMPACT DESKTOP STUDIO THEME (MIDNIGHT NAVY + TEAL) */
  :root {
    --bg-outer: #0b0f17;
    --bg-panel: #111622;
    --card: #151c29;
    --card-2: #1a2333;
    --border: #232e42;
    --border-strong: #344463;
    --text: #f1f5f9;
    --muted: #8b9bb4;
    --accent: #14b8a6;
    --accent-hover: #2dd4bf;
    --accent-ink: #042f2e;
    --accent-soft: rgba(20, 184, 166, 0.14);
    --accent-glow: 0 6px 20px rgba(20, 184, 166, 0.28);
    --tab-orange: #f97316;
    --warm: #f59e0b;
    --warm-soft: rgba(245, 158, 11, 0.10);
    --red: #f87171;
    --red-soft: rgba(248, 113, 113, 0.12);
    --radius: 10px;
  }
  html, body { height: 100%; background: var(--bg-outer); overflow: hidden; }
  ::-webkit-scrollbar { width: 6px; height: 6px; }
  ::-webkit-scrollbar-thumb { background: rgba(148, 163, 184, 0.22); border-radius: 999px; }
  ::-webkit-scrollbar-thumb:hover { background: rgba(20, 184, 166, 0.45); }

  .sv-app { display: flex; flex-direction: column; height: 100vh; width: 100vw; background: var(--bg-outer); }
  .sv-topbar { height: 48px; flex-shrink: 0; display: flex; align-items: center; justify-content: space-between; gap: 12px; padding: 0 14px; background: #111622; border-bottom: 1px solid var(--border); user-select: none; }
  .sv-brand { display: flex; align-items: center; gap: 8px; padding-right: 10px; border-right: 1px solid var(--border); }
  .sv-logo { width: 28px; height: 28px; border-radius: 8px; background: linear-gradient(135deg, #14b8a6, #0d9488); color: #fff; display: grid; place-items: center; box-shadow: 0 0 14px rgba(20, 184, 166, 0.35); flex-shrink: 0; }
  .sv-brand-name { font-size: 13px; font-weight: 800; letter-spacing: 0.04em; color: #f8fafc; }
  .sv-tabs { display: flex; align-items: stretch; gap: 2px; height: 48px; flex: 1; overflow-x: auto; }
  .sv-tab { position: relative; display: inline-flex; align-items: center; gap: 6px; padding: 0 14px; border: none; border-radius: 0; background: transparent; color: var(--muted); font-size: 12.5px; font-weight: 600; cursor: pointer; white-space: nowrap; }
  .sv-tab:hover { color: #f1f5f9; background: rgba(255,255,255,0.03); border-color: transparent; }
  .sv-tab.active { color: #f97316; background: rgba(249,115,22,0.05); }
  .sv-tab.active::after { content: ""; position: absolute; left: 10px; right: 10px; bottom: 0; height: 2.5px; border-radius: 999px 999px 0 0; background: #f97316; }
  .sv-tag { font-size: 9px; font-weight: 800; letter-spacing: 0.04em; padding: 1.5px 5px; border-radius: 999px; text-transform: uppercase; line-height: 1.25; }
  .sv-tag.teal { background: #0d9488; color: #f0fdfa; }
  .sv-tag.vip { background: linear-gradient(135deg, #d946ef, #ec4899); color: #fff; }
  .sv-top-right { display: flex; align-items: center; gap: 8px; flex-shrink: 0; }
  .sv-env { display: inline-flex; align-items: center; gap: 6px; font-size: 11px; color: var(--muted); background: #171f2e; border: 1px solid var(--border); padding: 4px 10px; border-radius: 999px; }
  .sv-ver { font-size: 11px; font-weight: 700; color: #2dd4bf; background: rgba(20,184,166,0.12); border: 1px solid rgba(20,184,166,0.30); padding: 3px 8px; border-radius: 7px; }
  .sv-power { width: 30px; height: 30px; padding: 0; border-radius: 8px; display: grid; place-items: center; border: 1px solid var(--border); background: #171f2e; color: var(--muted); font-size: 13px; }
  .sv-power:hover { border-color: var(--red); color: var(--red); background: var(--red-soft); }

  .sv-ribbon { flex-shrink: 0; background: #0f1420; border-bottom: 1px solid var(--border); padding: 7px 14px; display: flex; flex-direction: column; gap: 6px; }
  .sv-ribbon-row { display: flex; align-items: center; justify-content: space-between; gap: 10px; flex-wrap: wrap; }
  .sv-presets { display: inline-flex; align-items: center; gap: 5px; background: #151c29; border: 1px solid var(--border); padding: 3px; border-radius: 9px; }
  .sv-presets .preset-pill { border: none; border-radius: 7px; padding: 5px 11px; font-size: 11.5px; font-weight: 600; color: #9fb0c9; background: transparent; }
  .sv-presets .preset-pill:hover { color: #fff; background: rgba(255,255,255,0.05); }
  .sv-presets .preset-pill.active-matcha { background: linear-gradient(135deg, #14b8a6, #0d9488); color: #fff; box-shadow: 0 2px 10px rgba(20,184,166,0.32); }
  .sv-presets .preset-pill.active-warm { background: linear-gradient(135deg, #f59e0b, #ea580c); color: #fff; box-shadow: 0 2px 10px rgba(245,158,11,0.32); }

  .sv-body { flex: 1; min-height: 0; display: flex; flex-direction: column; overflow: hidden; }
  .sv-split { flex: 1; min-height: 0; display: grid; grid-template-columns: 392px 1fr; overflow: hidden; }
  @media (max-width: 960px) { html, body { overflow: auto; } .sv-app { height: auto; min-height: 100vh; } .sv-split { grid-template-columns: 1fr; overflow: visible; } }
  .sv-left { display: flex; flex-direction: column; min-height: 0; background: #111622; border-right: 1px solid var(--border); }
  .sv-left-scroll { flex: 1; min-height: 0; overflow-y: auto; padding: 12px 13px 14px; display: flex; flex-direction: column; gap: 10px; }
  .sv-left-top { flex-shrink: 0; padding: 10px 13px; background: #0f1420; border-bottom: 1px solid var(--border); display: flex; flex-direction: column; gap: 8px; }
  .sv-left-footer { flex-shrink: 0; padding: 10px 13px 12px; background: #0f1420; border-top: 1px solid var(--border); display: flex; flex-direction: column; gap: 8px; }
  .sv-right { display: flex; flex-direction: column; min-height: 0; background: #0b0f17; overflow: hidden; }
  .sv-right-bar { flex-shrink: 0; min-height: 44px; padding: 7px 14px; background: #0f1420; border-bottom: 1px solid var(--border); display: flex; align-items: center; justify-content: space-between; gap: 10px; flex-wrap: wrap; }
  .sv-right-scroll { flex: 1; min-height: 0; overflow-y: auto; padding: 12px 14px 20px; }

  .sv-box { background: #161d2b; border: 1px solid var(--border); border-radius: 10px; padding: 10px 11px; }
  .sv-box-title { font-size: 11px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.06em; color: #7e90ad; margin-bottom: 7px; display: flex; align-items: center; justify-content: space-between; gap: 6px; }
  .sv-amber-tip { background: rgba(245, 158, 11, 0.07); border: 1px solid rgba(245, 158, 11, 0.34); border-radius: 9px; padding: 8px 10px; font-size: 11.5px; color: #fbbf24; line-height: 1.45; }

  input[type="text"], select, textarea { background: #0e131e; border: 1px solid #263248; color: #f1f5f9; border-radius: 8px; padding: 7px 10px; font-size: 12.5px; min-width: 0; }
  input[type="text"]:focus, select:focus, textarea:focus { border-color: #14b8a6; box-shadow: 0 0 0 2.5px rgba(20,184,166,0.18); }
  button { border-radius: 8px; border: 1px solid #2a364d; background: #182132; color: #dbe6f5; padding: 6px 11px; font-size: 12px; font-weight: 600; }
  button:hover:not(:disabled) { border-color: rgba(20,184,166,0.55); background: rgba(20,184,166,0.12); color: #2dd4bf; }
  button.small { padding: 5px 9px; font-size: 11.5px; }
  button.primary, button.sv-cta { background: linear-gradient(135deg, #14b8a6 0%, #10b981 100%); border: 1px solid #14b8a6; color: #ffffff; font-weight: 700; border-radius: 9px; padding: 10px 16px; font-size: 13px; box-shadow: 0 4px 16px rgba(16,185,129,0.28); }
  button.primary:hover:not(:disabled), button.sv-cta:hover:not(:disabled) { background: linear-gradient(135deg, #2dd4bf 0%, #14b8a6 100%); color: #042f2e; transform: translateY(-1px); }
  .sv-cta { width: 100%; display: flex; align-items: center; justify-content: center; gap: 7px; padding: 11px 16px; font-size: 13.5px; }
  button.soft-matcha { background: rgba(20,184,166,0.14); border-color: rgba(20,184,166,0.34); color: #2dd4bf; }
  button.soft-warm { background: rgba(245,158,11,0.13); border-color: rgba(245,158,11,0.36); color: #fbbf24; }
  button.danger { background: rgba(248,113,113,0.12); border-color: rgba(248,113,113,0.34); color: #fca5a5; }

  .card { background: #151c29; border: 1px solid var(--border); border-radius: 11px; padding: 14px 16px; margin-bottom: 12px; }
  .group-list { max-height: none; border: none; background: transparent; padding: 0; gap: 10px; }
  .group-visual-card { background: #141b28; border: 1px solid #232e42; border-radius: 11px; padding: 10px 12px 12px; }
  .gv-clip { background: #0e131d; border-color: #243045; border-radius: 9px; }
  .gv-cap { background: #131a27; color: #cbd5e1; }
  .gv-num { background: #14b8a6; color: #042f2e; }
  .gv-play-btn { background: rgba(11,15,23,0.86); border-color: rgba(20,184,166,0.45); color: #2dd4bf; }
  .gv-play-btn:hover, .gv-play-btn.playing { background: #14b8a6; color: #042f2e; }
  .view-toggle { background: #161e2e; border-color: var(--border); border-radius: 8px; }
  .view-toggle button { border-radius: 6px; padding: 4px 9px; }
  .view-toggle button.active { background: #2563eb; color: #fff; }
  .progress-track { background: #0d121c; border-color: var(--border); height: 8px; }
  .progress-fill { background: linear-gradient(90deg, #14b8a6, #34d399); box-shadow: 0 0 12px rgba(20,184,166,0.4); }
  .job-rows { background: #101622; border-color: var(--border); border-radius: 10px; }
  .job-row { border-bottom-color: rgba(148,163,184,0.08); }
  pre.logs { background: #0a0e16; border-color: var(--border); color: #94a3b8; border-radius: 9px; }
  .preview-dock, .hold-dock { background: rgba(17,22,34,0.97); border-color: rgba(20,184,166,0.48); }
  .cgpt-left-grid { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 7px; max-height: 220px; overflow-y: auto; padding: 7px; border: 1px solid var(--border); border-radius: 9px; background: #0d121c; margin-top: 8px; }
  .cgpt-right-gallery { display: grid; grid-template-columns: repeat(auto-fill, minmax(175px, 1fr)); gap: 12px; margin-top: 12px; }
  .cgpt-ext-bar { padding: 9px 11px; border-radius: 9px; background: rgba(245,158,11,0.08); border: 1px solid rgba(245,158,11,0.35); margin-bottom: 0; }
  .cgpt-ext-bar.connected { background: rgba(20,184,166,0.10); border-color: rgba(20,184,166,0.45); }
  .sv-scroll-tab { flex: 1; min-height: 0; overflow-y: auto; padding: 14px 18px 28px; max-width: 1360px; width: 100%; margin: 0 auto; }

  /* v7.3 FLUID RESPONSIVE + COMPACT MINI-WINDOW MODE (NEVER CLIPS INFO!) */
  .sv-app, .sv-body, .sv-split, .sv-left, .sv-right, .sv-left-scroll, .sv-right-scroll, .sv-box, .sv-box-title, .sv-ribbon, .sv-ribbon-row, .sv-right-bar, .row { min-width: 0; max-width: 100%; }
  input[type="text"], input[type="password"], select, textarea { min-width: 0 !important; max-width: 100%; }
  .sv-split { grid-template-columns: clamp(285px, 34vw, 392px) minmax(0, 1fr); }
  .sv-topbar { height: auto; min-height: 44px; flex-wrap: wrap; padding: 4px 12px; row-gap: 4px; }
  .sv-tabs { height: auto; min-height: 36px; flex-wrap: wrap; }
  .sv-tab { padding: 8px 12px; }
  .sv-mini-btn { border: 1px solid var(--border); background: #171f2e; color: #cbd5e1; border-radius: 7px; padding: 4px 8px; font-size: 11px; font-weight: 600; white-space: nowrap; }
  .sv-mini-btn.active { background: rgba(20,184,166,0.18); border-color: rgba(20,184,166,0.55); color: #2dd4bf; }
  .sv-mini-btn.has-update { background: linear-gradient(135deg, rgba(16,185,129,0.28), rgba(20,184,166,0.22)); border-color: rgba(52,211,153,0.8); color: #6ee7b7; box-shadow: 0 0 12px rgba(16,185,129,0.3); }
  .upd-overlay { position: fixed; inset: 0; background: rgba(6,10,18,0.72); backdrop-filter: blur(5px); z-index: 9999; display: flex; align-items: center; justify-content: center; padding: 16px; }
  .upd-overlay.hidden { display: none !important; }
  .upd-card { width: min(460px, 94vw); background: #111827; border: 1px solid rgba(52,211,153,0.38); border-radius: 14px; padding: 18px 20px; color: #e2e8f0; box-shadow: 0 20px 50px rgba(0,0,0,0.55); }
  .upd-title { font-size: 16px; font-weight: 800; color: #f8fafc; display: flex; align-items: center; justify-content: space-between; margin-bottom: 10px; }
  .upd-notes { background: #0b1120; border: 1px solid var(--border); border-radius: 10px; padding: 10px 12px; font-size: 12.5px; line-height: 1.5; color: #cbd5e1; white-space: pre-wrap; max-height: 180px; overflow: auto; margin: 10px 0; }
  .upd-status { font-size: 13.5px; color: #94a3b8; margin-top: 8px; min-height: 18px; }
  .upd-actions { display: flex; gap: 8px; justify-content: flex-end; margin-top: 14px; flex-wrap: wrap; }

  /* v9.7: Larger, crisper readable typography + Red-when-running CTA + Error Solution box */
  body { font-size: 14.5px; }
  .sv-tab { font-size: 13.5px; }
  .sv-box-title { font-size: 13.5px; }
  .sv-mini-btn { font-size: 12.5px; padding: 5px 10px; }
  button.small { font-size: 13px; padding: 6px 11px; }
  input[type="text"], select, textarea { font-size: 13.5px; }
  label.check { font-size: 13.5px !important; }
  .pill { font-size: 12.5px !important; }
  .sv-cta { font-size: 15px; padding: 12px 16px; }
  .sv-cta-inline { font-size: 13.5px; padding: 7px 15px; }
  .sv-cta.btn-running-red, .sv-cta-inline.btn-running-red { background: linear-gradient(135deg, #ef4444 0%, #dc2626 100%) !important; border-color: #f87171 !important; color: #ffffff !important; box-shadow: 0 0 18px rgba(239,68,68,0.5) !important; opacity: 1 !important; }
  .sv-qtable th { font-size: 12.5px; }
  .sv-qtable td { font-size: 13.5px; }
  .qt-fname { font-size: 13.5px; }
  .qt-sub { font-size: 12px; }
  .qt-prompt { font-size: 14px; line-height: 1.5; }
  #telePrompt, #cgptPrompt { font-size: 14.5px; line-height: 1.55; }
  .qt-status-pill { font-size: 12.5px; padding: 5px 10px; }
  .sv-log-dock, pre.logs { font-size: 12.5px; line-height: 1.5; }
  .group-name { font-size: 15px !important; }
  .gv-cap { font-size: 12px; }
  .err-fix-tip { margin-top: 6px; padding: 6px 9px; border-radius: 8px; background: rgba(245,158,11,0.14); border: 1px solid rgba(251,191,36,0.42); color: #fde68a; font-size: 12px; line-height: 1.45; font-weight: 600; text-align: left; white-space: normal; }
  .err-fix-tip b { color: #fbbf24; }

  /* v9.8: Balanced Windows/Laptop Studio Layout — Topbar ALWAYS 1 line + Spacious Table like Mac */
  .sv-topbar { height: 46px !important; min-height: 46px !important; flex-wrap: nowrap !important; padding: 0 10px !important; gap: 6px !important; overflow-x: auto; overflow-y: hidden; }
  .sv-tabs { height: 46px !important; min-height: 46px !important; flex-wrap: nowrap !important; overflow-x: auto; overflow-y: hidden; flex: 1 1 auto; }
  .sv-tab { padding: 0 11px !important; font-size: 13px !important; white-space: nowrap; flex-shrink: 0; }
  .sv-top-right { gap: 5px !important; flex-shrink: 0; }
  .sv-env { max-width: 215px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; padding: 3px 8px !important; font-size: 11.5px !important; }
  @media (max-width: 1280px) {
    .sv-brand-name { display: none; }
    .sv-brand { padding-right: 6px; }
    .sv-tab { padding: 0 9px !important; font-size: 12.5px !important; }
    .sv-env { max-width: 165px; }
    .sv-mini-btn { padding: 4px 7px !important; font-size: 11.5px !important; }
  }
  .sv-studio { padding: 6px 12px 7px !important; gap: 6px !important; }
  .sv-studio-top { padding: 7px 10px !important; gap: 5px !important; }
  .sv-studio-head { gap: 5px !important; }
  .sv-studio-controls { gap: 5px !important; }
  .sv-studio-controls select, .sv-studio-controls input[type="text"] { padding: 4px 7px !important; font-size: 12.5px !important; height: 30px !important; }
  .sv-studio-prompt-row textarea { min-height: 76px !important; height: 80px; padding: 7px 10px !important; font-size: 13.5px !important; line-height: 1.46 !important; }
  .sv-studio-prompt-row textarea.expanded { min-height: 200px !important; height: 210px !important; }
  .sv-table-card { flex: 1 1 320px !important; min-height: 290px !important; }
  .sv-log-dock { height: 56px !important; padding: 5px 10px !important; font-size: 12px !important; }
  .sv-studio.studio-collapsed .sv-prompt-mode-bar,
  .sv-studio.studio-collapsed .sv-batch-strip,
  .sv-studio.studio-collapsed .sv-studio-prompt-row { display: none !important; }
  .sv-studio.studio-collapsed .sv-studio-top { padding: 6px 10px !important; gap: 4px !important; }
  @media (max-height: 820px) {
    .sv-studio { overflow-y: auto !important; padding: 5px 10px 6px !important; gap: 5px !important; }
    .sv-studio-top { padding: 6px 9px !important; gap: 4px !important; }
    .sv-studio-prompt-row textarea { min-height: 58px !important; height: 62px !important; font-size: 13px !important; }
    .sv-table-card { min-height: 340px !important; flex: 1 0 340px !important; }
    .sv-log-dock { height: 46px !important; }
  }
  .group-visual-grid { grid-template-columns: repeat(auto-fill, minmax(128px, 1fr)); }
  .cgpt-right-gallery { grid-template-columns: repeat(auto-fill, minmax(145px, 1fr)); }
  .job-row { flex-wrap: wrap; word-break: break-word; }

  body.sv-compact .sv-topbar { padding: 3px 8px; min-height: 38px; gap: 6px; }
  body.sv-compact .sv-brand-name { display: none; }
  body.sv-compact .sv-tab { padding: 6px 9px; font-size: 11.5px; }
  body.sv-compact .sv-env { padding: 2px 7px; font-size: 10.5px; }
  body.sv-compact .sv-ribbon { padding: 5px 9px; gap: 4px; }
  body.sv-compact .sv-presets .preset-pill { padding: 3px 8px; font-size: 11px; }
  body.sv-compact #presetHint { display: none; }
  body.sv-compact .sv-split { grid-template-columns: clamp(245px, 37vw, 330px) minmax(0, 1fr); }
  body.sv-compact .sv-left-top { padding: 7px 9px; }
  body.sv-compact .sv-left-scroll { padding: 8px 9px; gap: 7px; }
  body.sv-compact .sv-right-bar { padding: 5px 9px; min-height: 36px; gap: 6px; }
  body.sv-compact .sv-right-scroll { padding: 8px 10px 14px; }
  body.sv-compact .sv-box { padding: 7px 8px; }
  body.sv-compact .sv-box-title { font-size: 10.5px; margin-bottom: 5px; }
  body.sv-compact .sv-cta { padding: 8px 10px; font-size: 12px; }
  body.sv-compact input[type="text"], body.sv-compact select, body.sv-compact textarea { padding: 5px 8px; font-size: 11.5px; }
  body.sv-compact textarea#cgptPrompt { max-height: 92px; }
  body.sv-compact button.small { padding: 4px 7px; font-size: 11px; }
  body.sv-compact .cgpt-right-gallery { grid-template-columns: repeat(auto-fill, minmax(112px, 1fr)); gap: 8px; }
  body.sv-compact .group-visual-grid { grid-template-columns: repeat(auto-fill, minmax(98px, 1fr)); gap: 7px; }
  body.sv-compact .sv-amber-tip { padding: 6px 8px; font-size: 11px; }

  @media (max-width: 820px) {
    html, body { overflow-y: auto; overflow-x: hidden; height: auto; }
    .sv-app { height: auto; min-height: 100vh; width: 100%; }
    .sv-body { overflow: visible; }
    .sv-split, body.sv-compact .sv-split { grid-template-columns: 1fr; overflow: visible; height: auto; }
    .sv-left { border-right: none; border-bottom: 1px solid var(--border); }
    .sv-left-scroll, .sv-right-scroll { overflow: visible; max-height: none; }
    .sv-right { overflow: visible; }
    .sv-env { max-width: 170px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
    #presetHint { display: none; }
    .cgpt-right-gallery { grid-template-columns: repeat(auto-fill, minmax(120px, 1fr)); gap: 8px; }
    .group-visual-grid { grid-template-columns: repeat(auto-fill, minmax(102px, 1fr)); gap: 7px; }
    .group-item { grid-template-columns: 22px 1fr; gap: 6px; }
    .cgpt-left-grid { grid-template-columns: repeat(auto-fill, minmax(72px, 1fr)); max-height: 170px; }
  }
  @media (max-width: 560px) {
    .sv-brand { border-right: none; padding-right: 0; }
    .sv-brand-name, .sv-tag { display: none; }
    .sv-topbar { padding: 4px 8px; gap: 6px; }
    .sv-tab { padding: 6px 9px; font-size: 12px; }
    .sv-ribbon { padding: 6px 8px; }
    .sv-left-top, .sv-left-scroll, .sv-right-bar, .sv-right-scroll { padding-left: 8px; padding-right: 8px; }
    .sv-presets { width: 100%; justify-content: space-between; }
    .sv-presets .preset-pill { flex: 1; text-align: center; padding: 4px 6px; font-size: 11px; }
    .cgpt-right-gallery { grid-template-columns: repeat(2, minmax(0, 1fr)); }
    .group-visual-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  }
  @media (max-height: 680px) {
    .sv-left-top { padding: 7px 10px; }
    .sv-left-scroll { padding: 8px 10px; gap: 7px; }
    .sv-box { padding: 8px 9px; }
    .sv-cta { padding: 8px 12px; font-size: 12.5px; }
    .sv-ribbon { padding: 5px 10px; gap: 4px; }
  }
  /* ===== v8.3 UNIFIED TABLE STUDIO (ChatGPT AI + Grok Telegram) ===== */
  .sv-studio { display: flex; flex-direction: column; height: 100%; min-height: 0; overflow: hidden; padding: 9px 14px 10px; gap: 8px; }
  .sv-studio.hidden { display: none !important; }
  .sv-studio-top { flex-shrink: 0; display: flex; flex-direction: column; gap: 7px; padding: 9px 12px; border-radius: 12px; background: linear-gradient(180deg, rgba(17,24,39,0.92), rgba(11,16,28,0.94)); border: 1px solid rgba(148,163,184,0.16); }
  .sv-studio-head { display: flex; align-items: center; justify-content: space-between; gap: 8px; flex-wrap: wrap; }
  .sv-studio-conn { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; padding: 4px 8px; border-radius: 9px; background: rgba(245,158,11,0.08); border: 1px solid rgba(245,158,11,0.34); }
  .sv-studio-conn.connected { background: rgba(20,184,166,0.10); border-color: rgba(20,184,166,0.48); }
  .sv-studio-controls { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; }
  .sv-studio-controls select, .sv-studio-controls input[type="text"] { padding: 5px 8px; font-size: 11.5px; height: 30px; }
  .sv-cta-inline { padding: 6px 14px; border-radius: 9px; border: none; background: linear-gradient(135deg, #10b981, #14b8a6); color: #042f2e; font-weight: 800; font-size: 12.5px; cursor: pointer; white-space: nowrap; box-shadow: 0 4px 14px rgba(16,185,129,0.28); transition: transform .12s ease, filter .12s ease; }
  .sv-cta-inline:hover { filter: brightness(1.08); transform: translateY(-1px); }
  .sv-studio-prompt-row { display: grid; grid-template-columns: minmax(0, 1.85fr) minmax(250px, 1fr); gap: 10px; align-items: stretch; }
  .sv-studio-prompt-row textarea { min-height: 112px; max-height: 280px; resize: vertical; font-size: 13.5px; line-height: 1.52; padding: 9px 12px; color: #f8fafc; }
  .sv-studio-prompt-row textarea.expanded { min-height: 215px; }
  .sv-prompt-mode-bar { display: flex; align-items: center; justify-content: space-between; gap: 6px; flex-wrap: wrap; }
  .sv-pmode-pills { display: inline-flex; align-items: center; gap: 4px; padding: 3px; border-radius: 9px; background: rgba(15,23,42,0.85); border: 1px solid rgba(148,163,184,0.2); flex-wrap: wrap; }
  .sv-pmode-btn { border: 1px solid transparent; background: transparent; color: #94a3b8; font-size: 11.5px; font-weight: 700; padding: 4px 10px; border-radius: 7px; cursor: pointer; transition: all .14s ease; white-space: nowrap; }
  .sv-pmode-btn:hover { color: #e2e8f0; background: rgba(51,65,85,0.45); }
  .sv-pmode-btn.active { background: linear-gradient(135deg, rgba(16,185,129,0.24), rgba(20,184,166,0.22)); color: #6ee7b7; border-color: rgba(45,212,191,0.55); box-shadow: 0 2px 10px rgba(20,184,166,0.18); }
  .sv-batch-strip { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; padding: 6px 9px; border-radius: 9px; background: rgba(99,102,241,0.09); border: 1px solid rgba(129,140,248,0.32); }
  .sv-batch-strip.hidden { display: none !important; }
  .sv-batch-pill { display: inline-flex; align-items: center; gap: 5px; padding: 3px 9px; border-radius: 999px; font-size: 11.5px; font-weight: 700; cursor: pointer; border: 1px solid rgba(148,163,184,0.32); background: rgba(15,23,42,0.75); color: #cbd5e1; }
  .sv-batch-pill.active { border-color: rgba(45,212,191,0.75); background: rgba(20,184,166,0.22); color: #99f6e4; }
  .qt-batch-tag { display: inline-block; margin-top: 3px; padding: 1px 6px; border-radius: 5px; font-size: 10px; font-weight: 800; }
  .qt-batch-1 { background: rgba(20,184,166,0.20); color: #5eead4; border: 1px solid rgba(20,184,166,0.45); }
  .qt-batch-2 { background: rgba(99,102,241,0.22); color: #a5b4fc; border: 1px solid rgba(129,140,248,0.48); }
  .qt-batch-3 { background: rgba(245,158,11,0.20); color: #fcd34d; border: 1px solid rgba(245,158,11,0.48); }
  .qt-batch-4 { background: rgba(236,72,153,0.20); color: #f9a8d4; border: 1px solid rgba(244,114,182,0.48); }
  .qt-batch-0 { background: rgba(148,163,184,0.16); color: #cbd5e1; border: 1px solid rgba(148,163,184,0.32); }
  .sv-studio.mode-per-image textarea.qt-prompt { border-color: rgba(45,212,191,0.45); background: rgba(15,23,42,0.90); }
  .sv-studio-prompt-side { display: flex; flex-direction: column; justify-content: space-between; gap: 5px; }
  .sv-action-bar { flex-shrink: 0; display: flex; align-items: center; justify-content: space-between; gap: 6px; flex-wrap: wrap; }
  .sv-action-left, .sv-action-right { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; }
  .sv-btn-add { background: linear-gradient(135deg, #7c3aed, #6366f1) !important; color: #fff !important; border: 1px solid rgba(167,139,250,0.5) !important; font-weight: 700 !important; }
  .sv-btn-apply { background: linear-gradient(135deg, #0d9488, #10b981) !important; color: #ecfdf5 !important; border: 1px solid rgba(52,211,153,0.45) !important; font-weight: 700 !important; }
  .sv-btn-clean { background: rgba(16,185,129,0.16) !important; color: #6ee7b7 !important; border: 1px solid rgba(16,185,129,0.45) !important; font-weight: 600 !important; }
  .sv-btn-warn { background: rgba(245,158,11,0.18) !important; color: #fcd34d !important; border: 1px solid rgba(245,158,11,0.5) !important; font-weight: 700 !important; }
  .sv-table-card { flex: 1; min-height: 140px; display: flex; flex-direction: column; border-radius: 12px; border: 1px solid rgba(99,102,241,0.28); background: rgba(9,13,24,0.92); overflow: hidden; }
  .sv-table-scroll { flex: 1; overflow: auto; min-height: 0; }
  table.sv-qtable { width: 100%; border-collapse: collapse; min-width: 760px; }
  table.sv-qtable thead th { position: sticky; top: 0; z-index: 4; background: linear-gradient(180deg, #1b2238, #141a2d); color: #e2e8f0; font-size: 11.5px; font-weight: 700; text-align: left; padding: 8px 9px; border-bottom: 1px solid rgba(129,140,248,0.32); white-space: nowrap; }
  table.sv-qtable tbody td { padding: 7px 9px; border-bottom: 1px solid rgba(148,163,184,0.10); vertical-align: middle; font-size: 12px; }
  table.sv-qtable tbody tr { transition: background .12s ease; }
  table.sv-qtable tbody tr:hover { background: rgba(30,41,59,0.45); }
  table.sv-qtable tbody tr.row-running { background: rgba(20,184,166,0.09); }
  table.sv-qtable tbody tr.row-error { background: rgba(239,68,68,0.08); }
  .qt-idx { font-weight: 700; color: #94a3b8; text-align: center; font-size: 11.5px; }
  .qt-thumb { width: 50px; height: 68px; object-fit: cover; border-radius: 7px; border: 1px solid rgba(148,163,184,0.24); background: #0b1020; cursor: zoom-in; display: block; }
  .qt-fname { font-weight: 600; color: #e2e8f0; font-size: 11.5px; max-width: 150px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .qt-sub { font-size: 10.5px; color: var(--muted); max-width: 150px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; margin-top: 2px; }
  .qt-prompt { width: 100%; min-height: 76px; max-height: 170px; padding: 7px 10px; border-radius: 7px; border: 1px solid rgba(148,163,184,0.22); background: rgba(15,23,42,0.76); color: #f1f5f9; font-size: 12.5px; line-height: 1.46; resize: vertical; }
  .qt-prompt:focus { outline: none; border-color: var(--accent); background: rgba(15,23,42,0.95); }
  .qt-status-pill { display: inline-flex; align-items: center; gap: 5px; padding: 4px 9px; border-radius: 999px; font-size: 11px; font-weight: 700; line-height: 1.35; max-width: 195px; word-break: break-word; }
  .qt-status-pill.st-pending { background: rgba(148,163,184,0.14); color: #cbd5e1; border: 1px solid rgba(148,163,184,0.25); }
  .qt-status-pill.st-running { background: rgba(20,184,166,0.18); color: #5eead4; border: 1px solid rgba(20,184,166,0.5); }
  .qt-status-pill.st-done { background: rgba(16,185,129,0.18); color: #6ee7b7; border: 1px solid rgba(16,185,129,0.48); }
  .qt-status-pill.st-skipped { background: rgba(56,189,248,0.14); color: #7dd3fc; border: 1px solid rgba(56,189,248,0.35); }
  .qt-status-pill.st-error { background: rgba(239,68,68,0.16); color: #fca5a5; border: 1px solid rgba(239,68,68,0.48); }
  .qt-status-pill.st-cancelled { background: rgba(148,163,184,0.12); color: #94a3b8; border: 1px solid rgba(148,163,184,0.2); }
  .qt-out-wrap { display: flex; align-items: center; gap: 7px; }
  .qt-out-thumb-box { position: relative; width: 48px; height: 66px; flex-shrink: 0; }
  .qt-out-thumb-box img { width: 48px; height: 66px; object-fit: cover; border-radius: 7px; border: 1px solid rgba(16,185,129,0.48); cursor: zoom-in; display: block; }
  .qt-play-mini { position: absolute; right: 3px; bottom: 3px; width: 22px; height: 22px; border-radius: 999px; border: 1px solid rgba(255,255,255,0.35); background: rgba(15,23,42,0.82); color: #fff; font-size: 11px; cursor: pointer; display: flex; align-items: center; justify-content: center; padding: 0; }
  .qt-act-btns { display: flex; align-items: center; justify-content: center; gap: 5px; }
  .qt-act-btn { padding: 4px 7px; border-radius: 7px; border: 1px solid rgba(148,163,184,0.26); background: rgba(30,41,59,0.75); color: #e2e8f0; font-size: 12px; cursor: pointer; line-height: 1; }
  .qt-act-btn:hover { background: rgba(51,65,85,0.95); }
  .qt-act-btn.retry { border-color: rgba(245,158,11,0.48); color: #fcd34d; background: rgba(245,158,11,0.14); }
  .qt-act-btn.del { border-color: rgba(239,68,68,0.4); color: #fca5a5; background: rgba(239,68,68,0.12); }
  .sv-log-dock { flex-shrink: 0; height: 86px; border-radius: 10px; border: 1px solid rgba(148,163,184,0.16); background: rgba(6,10,19,0.94); padding: 7px 11px; overflow-y: auto; font-family: ui-monospace, Consolas, monospace; font-size: 11.5px; line-height: 1.45; color: #94a3b8; white-space: pre-wrap; margin: 0; }
  .img-lightbox { position: fixed; inset: 0; z-index: 9999; background: rgba(3,7,18,0.88); backdrop-filter: blur(6px); display: flex; flex-direction: column; align-items: center; justify-content: center; padding: 20px; gap: 10px; }
  .img-lightbox.hidden { display: none !important; }
  .img-lightbox img { max-width: 90vw; max-height: 82vh; border-radius: 12px; box-shadow: 0 20px 60px rgba(0,0,0,0.65); border: 1px solid rgba(148,163,184,0.25); }
  .img-lightbox-cap { color: #e2e8f0; font-size: 13px; font-weight: 600; display: flex; align-items: center; gap: 10px; }
  body.sv-compact .sv-studio { padding: 6px 8px; gap: 6px; }
  body.sv-compact .sv-studio-top { padding: 6px 8px; gap: 5px; }
  body.sv-compact .sv-studio-prompt-row { grid-template-columns: 1fr; gap: 5px; }
  body.sv-compact .qt-thumb, body.sv-compact .qt-out-thumb-box, body.sv-compact .qt-out-thumb-box img { width: 40px; height: 54px; }
  body.sv-compact .sv-log-dock { height: 60px; font-size: 10.5px; }
  @media (max-width: 900px) { .sv-studio { height: auto; overflow: visible; } .sv-studio-prompt-row { grid-template-columns: 1fr; } .sv-table-card { min-height: 300px; } }
  .alert-popover { position: fixed; top: 46px; right: 92px; z-index: 9500; width: 310px; padding: 12px 13px; border-radius: 12px; background: rgba(13, 19, 34, 0.98); border: 1px solid rgba(45, 212, 191, 0.45); box-shadow: 0 18px 46px rgba(0, 0, 0, 0.65); display: flex; flex-direction: column; gap: 8px; }
  .alert-popover.hidden { display: none !important; }
  .alert-popover-title { font-size: 12.5px; font-weight: 800; color: #5eead4; display: flex; align-items: center; justify-content: space-between; }
</style>
</head>
<body>
<div class="sv-app">
  <header class="sv-topbar">
    <div class="sv-brand">
      <div class="sv-logo" aria-hidden="true">
        <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round">
          <rect x="3" y="5" width="18" height="14" rx="3"></rect>
          <path d="M10 9.5l5 2.5-5 2.5v-5z" fill="currentColor" stroke="none"></path>
        </svg>
      </div>
      <span class="sv-brand-name">GhepClip</span>
    </div>
    <nav class="sv-tabs">
      <button id="tabBatchBtn" class="sv-tab active" onclick="switchTab('batch')"><span>🎬 Ghép Clip</span><span class="sv-tag teal">AUTO</span></button>
      <button id="tabCgptBtn" class="sv-tab" onclick="switchTab('cgpt')"><span>✨ ChatGPT</span><span class="sv-tag vip">PLUS</span></button>
      <button id="tabFlowBtn" class="sv-tab" onclick="switchTab('flow')"><span>🌊 Flow</span><span class="sv-tag teal">1K</span></button>
      <button id="tabTeleBtn" class="sv-tab" onclick="switchTab('tele')"><span>⚡ Video Grok</span><span class="sv-tag blue">TELE</span></button>
    </nav>
    <div class="sv-top-right">
      <div class="sv-env"><span class="dot"></span><span id="envPill">Đang kiểm tra FFmpeg...</span></div>
      <span class="sv-ver" id="diskFreeBadge" title="Dung lượng ổ cứng còn trống (dưới 3 GB sẽ cảnh báo vàng)" style="color:#6ee7b7;">💾 --</span>
      <button id="chimeBtn" class="sv-mini-btn active" onclick="toggleAlertPopover(event)" title="Chọn kiểu báo khi làm xong: Giọng nói 'Xong rồi ní ơi!', chuông, hoặc file voice riêng">🗣️ Xong rồi ní ơi!</button>
      <button id="miniModeBtn" class="sv-mini-btn" onclick="toggleMiniMode()" title="Bật/tắt chế độ thu gọn hiển thị đủ thông tin khi cửa sổ nhỏ">🗕 Gọn</button>
      <button id="updateBtn" class="sv-mini-btn" onclick="openUpdateModal()" title="Kiểm tra & cập nhật bản mới 1 bấm trong 3 giây (không cần tải ZIP)">🔄 Cập nhật</button>
      <span class="sv-ver" id="appVerBadge">v10.00</span>
      <button class="sv-power" onclick="shutdownServer()" title="Tắt hẳn tool">⏻</button>
    </div>
  </header>

  <div id="updateModal" class="upd-overlay hidden" onclick="if(event.target===this)closeUpdateModal()">
    <div class="upd-card">
      <div class="upd-title">
        <span>🔄 Cập nhật GhepClip (1 bấm)</span>
        <button class="sv-mini-btn" onclick="closeUpdateModal()">✕</button>
      </div>
      <div id="updSummary" style="font-size:13px; color:#cbd5e1;">Đang kiểm tra phiên bản mới...</div>
      <div id="updNotes" class="upd-notes hidden"></div>
      <div id="updStatus" class="upd-status"></div>
      <div class="upd-actions">
        <button class="sv-mini-btn" id="updRecheckBtn" onclick="refreshUpdateStatus()">🔍 Kiểm tra lại</button>
        <button class="sv-mini-btn" id="updForceBtn" onclick="runOneClickUpdate(true)" style="display:none;">↻ Tải lại bản mới nhất</button>
        <button class="btn-primary" id="updApplyBtn" onclick="runOneClickUpdate(false)" style="display:none; padding:7px 14px; border-radius:8px; font-weight:700;">🚀 Cập nhật ngay (3 giây)</button>
      </div>
    </div>
  </div>

  <div id="ffmpegWarn" class="banner err hidden" style="margin:8px 14px 0;">
    Chưa tìm thấy <b>FFmpeg</b>. Hãy dùng bản <b>GhepClip Windows trọn gói</b> hoặc chạy <code>Cai_Dat_Lan_Dau.bat</code>.
  </div>

  <!-- COMPACT SHARED PRESET + MEDIA RIBBON -->
  <div id="sharedMediaCard" class="sv-ribbon">
    <div class="sv-ribbon-row">
      <div class="row" style="gap:8px;">
        <div class="sv-presets">
          <button id="presetFashionBtn" class="preset-pill" onclick="applyPreset('fashion')">👗 Thời trang (3 clip)</button>
          <button id="presetPantsBtn" class="preset-pill" onclick="applyPreset('pants')">👖 Quần (2 clip)</button>
          <button id="presetFoodBtn" class="preset-pill" onclick="applyPreset('food')">🍜 Đồ ăn (1.4x)</button>
        </div>
        <span id="presetHint" style="font-size:11.5px; color:var(--muted); max-width:340px; white-space:nowrap; overflow:hidden; text-overflow:ellipsis;">Tự căn tốc độ, nhạc nền và chạy ngầm mượt mà trên Windows.</span>
        <span id="heroCounter" class="hidden"></span>
        <span id="heroKicker" class="hidden"></span>
      </div>
      <div class="row" style="gap:8px;">
        <label style="font-size:11.5px; color:var(--muted); font-weight:600;">⚡ Tốc độ:</label>
        <select id="clipSpeed" onchange="saveSpeedOpts()" style="padding:4px 8px; font-size:11.5px;">
          <option value="1" selected>1x (Chuẩn)</option>
          <option value="1.3">1.3x</option>
          <option value="1.4">1.4x (Đồ ăn)</option>
          <option value="1.5">1.5x</option>
          <option value="2">2x</option>
          <option value="3">3x</option>
        </select>
        <label class="check" style="font-size:11.5px;"><input id="muteOrig" type="checkbox" onchange="saveSpeedOpts()" /> Tắt tiếng gốc</label>
        <label class="check" style="font-size:11.5px; color:var(--accent); font-weight:600;" title="Tự phát hiện và cắt bỏ đoạn im lặng hoặc âm thừa bị cắt cụt (n..., ừm..., ch...) sau câu nói cuối mỗi clip Grok"><input id="trimTail" type="checkbox" checked onchange="saveSpeedOpts()" /> ✂️ Cắt dư cuối clip</label>
        <div id="foodHookRow" class="row hidden" style="gap:6px;">
          <label class="check" style="font-size:11.5px; color:var(--warm); font-weight:700;"><input id="bestHookFirst" type="checkbox" onchange="saveSpeedOpts()" /> 🔥 Hook #1 lên đầu</label>
        </div>
      </div>
    </div>
    <div id="musicControlsWrap" class="sv-ribbon-row">
      <div class="row" style="gap:6px; flex:1; min-width:260px;">
        <span style="font-size:11.5px; color:var(--muted); font-weight:600; white-space:nowrap;">🎵 Nhạc nền:</span>
        <input id="musicPath" type="text" placeholder="Chọn file nhạc (.mp3/.m4a/.wav) hoặc thư mục nhạc" style="padding:5px 9px; font-size:11.5px; max-width:360px;" />
        <button class="small soft-matcha" onclick="previewMusicTrack()">🔊 Nghe</button>
        <button class="small" onclick="useDefaultMusic()">Mặc định</button>
        <button class="small" onclick="browseMusicFile()">Đổi bài</button>
        <button class="small" onclick="browseMusicFolder()">Thư mục</button>
        <button class="small" onclick="clearMusic()">Tắt</button>
      </div>
      <div id="musicVolWrap" class="row" style="gap:7px;">
        <span style="font-size:11.5px; color:var(--muted);">Âm lượng:</span>
        <input id="musicVol" type="range" min="1" max="100" value="5" oninput="updateMusicVolLabel()" style="width:105px; accent-color:var(--accent);" />
        <span id="musicVolLabel" class="pill" style="font-size:11px; padding:2px 8px; min-width:118px; text-align:center;">5% (rất nhỏ)</span>
      </div>
    </div>
    <div id="foodSilentBanner" class="sv-amber-tip hidden" style="padding:5px 10px;">
      🔇 <b>Chế độ Đồ ăn đang tắt toàn bộ âm thanh</b> (bỏ tiếng gốc & nhạc nền) để bạn tự thêm âm thanh sau.
    </div>
  </div>

  <main class="sv-body">
    <!-- TAB 1: BATCH (SUPERVEO 2-COLUMN SPLIT) -->
    <div id="tabBatch" class="sv-split">
      <aside class="sv-left">
        <div class="sv-left-top">
          <button id="startBatchBtn" class="sv-cta" onclick="startBatchMerge()" disabled>▶ Bắt đầu ghép hàng loạt</button>
        </div>
        <div class="sv-left-scroll">
          <div class="sv-box">
            <div class="sv-box-title"><span>📁 Nguồn & Nơi lưu</span></div>
            <div style="display:flex; flex-direction:column; gap:7px;">
              <div class="row" style="gap:6px; flex-wrap:nowrap;">
                <input id="srcFolder" type="text" placeholder="Chọn thư mục chứa clip..." style="flex:1;" />
                <button id="scanBtn" class="small" onclick="scanSrcFolder()" title="Quét lại">↻</button>
              </div>
              <div class="row" style="gap:6px; flex-wrap:nowrap;">
                <button class="small soft-matcha" style="flex:1;" onclick="browseSrcFolder()" title="Chọn cả thư mục clip">📂 Chọn thư mục</button>
                <button class="small soft-warm" style="flex:1;" onclick="addSingleClips()" title="Chọn lẻ từng clip (giữ Ctrl để chọn nhiều) — bấm tiếp để thêm dần">🎞️ Chọn từng clip</button>
              </div>
              <div class="row" style="gap:6px; flex-wrap:nowrap;">
                <input id="outFolder" type="text" placeholder="Lưu: <thư mục clip>\output_merged" style="flex:1;" />
                <button class="small" onclick="browseOutFolder()">💾 Lưu</button>
              </div>
            </div>
          </div>

          <div class="sv-box">
            <div class="sv-box-title"><span>🧠 Cách gom bộ</span></div>
            <div style="display:flex; flex-direction:column; gap:7px;">
              <div class="row" style="gap:6px; align-items:center;">
                <span style="font-size:13px; color:#5eead4; font-weight:700; white-space:nowrap;">🎬 Ghép:</span>
                <select id="clipCountSelect" onchange="onClipCountChange()" style="flex:1; font-weight:700;" title="Chọn số clip muốn gom thành 1 bộ video (2 clip hoặc 3 clip)">
                  <option value="3" selected>3 clip / bộ</option>
                  <option value="2">2 clip / bộ</option>
                </select>
              </div>
              <select id="groupBy" onchange="onGroupByChange()" style="width:100%;">
                <option value="name">Theo tên file ((1)(2)(3), _lan2...)</option>
                <option value="food_name">🍜 Tên theo món ăn (VD: kho quẹt, kombucha...)</option>
                <option value="food">🍜 Tự gom theo Món ăn (nền kệ + chi tiết)</option>
                <option value="visual">🎨 Phân tích điểm ảnh & màu sắc (bất chấp tên)</option>
              </select>
              <div id="foodKeywordsWrap" class="row hidden" style="gap:5px; flex-wrap:nowrap;">
                <input id="foodKeywords" type="text" placeholder="Từ khóa món thêm (tùy chọn): kho quẹt, kombucha..." style="flex:1; font-size:11.5px; padding:5px 8px;" onchange="saveFoodKeywordsAndScan()" />
                <button class="small soft-warm" style="padding:5px 9px;" onclick="saveFoodKeywordsAndScan()" title="Gom lại theo tên món ăn">🔍</button>
              </div>
              <select id="visThreshold" onchange="scanSrcFolder()" class="hidden" style="width:100%;">
                <option value="0.80">Độ chặt: Thoải mái (80%)</option>
                <option value="0.86">Độ chặt: Chuẩn chi tiết (86%)</option>
                <option value="0.90" selected>Độ chặt: Chính xác điểm ảnh (90%)</option>
                <option value="0.94">Độ chặt: Trùng khít 100% pixel (94%)</option>
              </select>
              <div class="row" style="gap:6px;">
                <button id="quickFoodBtn" class="small soft-warm hidden" style="flex:1;" onclick="runFoodScanNow()">🍜 Gom theo Món ăn</button>
                <button id="quickVisBtn" class="small soft-matcha" style="flex:1;" onclick="runVisualScanNow()">🎨 Phân tích điểm ảnh ngay</button>
              </div>
            </div>
          </div>

          <div class="sv-box">
            <div class="sv-box-title"><span>⚙️ Tuỳ chọn xuất video</span></div>
            <div style="display:flex; flex-direction:column; gap:8px;">
              <select id="batchMode" style="width:100%;">
                <option value="auto" selected>Tự động (Siêu tốc • giữ nguyên nét)</option>
                <option value="reencode">Chuẩn hoá MP4 (tự dùng GPU nếu có)</option>
                <option value="copy">Chỉ ghép siêu tốc (Stream Copy)</option>
              </select>
              <label class="check" style="font-size:12px;"><input id="batchLowPrio" type="checkbox" checked /> Chạy nền êm ái (không lag máy)</label>
              <label class="check" style="font-size:12px;"><input id="batchSkipExisting" type="checkbox" checked /> Bỏ qua clip đã ghép sẵn</label>
            </div>
          </div>

          <div class="sv-amber-tip">
            💡 Bấm ghép xong bạn cứ làm việc khác bình thường — Windows sẽ tự hiện thông báo khi ghép xong!
          </div>
        </div>
      </aside>

      <section class="sv-right">
        <div class="sv-right-bar">
          <div class="row" style="gap:8px;">
            <label class="check" style="font-size:12px;"><input id="selectAll" type="checkbox" onchange="toggleSelectAll(this.checked)" /> Chọn tất cả</label>
            <span id="scanSummary" class="pill" style="font-size:11px;">Chưa chọn thư mục</span>
            <button id="newGroupTopBtn" class="small soft-matcha hidden" style="padding:3px 10px; font-size:11.5px; font-weight:700;" onclick="createNewMergeGroup(-1)" title="Chủ động tạo thêm 1 mục/món mới (nếu đang chọn sẵn nhiều clip sẽ tách luôn vào mục mới!)">➕ Tạo mục mới</button>
            <button id="clearAllTopBtn" class="small danger hidden" style="padding:3px 10px; font-size:11.5px;" onclick="clearAllMergeWorkspace()" title="Xoá sạch danh sách trên màn hình (video đã ghép &amp; clip gốc vẫn giữ nguyên trên máy)">🗑️ Xoá tất cả</button>
          </div>
          <div class="row" style="gap:7px;">
            <div class="view-toggle">
              <button id="viewCardsBtn" class="active" onclick="setBatchView('cards')">🖼️ Ảnh lớn</button>
              <button id="viewCompactBtn" onclick="setBatchView('compact')">📋 Gọn</button>
            </div>
            <select id="sortOrder" onchange="scanSrcFolder()" style="padding:4px 8px; font-size:11.5px;">
              <option value="time" selected>Giờ tạo (Cũ → Mới • chuẩn voice)</option>
              <option value="name">Tên file ((1) → (2) → (3))</option>
            </select>
          </div>
        </div>

        <div id="batchRightScroll" class="sv-right-scroll" ondragover="autoScrollGroupList(event)">
          <div id="progressCard" class="card hidden">
            <div class="row" style="justify-content:space-between;">
              <div><strong id="progTitle" style="font-size:14px;">Đang xử lý...</strong><div id="progSubtitle" style="font-size:12px; color:var(--muted);"></div></div>
              <div class="row" style="gap:6px;">
                <button id="openOutBtn" class="small soft-matcha hidden" onclick="openOutputFolder()">📂 Mở thư mục kết quả</button>
                <button id="clearAllMergeBtn" class="small danger hidden" onclick="clearAllMergeWorkspace()" title="Xoá sạch danh sách trên màn hình (video đã ghép & clip gốc vẫn giữ nguyên)">🗑️ Xoá tất cả</button>
                <button id="cancelBtn" class="small danger hidden" onclick="cancelJob()">✕ Dừng</button>
              </div>
            </div>
            <div class="progress-track"><div id="progFill" class="progress-fill"></div></div>
            <div id="bgHint" class="sv-amber-tip hidden" style="margin-top:8px;">Tool đang chạy ngầm — bạn cứ thu nhỏ cửa sổ làm việc khác, Windows sẽ báo chuông khi ghép xong!</div>
            <div id="jobRows" class="job-rows"></div>
            <details style="margin-top:8px;"><summary style="cursor:pointer; font-size:12px; color:var(--muted);">Nhật ký chi tiết (log)</summary><pre id="logBox" class="logs"></pre></details>
          </div>

          <div id="splitDropZone" class="split-dropzone hidden"
               ondragover="onSplitZoneDragOver(event)"
               ondragleave="onSplitZoneDragLeave(event)"
               ondrop="onSplitZoneDrop(event)">
            <span>✋ <b>Bấm chọn nhiều clip</b> (hoặc <b>Shift+Click</b>) rồi kéo thả cả cụm sang mục khác • Bấm <b>➕ Tạo mục mới</b> nếu 2 món bị gom chung</span>
          </div>
          <div id="groupList" class="group-list" ondragover="autoScrollGroupList(event)">
            <div class="empty-state" style="padding:72px 20px;">
              <div style="font-size:28px; margin-bottom:8px;">🎬</div>
              Bấm <b>📂 Chọn</b> ở cột trái để chọn thư mục clip.<br/>
              Tool tự nhận diện các bộ theo tên, theo món ăn hoặc theo điểm ảnh & màu sắc!
            </div>
          </div>
        </div>
      </section>
    </div>

    <!-- TAB 2: CHATGPT PLUS BATCH IMAGE STUDIO (v8.3 UNIFIED TABLE LAYOUT) -->
    <div id="tabCGPT" class="sv-studio hidden">
      <div class="sv-studio-top">
        <div class="sv-studio-head">
          <div id="cgptExtBar" class="sv-studio-conn">
            <span id="cgptExtBadge" class="pill warn" style="font-size:11px;">⚪ Chưa nối ChatGPT Chrome</span>
            <button id="cgptOpenWebBtn" class="small soft-matcha" onclick="openCgptWeb()" title="Mở cửa sổ ChatGPT / Google Flow">👻 Mở ẩn ChatGPT</button>
            <label class="check" style="font-size:11.5px; color:var(--accent); margin:0;">
              <input id="cgptHideChrome" type="checkbox" checked onchange="onToggleWorkerHide('chatgpt', this.checked)" />
              👻 Ẩn Chrome
            </label>
            <button class="small" onclick="openCgptExtFolder()" title="Mở thư mục Extension Chrome">📂 Ext</button>
            <details id="cgptInstallGuide" style="display:inline-block;">
              <summary style="cursor:pointer; font-size:11px; color:var(--accent); font-weight:600; list-style:none;">❓ Hướng dẫn</summary>
              <div class="cgpt-steps" style="position:absolute; z-index:40; max-width:340px; margin-top:6px; font-size:11.5px; background:#0f172a; border:1px solid rgba(148,163,184,0.3); box-shadow:0 12px 32px rgba(0,0,0,0.55);">
                1. Chrome gõ <code>chrome://extensions</code> → bật <b>Developer mode</b>.<br/>
                2. Bấm <b>📂 Ext</b> → kéo thả vào Chrome (hoặc bấm ↻ tải lại).<br/>
                3. Bấm <b>👻 Mở ẩn ChatGPT</b> → hiện <b>🟢 Đã nối</b> là tự chạy!
              </div>
            </details>
          </div>
          <div class="sv-studio-controls">
            <select id="cgptDelaySec"><option value="6">Nghỉ: 6s</option><option value="10">Nghỉ: 10s</option><option value="15">Nghỉ: 15s</option><option value="25" selected>Nghỉ: 25s</option></select>
            <select id="cgptNewChatEvery"><option value="5">Chat mới: 5 tấm</option><option value="8">Chat mới: 8 tấm</option><option value="12">Chat mới: 12 tấm</option><option value="0" selected>1 đoạn chat</option></select>
            <div class="row" style="gap:4px; flex-wrap:nowrap;">
              <input id="cgptOutFolder" type="text" oninput="cgptCustomOutDir=true" placeholder="Lưu: <thư mục ảnh>\chatgpt_anh_xong" style="width:210px;" />
              <button class="small" onclick="browseCgptOutFolder()">📂</button>
            </div>
            <button id="startCgptBtn" class="sv-cta-inline" onclick="startCgptBatch()">▶ Bắt đầu tạo ảnh</button>
            <button id="cgptPauseBtn" class="small soft-warm hidden" onclick="togglePauseCgpt()">⏸ Tạm dừng</button>
            <button id="cgptSkipBtn" class="small hidden" onclick="skipCgptCurrent()">⏭ Bỏ qua</button>
            <button id="cgptCancelBtn" class="small danger hidden" onclick="cancelCgptBatch()">✕ Dừng</button>
          </div>
        </div>

        <div class="sv-prompt-mode-bar">
          <div class="sv-pmode-pills">
            <button id="cgptModeBtn_all" class="sv-pmode-btn active" onclick="setCgptPromptMode('all')">① 1 Prompt tất cả</button>
            <button id="cgptModeBtn_per_image" class="sv-pmode-btn" onclick="setCgptPromptMode('per_image')">② Riêng từng ảnh</button>
            <button id="cgptModeBtn_per_batch" class="sv-pmode-btn" onclick="setCgptPromptMode('per_batch')">③ Theo từng lần up</button>
            <button id="cgptModeBtn_rotate" class="sv-pmode-btn" onclick="setCgptPromptMode('rotate')">④ Luân phiên (1→2→1→2)</button>
          </div>
          <div class="row" style="gap:6px;">
            <span id="cgptPromptModeHint" style="font-size:11.5px; color:#6ee7b7; font-weight:600;">① Ghi 1 lần → áp dụng cho toàn bộ ảnh</span>
            <button id="cgptExpandPromptBtn" class="small" style="padding:3px 8px; font-size:11px;" onclick="toggleExpandPrompt('cgpt')">⤢ Phóng to ô ghi</button>
          </div>
        </div>
        <div id="cgptBatchStrip" class="sv-batch-strip hidden"></div>
        <div class="sv-studio-prompt-row">
          <textarea id="cgptPrompt" rows="4" oninput="onCgptSharedPromptInput()" placeholder="Nhập Prompt vào đây (ô lớn dễ đọc, kéo góc dưới phải để mở rộng thêm)..."></textarea>
          <div class="sv-studio-prompt-side">
            <div class="row" style="gap:4px; flex-wrap:wrap;" id="cgptSavedPromptsBar"></div>
            <div class="row" style="justify-content:space-between; gap:6px; flex-wrap:wrap;">
              <div class="row" style="gap:10px; flex-wrap:wrap;">
                <label class="check" style="font-size:11.5px; color:#6ee7b7; margin:0;" title="Chạy hết lượt 1 xong, tự động tạo lại các tấm bị lỗi ở lượt 2 trên đoạn chat mới!">
                  <input id="cgptAutoRetryEnd" type="checkbox" checked />
                  ↻ Tự tạo lại ảnh lỗi sau khi xong hết
                </label>
              </div>
              <div class="row" style="gap:4px;">
                <button class="small soft-matcha" style="padding:3px 7px; font-size:11px;" onclick="saveCurrentCgptPromptPreset()">⭐ Lưu mẫu</button>
                <button id="cgptApplyPromptLiveBtn" class="small soft-warm hidden" style="padding:3px 7px; font-size:11px;" onclick="applyCgptPromptLive()">💾 Đổi ngay</button>
                <button class="small" style="padding:3px 7px; font-size:11px;" onclick="copyCgptPromptOnly()">📋</button>
                <button class="small" style="padding:3px 7px; font-size:11px;" onclick="clearCgptPromptBox()">✕</button>
              </div>
            </div>
          </div>
        </div>
      </div>

      <div class="sv-action-bar">
        <div class="sv-action-left">
          <button class="small sv-btn-add" onclick="pickCgptImages()">+ Chọn ảnh</button>
          <button class="small" onclick="pickCgptImageFolder()">+ Chọn thư mục</button>
          <select id="cgptCopiesPerImg" onchange="onChangeCgptCopiesPerImg()" style="padding:5px 8px; font-weight:700; color:#6ee7b7;" title="Số lần tạo ảnh cho MỖI tấm ảnh gốc (kết hợp ④ Luân phiên để chạy 2 Prompt luân phiên cho 1 ảnh)">
            <option value="1" selected>×1 ảnh / gốc</option>
            <option value="2">×2 ảnh / gốc</option>
            <option value="3">×3 ảnh / gốc</option>
          </select>
          <button class="small sv-btn-apply" onclick="applyCgptSharedPromptToAllRows()">📋 Áp Prompt cho tất cả dòng</button>
          <button id="cgptRetryFailedBtn" class="small sv-btn-warn hidden" onclick="retryCgptFailed()">↻ Chạy lại lỗi (0)</button>
          <button id="cgptOpenOutBtn" class="small soft-matcha hidden" onclick="openCgptOutputFolder()">📂 Mở thư mục ảnh</button>
          <button id="cgptClearDoneBtn" class="small sv-btn-clean hidden" onclick="clearCgptDoneRows()">🧹 Xoá đã xong</button>
          <button id="cgptClearOldBtn" class="small danger" onclick="clearCgptAllOld()">🗑️ Xoá hết</button>
        </div>
        <div class="sv-action-right">
          <button id="cgptCollapseTopBtn" class="small" style="padding:4px 9px; font-size:12px;" onclick="toggleStudioCollapse('cgpt')" title="Thu gọn khung nhập Prompt để bảng ảnh chiếm toàn màn hình">🔼 Thu gọn ô nhập</button>
          <span id="cgptImgCount" class="pill" style="font-size:11px; padding:3px 9px;">0 ảnh</span>
          <strong id="cgptProgTitle" style="font-size:12px; color:#f1f5f9;">Sẵn sàng</strong>
          <span id="cgptProgSub" style="font-size:11px; color:var(--muted);"></span>
        </div>
      </div>

      <div id="cgptProgCard" class="sv-table-card">
        <div class="progress-track" style="margin:0; border-radius:0; height:4px;"><div id="cgptProgFill" class="progress-fill"></div></div>
        <div id="cgptPauseBanner" class="sv-amber-tip hidden" style="margin:8px 10px 0;"></div>
        <div class="sv-table-scroll">
          <table class="sv-qtable">
            <thead>
              <tr>
                <th style="width:38px; text-align:center;">#</th>
                <th style="width:74px;">Ảnh gốc</th>
                <th style="width:155px;">Tên file</th>
                <th>Prompt (bấm gõ / sửa trực tiếp từng dòng)</th>
                <th style="width:190px;">Trạng thái</th>
                <th style="width:165px;">Ảnh đã lưu</th>
                <th style="width:76px; text-align:center;">Thao tác</th>
              </tr>
            </thead>
            <tbody id="cgptTableBody">
              <tr>
                <td colspan="7" style="text-align:center; padding:54px 16px; color:var(--muted);">
                  <div style="font-size:26px; margin-bottom:6px;">✨</div>
                  Bấm <b>+ Chọn ảnh</b> hoặc <b>+ Chọn thư mục</b> ở trên — mỗi ảnh sẽ hiện 1 dòng kèm Prompt &amp; trạng thái trực quan tại đây!
                </td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>

      <pre id="cgptLogBox" class="sv-log-dock">Nhật ký tạo ảnh từng bước trên ChatGPT Plus sẽ hiện trực tiếp tại đây...</pre>
    </div>

    <!-- TAB 3: TELEGRAM GROK VIDEO STUDIO (v8.3 UNIFIED TABLE LAYOUT) -->
    <div id="tabTele" class="sv-studio hidden">
      <div class="sv-studio-top">
        <div class="sv-studio-head">
          <div id="teleExtBar" class="sv-studio-conn">
            <span id="teleExtBadge" class="pill warn" style="font-size:11px;">⚪ Chưa mở Telegram Web K</span>
            <button class="small soft-matcha" onclick="openTeleWeb()" title="Mở Chrome Telegram Web K riêng (quét mã QR 1 lần là nhớ mãi — KHÔNG cần cài Extension!)">🌐 Mở Telegram Web K</button>
            <label class="check" style="font-size:11.5px; color:var(--accent); margin:0;" title="Chạy ẩn Chrome hoàn toàn (chạy ngầm không hiện cửa sổ)">
              <input id="teleHideChrome" type="checkbox" onchange="onToggleTeleHeadless(this.checked)" />
              👻 Chạy ẩn hoàn toàn
            </label>
            <details id="teleInstallGuide" style="display:inline-block;">
              <summary style="cursor:pointer; font-size:11px; color:var(--accent); font-weight:600; list-style:none;">❓ Hướng dẫn</summary>
              <div class="cgpt-steps" style="position:absolute; z-index:40; max-width:360px; margin-top:6px; font-size:11.5px; background:#0f172a; border:1px solid rgba(148,163,184,0.3); box-shadow:0 12px 32px rgba(0,0,0,0.55);">
                <b>⚡ Động cơ Telegram Web K v9.0 (KHÔNG cần Extension Chrome!):</b><br/>
                1. Bấm <b>🌐 Mở Telegram Web K</b> → lần đầu quét mã QR Telegram &amp; mở Bot <b>GrokKian4_bot</b> (lần sau tự nhớ mãi!).<br/>
                2. Xong muốn chạy ngầm không hiện cửa sổ thì tích <b>👻 Chạy ẩn hoàn toàn</b>.<br/>
                3. Chọn ảnh + nhập Prompt (4 chế độ kể cả <b>④ Luân phiên</b>) → bấm <b>▶ Tạo video Grok</b>!
              </div>
            </details>
          </div>
          <div class="sv-studio-controls">
            <select id="teleBotProfile" title="Chọn con Bot Telegram muốn chạy" onchange="onChangeTeleBotProfile()" style="max-width:215px; font-weight:700; color:var(--accent);"><option value="grok_studio" selected>🤖 Bot 1 • Tài khoản 1 (@GrokKian4_bot)</option><option value="grok_custom">🤖 Bot 2 • Tài khoản 2</option></select>
            <input id="teleCustomBot" class="hidden" type="text" placeholder="Để trống = cùng bot Bot 1 (hoặc @bot khác)" title="Tài khoản 2 có Chrome &amp; đăng nhập riêng. Để trống nếu dùng cùng bot với Bot 1; chỉ dán @username nếu Tài khoản 2 xài con bot khác (nút giống Bot 1)" onchange="onChangeTeleCustomBot()" style="width:175px; font-size:11.5px; padding:4px 8px;" />
            <select id="teleAspectRatio" onchange="onChangeTeleVideoOpts()" title="Tuỳ chỉnh tỷ lệ khung hình" style="width:74px;"><option value="9:16" selected>9:16</option><option value="16:9">16:9</option><option value="1:1">1:1</option></select>
            <select id="teleDuration" onchange="onChangeTeleVideoOpts()" title="Tuỳ chỉnh số giây mỗi clip (mặc định 15s)" style="width:72px; font-weight:700; color:#fcd34d;"><option value="3s">3s</option><option value="5s">5s</option><option value="6s">6s</option><option value="7s">7s</option><option value="8s">8s</option><option value="10s">10s</option><option value="12s">12s</option><option value="15s" selected>15s</option></select>
            <select id="teleQuality" onchange="onChangeTeleVideoOpts()" title="Tuỳ chỉnh chất lượng video (720p nhanh & nhẹ • 1080p nét cao)" style="width:84px; font-weight:700; color:#6ee7b7;"><option value="720p" selected>720p</option><option value="1080p">1080p</option></select>
            <select id="teleDelaySec"><option value="2">Nghỉ: 2s</option><option value="4" selected>Nghỉ: 4s</option><option value="8">Nghỉ: 8s</option><option value="15">Nghỉ: 15s</option></select>
            <select id="teleTimeoutSec"><option value="180">Chờ: 3 phút</option><option value="300" selected>Chờ: 5 phút</option><option value="480">Chờ: 8 phút</option><option value="600">Chờ: 10 phút</option></select>
            <div class="row" style="gap:4px; flex-wrap:nowrap;">
              <input id="teleOutFolder" type="text" placeholder="Nơi lưu cố định: Desktop\tool grok" style="width:210px;" />
              <button class="small" onclick="browseTeleOutFolder()">📂</button>
            </div>
            <button id="startTeleBtn" class="sv-cta-inline" onclick="startTeleBatch()">▶ Bắt đầu tạo video</button>
            <button id="telePauseBtn" class="small soft-warm hidden" onclick="togglePauseTele()">⏸ Tạm dừng</button>
            <button id="teleSkipBtn" class="small hidden" onclick="skipTeleCurrent()">⏭ Bỏ qua</button>
            <button id="teleCancelBtn" class="small danger hidden" onclick="cancelTeleBatch()">✕ Dừng</button>
          </div>
        </div>

        <div class="sv-prompt-mode-bar">
          <div class="sv-pmode-pills">
            <button id="teleModeBtn_all" class="sv-pmode-btn active" onclick="setTelePromptMode('all')">① 1 Prompt tất cả</button>
            <button id="teleModeBtn_per_image" class="sv-pmode-btn" onclick="setTelePromptMode('per_image')">② Riêng từng ảnh</button>
            <button id="teleModeBtn_per_batch" class="sv-pmode-btn" onclick="setTelePromptMode('per_batch')">③ Theo từng lần up</button>
            <button id="teleModeBtn_rotate" class="sv-pmode-btn" onclick="setTelePromptMode('rotate')">④ Luân phiên (1→2→1→2)</button>
          </div>
          <div class="row" style="gap:6px;">
            <span id="telePromptModeHint" style="font-size:11.5px; color:#6ee7b7; font-weight:600;">① Ghi 1 lần → áp dụng cho toàn bộ ảnh</span>
            <button id="teleExpandPromptBtn" class="small" style="padding:3px 8px; font-size:11px;" onclick="toggleExpandPrompt('tele')">⤢ Phóng to ô ghi</button>
          </div>
        </div>
        <div id="teleBatchStrip" class="sv-batch-strip hidden"></div>
        <div class="sv-studio-prompt-row">
          <div style="display:flex; flex-direction:column; gap:2px;">
            <textarea id="telePrompt" rows="4" oninput="onTeleSharedPromptInput()" placeholder="Nhập câu lệnh gửi kèm ảnh tới Bot Grok (tối đa 1024 ký tự — kéo góc dưới phải để mở rộng)..."></textarea>
            <div id="telePromptLen" style="font-size:11px; color:var(--muted); text-align:right;">0 / 1024 ký tự</div>
          </div>
          <div class="sv-studio-prompt-side">
            <div class="row" style="gap:4px; flex-wrap:wrap;" id="teleSavedPromptsBar"></div>
            <div class="row" style="justify-content:space-between; gap:6px; flex-wrap:wrap;">
              <div class="row" style="gap:10px; flex-wrap:wrap;">
                <label class="check" style="font-size:11.5px; color:#6ee7b7; margin:0;" title="Chạy hết lượt 1 xong, tự động tạo lại các video bị lỗi ở lượt 2!">
                  <input id="teleAutoRetryEnd" type="checkbox" checked />
                  ↻ Tự tạo lại video lỗi sau khi xong hết
                </label>
                <label class="check" style="font-size:11.5px; color:#93c5fd; margin:0;" title="Chọn lại đúng thư mục ảnh cũ → clip nào đã có file video trong thư mục lưu sẽ tự BỎ QUA, chỉ tạo phần còn thiếu (không tốn lượt Grok)">
                  <input id="teleSkipExisting" type="checkbox" onchange="onToggleTeleSkipExisting(this)" />
                  ⏭ Bỏ qua clip đã có video
                </label>
              </div>
              <div class="row" style="gap:4px;">
                <button class="small soft-matcha" style="padding:3px 7px; font-size:11px;" onclick="saveCurrentTelePromptPreset()">⭐ Lưu mẫu</button>
                <button id="teleApplyPromptLiveBtn" class="small soft-warm hidden" style="padding:3px 7px; font-size:11px;" onclick="applyTelePromptLive()">💾 Đổi ngay</button>
                <button class="small" style="padding:3px 7px; font-size:11px;" onclick="copyTelePromptOnly()">📋</button>
                <button class="small" style="padding:3px 7px; font-size:11px;" onclick="clearTelePromptBox()">✕</button>
              </div>
            </div>
          </div>
        </div>
      </div>

      <div class="sv-action-bar">
        <div class="sv-action-left">
          <button class="small sv-btn-add" onclick="pickTeleImages()">+ Chọn ảnh</button>
          <button class="small" onclick="pickTeleImageFolder()">+ Chọn thư mục</button>
          <select id="teleClipsPerImg" onchange="onChangeTeleClipsPerImg()" style="padding:5px 8px; font-weight:700; color:#6ee7b7;" title="Số video muốn tạo cho MỖI tấm ảnh (tự đánh số _2, _3 không trùng!)"><option value="1" selected>×1 clip / ảnh</option><option value="2">×2 clip / ảnh</option><option value="3">×3 clip / ảnh</option></select>
          <button id="teleImportCgptBtn" class="small soft-warm hidden" onclick="importCgptFolderToTele()">✨ Từ ChatGPT</button>
          <button class="small sv-btn-apply" onclick="applyTeleSharedPromptToAllRows()">📋 Áp Prompt cho tất cả dòng</button>
          <button id="teleRetryFailedBtn" class="small sv-btn-warn hidden" onclick="retryTeleFailed()">↻ Chạy lại lỗi (0)</button>
          <button id="teleSendToMergeBtn" class="small soft-matcha hidden" onclick="sendTeleOutToMerge()">🎬 Sang Ghép Clip</button>
          <button id="teleOpenOutBtn" class="small hidden" onclick="openTeleOutputFolder()">📂 Mở thư mục</button>
          <button id="teleClearDoneBtn" class="small sv-btn-clean hidden" onclick="clearTeleDoneRows()">🧹 Xoá đã xong</button>
          <button id="teleClearOldBtn" class="small danger" onclick="clearTeleAllOld()">🗑️ Xoá hết</button>
        </div>
        <div class="sv-action-right">
          <button id="teleCollapseTopBtn" class="small" style="padding:4px 9px; font-size:12px;" onclick="toggleStudioCollapse('tele')" title="Thu gọn khung nhập Prompt để bảng video chiếm toàn màn hình">🔼 Thu gọn ô nhập</button>
          <span id="teleImgCount" class="pill" style="font-size:11px; padding:3px 9px;">0 ảnh</span>
          <strong id="teleProgTitle" style="font-size:12px; color:#f1f5f9;">Sẵn sàng</strong>
          <span id="teleProgSub" style="font-size:11px; color:var(--muted);"></span>
        </div>
      </div>

      <div id="teleProgCard" class="sv-table-card">
        <div class="progress-track" style="margin:0; border-radius:0; height:4px;"><div id="teleProgFill" class="progress-fill"></div></div>
        <div id="telePauseBanner" class="sv-amber-tip hidden" style="margin:8px 10px 0;"></div>
        <div class="sv-table-scroll">
          <table class="sv-qtable">
            <thead>
              <tr>
                <th style="width:38px; text-align:center;">#</th>
                <th style="width:74px;">Ảnh gốc</th>
                <th style="width:155px;">Tên file</th>
                <th>Prompt (bấm gõ / sửa trực tiếp từng dòng)</th>
                <th style="width:190px;">Trạng thái</th>
                <th style="width:165px;">Video đã lưu</th>
                <th style="width:76px; text-align:center;">Thao tác</th>
              </tr>
            </thead>
            <tbody id="teleTableBody">
              <tr>
                <td colspan="7" style="text-align:center; padding:54px 16px; color:var(--muted);">
                  <div style="font-size:26px; margin-bottom:6px;">⚡</div>
                  Bấm <b>+ Chọn ảnh</b> hoặc <b>+ Chọn thư mục</b> — mỗi ảnh kèm câu lệnh &amp; video trả về từ Bot Grok sẽ hiển thị trực tiếp từng dòng tại đây!
                </td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>

      <pre id="teleLogBox" class="sv-log-dock">Nhật ký chạy từng bước trên Telegram Web sẽ hiện trực tiếp tại đây...</pre>
    </div>
  </main>
</div>

<div id="previewDock" class="preview-dock hidden">
  <div class="preview-dock-head">
    <div style="min-width:0;">
      <div id="previewTitle" class="preview-dock-title">🔊 Đang nghe thử...</div>
      <div id="previewSub" class="preview-dock-sub"></div>
    </div>
    <button class="gv-act-btn del" title="Đóng trình nghe thử" onclick="closePreview()">✕</button>
  </div>
  <video id="previewVideo" controls playsinline></video>
  <audio id="previewBgmAudio" loop preload="none"></audio>
  <div class="preview-dock-bar">
    <div class="row" style="gap:5px;">
      <button id="prevClipBtn" class="small" style="padding:4px 9px;" onclick="stepPreview(-1)">⏮ Trước</button>
      <button id="nextClipBtn" class="small" style="padding:4px 9px;" onclick="stepPreview(1)">Tiếp ⏭</button>
    </div>
    <label id="previewMixWrap" class="check" style="font-size:11.5px; color:var(--accent);">
      <input id="previewWithBgm" type="checkbox" checked onchange="syncPreviewBgm()" />
      <span id="previewMixLabel">🎵 Kèm nhạc nền (5%)</span>
    </label>
  </div>
</div>

<div id="holdDock" class="hold-dock hidden">
  <img id="holdDockThumb" src="" alt="" />
  <div class="hold-dock-info">
    <div id="holdDockTitle" class="hold-dock-title">✋ Đang giữ ảnh...</div>
    <div class="hold-dock-sub">Cuộn chuột lên/xuống tự do rồi bấm <b>📥 Thả vào bộ này</b> (hoặc bấm Esc để hủy)</div>
  </div>
  <button id="holdDockSplitBtn" class="small soft-matcha" style="padding:5px 10px; font-size:11.5px;" onclick="splitHeldClipToNewGroup()">➕ Tách bộ mới</button>
  <button class="small" style="padding:5px 9px; font-size:11.5px;" onclick="cancelHoldClip()">✕ Hủy</button>
</div>

<div id="alertPopover" class="alert-popover hidden" onclick="event.stopPropagation()">
  <div class="alert-popover-title">
    <span>🗣️ Âm thanh báo khi làm xong</span>
    <button class="small" style="padding:2px 6px; font-size:11px;" onclick="closeAlertPopover()">✕</button>
  </div>
  <select id="alertModeSelect" onchange="onAlertSettingChange()">
    <option value="voice" selected>🗣️ Giọng nói ("Xong rồi ní ơi!")</option>
    <option value="both">🔔 Chuông + Giọng nói</option>
    <option value="chime">🔔 Chỉ tiếng chuông</option>
    <option value="custom_file">🎙️ File voice tự chọn (.mp3/.wav)</option>
    <option value="off">🔕 Tắt báo</option>
  </select>
  <div id="alertTextRow" style="display:flex; flex-direction:column; gap:4px;">
    <label style="font-size:11px; color:var(--muted);">Câu nói khi làm xong (sửa tuỳ thích):</label>
    <input id="alertVoiceText" type="text" value="Xong rồi ní ơi!" oninput="onAlertSettingChange()" placeholder="Xong rồi ní ơi!" />
  </div>
  <div id="alertFileRow" class="hidden" style="display:flex; flex-direction:column; gap:5px;">
    <div id="alertCustomFileName" style="font-size:11px; color:#cbd5e1; overflow:hidden; text-overflow:ellipsis; white-space:nowrap;">Chưa chọn file voice</div>
    <button class="small soft-matcha" onclick="pickCustomAlertVoiceFile()">📂 Chọn file voice (.mp3 / .wav / .m4a)</button>
  </div>
  <div class="row" style="justify-content:space-between; margin-top:2px; gap:5px;">
    <button class="small sv-btn-apply" style="flex:1;" onclick="playCompletionChime(true)">🔊 Thử báo xong</button>
    <button class="small danger" style="flex:1;" onclick="playErrorAlert('Lỗi liên tiếp nên app đã tự dừng', true)">🚨 Thử báo lỗi</button>
    <button class="small" onclick="closeAlertPopover()">✓</button>
  </div>
</div>

<div id="imgLightbox" class="img-lightbox hidden" onclick="closeImgLightbox()">
  <img id="imgLightboxEl" src="" alt="" onclick="event.stopPropagation()" />
  <div class="img-lightbox-cap" onclick="event.stopPropagation()">
    <span id="imgLightboxCap"></span>
    <button class="small" onclick="closeImgLightbox()">✕ Đóng</button>
  </div>
</div>

<script>
let scannedGroups = [];
let lastScanMeta = { total_files: 0, group_by: "name" };
let batchViewMode = "cards";
let selectedIds = new Set();
let dragState = null;
let heldClip = null;
let selectedClipPaths = new Set();
let lastClickedClip = null;

function _pruneSelectedClips() {
  if (!selectedClipPaths.size) return;
  const valid = new Set();
  scannedGroups.forEach(g => (g.clips || []).forEach(c => valid.add(c.path)));
  for (const p of Array.from(selectedClipPaths)) {
    if (!valid.has(p)) selectedClipPaths.delete(p);
  }
}
function _getSelectedClipsOrdered() {
  _pruneSelectedClips();
  const list = [];
  scannedGroups.forEach((g, gIdx) => {
    (g.clips || []).forEach((c, cIdx) => {
      if (selectedClipPaths.has(c.path)) list.push({ clip: c, gIdx, cIdx, group: g });
    });
  });
  return list;
}
function _makeUniqueGroupId(rawBase) {
  const cleanBase = String(rawBase || "mon_moi").trim().replace(/[\\/:*?"<>|]+/g, "_").replace(/\.mp4$/i, "").trim() || "mon_moi";
  const existing = new Set(scannedGroups.map(g => g.id.toLowerCase()));
  let newId = cleanBase, k = 2;
  while (existing.has(newId.toLowerCase())) newId = `${cleanBase} (${k++})`;
  return newId;
}
function _deriveStemFromClipName(name) {
  return String(name || "").replace(/\.[^.]+$/, "").replace(/\s*\(\d+\)\s*$/, "").replace(/[-_]\s*\d+$/, "").trim() || "mon_moi";
}
function onClipCardClick(ev, gIdx, cIdx, fromHoldBtn = false) {
  if (!fromHoldBtn && ev && ev.target && ev.target.closest && ev.target.closest("button")) return;
  const g = scannedGroups[gIdx];
  const c = g && g.clips[cIdx];
  if (!c) return;
  if (heldClip && heldClip.kind === "group") heldClip = null;
  if (ev && ev.shiftKey && lastClickedClip && lastClickedClip.gIdx === gIdx) {
    const a = Math.min(lastClickedClip.cIdx, cIdx);
    const b = Math.max(lastClickedClip.cIdx, cIdx);
    for (let i = a; i <= b; i++) {
      if (g.clips[i]) selectedClipPaths.add(g.clips[i].path);
    }
  } else {
    if (selectedClipPaths.has(c.path)) selectedClipPaths.delete(c.path);
    else selectedClipPaths.add(c.path);
  }
  lastClickedClip = { gIdx, cIdx };
  renderGroups(lastScanMeta);
}
function removeEmptyMergeGroup(gIdx) {
  const g = scannedGroups[gIdx];
  if (!g) return;
  if (g.clips && g.clips.length && !confirm(`Xoá mục "${g.id}" khỏi danh sách ghép? (Clip gốc trên máy vẫn giữ nguyên)`)) return;
  selectedIds.delete(g.id);
  scannedGroups.splice(gIdx, 1);
  renderGroups(lastScanMeta);
}
function _transferClipPathsToGroup(paths, dstGIdx, dstCIdx) {
  const pathSet = new Set(paths || []);
  if (!pathSet.size) return;
  const dstGroup = scannedGroups[dstGIdx];
  if (!dstGroup) return;
  const allInDst = Array.from(pathSet).every(p => dstGroup.clips.some(c => c.path === p));
  if (allInDst) {
    if (pathSet.size === 1) {
      const onlyIdx = dstGroup.clips.findIndex(c => pathSet.has(c.path));
      let targetIdx = (dstCIdx == null) ? dstGroup.clips.length - 1 : dstCIdx;
      if (onlyIdx >= 0 && targetIdx !== onlyIdx) {
        const [moved] = dstGroup.clips.splice(onlyIdx, 1);
        dstGroup.clips.splice(Math.min(dstGroup.clips.length, targetIdx), 0, moved);
      }
    }
    selectedClipPaths.clear();
    heldClip = null;
    renderGroups(lastScanMeta);
    return;
  }
  const movedClips = [];
  const touchedGroups = new Set();
  for (const g of scannedGroups) {
    if (g === dstGroup) continue;
    for (let i = 0; i < g.clips.length; ) {
      if (pathSet.has(g.clips[i].path)) {
        movedClips.push(g.clips.splice(i, 1)[0]);
        touchedGroups.add(g);
      } else {
        i++;
      }
    }
  }
  if (!movedClips.length) return;
  dstGroup.is_manual_empty = false;
  const insertAt = (dstCIdx == null) ? dstGroup.clips.length : Math.min(dstGroup.clips.length, dstCIdx);
  dstGroup.clips.splice(insertAt, 0, ...movedClips);
  _refreshGroupMeta(dstGroup);
  if (isGroupReadyForCategory(dstGroup)) selectedIds.add(dstGroup.id);

  for (let i = scannedGroups.length - 1; i >= 0; i--) {
    const g = scannedGroups[i];
    if (touchedGroups.has(g)) {
      if (g.clips.length === 0 && !g.is_manual_empty) {
        selectedIds.delete(g.id);
        scannedGroups.splice(i, 1);
      } else {
        _refreshGroupMeta(g);
      }
    }
  }
  selectedClipPaths.clear();
  heldClip = null;
  renderGroups(lastScanMeta);
}
function _splitClipPathsToNewGroup(paths, customName = "", preferAfterGroup = null) {
  const pathSet = new Set(paths || []);
  if (!pathSet.size) return;
  const movedClips = [];
  let anchorGroup = preferAfterGroup;
  const touchedGroups = new Set();
  for (const g of scannedGroups) {
    for (let i = 0; i < g.clips.length; ) {
      if (pathSet.has(g.clips[i].path)) {
        if (!anchorGroup) anchorGroup = g;
        movedClips.push(g.clips.splice(i, 1)[0]);
        touchedGroups.add(g);
      } else {
        i++;
      }
    }
  }
  if (!movedClips.length) return;
  const newId = _makeUniqueGroupId(customName || _deriveStemFromClipName(movedClips[0].name));
  const newGroup = {
    id: newId,
    output_name: newId + ".mp4",
    clips: movedClips,
    count: movedClips.length,
    already_exists: false,
    status_hint: "incomplete",
    expected_clips: getSelectedClipCount(),
  };
  _refreshGroupMeta(newGroup);
  if (isGroupReadyForCategory(newGroup)) selectedIds.add(newGroup.id);

  let anchorIdx = anchorGroup ? scannedGroups.indexOf(anchorGroup) : -1;
  for (let i = scannedGroups.length - 1; i >= 0; i--) {
    const g = scannedGroups[i];
    if (touchedGroups.has(g)) {
      if (g.clips.length === 0 && !g.is_manual_empty) {
        selectedIds.delete(g.id);
        if (i <= anchorIdx) anchorIdx--;
        scannedGroups.splice(i, 1);
      } else {
        _refreshGroupMeta(g);
      }
    }
  }
  const insertPos = anchorIdx >= 0 ? Math.min(scannedGroups.length, anchorIdx + 1) : 0;
  scannedGroups.splice(insertPos, 0, newGroup);
  selectedClipPaths.clear();
  heldClip = null;
  renderGroups(lastScanMeta);
}
function splitSelectedFromGroup(gIdx) {
  const g = scannedGroups[gIdx];
  if (!g) return;
  const paths = g.clips.filter(c => selectedClipPaths.has(c.path)).map(c => c.path);
  if (!paths.length) return;
  _splitClipPathsToNewGroup(paths, "", g);
}
function createNewMergeGroup(afterGIdx = -1) {
  _pruneSelectedClips();
  const selList = _getSelectedClipsOrdered();
  const anchorGroup = (afterGIdx >= 0 && scannedGroups[afterGIdx]) ? scannedGroups[afterGIdx] : (selList.length ? selList[0].group : null);
  const defBase = selList.length
    ? _deriveStemFromClipName(selList[0].clip.name)
    : (anchorGroup ? `${anchorGroup.id} - món 2` : `Món mới ${scannedGroups.length + 1}`);
  const defName = _makeUniqueGroupId(defBase);
  const msg = selList.length
    ? `Đặt tên cho mục mới (sẽ tách ngay ${selList.length} clip đang chọn sang mục mới này):`
    : `Đặt tên cho mục/món mới (tạo xong bạn kéo thả 1 hoặc nhiều clip vào mục này):`;
  const raw = prompt(msg, defName);
  if (raw === null) return;
  const finalId = _makeUniqueGroupId(raw.trim() || defName);
  if (selList.length) {
    _splitClipPathsToNewGroup(selList.map(x => x.clip.path), finalId, anchorGroup);
    return;
  }
  const newGroup = {
    id: finalId,
    output_name: finalId + ".mp4",
    clips: [],
    count: 0,
    already_exists: false,
    is_manual_empty: true,
    status_hint: "incomplete",
    expected_clips: getSelectedClipCount(),
  };
  const insertPos = (afterGIdx >= 0 && afterGIdx < scannedGroups.length) ? (afterGIdx + 1) : 0;
  scannedGroups.splice(insertPos, 0, newGroup);
  renderGroups(lastScanMeta);
  if (insertPos === 0) {
    const rs = document.getElementById("batchRightScroll");
    const gl = document.getElementById("groupList");
    if (rs) rs.scrollTop = 0;
    if (gl) gl.scrollTop = 0;
  }
}
let dragPointerY = null;
let dragAutoScrollRaf = null;
let scanNonce = Date.now();
let previewState = { items: [], idx: 0, title: "", audioOnly: false };

function getSelectedClipCount() {
  const el = document.getElementById("clipCountSelect");
  const n = el ? Number(el.value || 3) : (currentCategory === "pants" ? 2 : 3);
  return n === 2 ? 2 : 3;
}
function setSelectedClipCount(n, rescan) {
  const v = (Number(n) === 2) ? "2" : "3";
  const el = document.getElementById("clipCountSelect");
  if (el) el.value = v;
  try { localStorage.setItem("ghepclip_clip_count", v); } catch (e) {}
  if (rescan && document.getElementById("srcFolder").value.trim()) scanSrcFolder();
  else if (scannedGroups.length) { scannedGroups.forEach(g => _refreshGroupMeta(g)); renderGroups(lastScanMeta); }
}
function onClipCountChange() {
  const n = getSelectedClipCount();
  try { localStorage.setItem("ghepclip_clip_count", String(n)); } catch (e) {}
  if (document.getElementById("srcFolder").value.trim()) scanSrcFolder();
  else if (scannedGroups.length) { scannedGroups.forEach(g => _refreshGroupMeta(g)); renderGroups(lastScanMeta); }
}
function minRequiredClips() { if (currentCategory === "food" || (lastScanMeta && (lastScanMeta.group_by === "food" || lastScanMeta.group_by === "food_name"))) return 2; return getSelectedClipCount(); }
function isGroupReadyForCategory(g) { return g && g.count >= minRequiredClips(); }
function mediaUrl(path) { return "/api/media?path=" + encodeURIComponent(path) + "&v=" + scanNonce; }
function _currentPlayingPath() {
  if (!previewState.items.length) return "";
  const it = previewState.items[previewState.idx];
  return it ? it.path : "";
}
function updatePlayingHighlights() {
  const cur = _currentPlayingPath();
  document.querySelectorAll("[data-clip-path]").forEach(el => {
    const isNow = cur && el.getAttribute("data-clip-path") === cur;
    el.classList.toggle("now-playing", Boolean(isNow));
    const btn = el.querySelector(".gv-play-btn");
    if (btn) { btn.classList.toggle("playing", Boolean(isNow)); btn.textContent = isNow ? "🔊 Đang phát" : "🔊"; }
  });
}
function syncPreviewBgm() {
  const vid = document.getElementById("previewVideo");
  const bgm = document.getElementById("previewBgmAudio");
  const mixCb = document.getElementById("previewWithBgm");
  const mixWrap = document.getElementById("previewMixWrap");
  const mixLbl = document.getElementById("previewMixLabel");
  if (!vid || !bgm) return;
  const isFood = (currentCategory === "food");
  const tabBatchEl = document.getElementById("tabBatch");
  const isMergeTab = Boolean(tabBatchEl && !tabBatchEl.classList.contains("hidden"));
  const musicPath = (document.getElementById("musicPath") ? document.getElementById("musicPath").value : "").trim();
  const volPct = Number(document.getElementById("musicVol") ? document.getElementById("musicVol").value : 5);
  const canMix = isMergeTab && !isFood && !previewState.audioOnly && Boolean(musicPath) && /\.(mp3|m4a|wav|aac|flac|ogg)$/i.test(musicPath);
  if (mixWrap) mixWrap.classList.toggle("hidden", !canMix);
  if (mixLbl) mixLbl.textContent = `🎵 Kèm nhạc nền (${volPct}%)`;
  if (!canMix || !mixCb || !mixCb.checked || vid.paused || vid.ended) { bgm.pause(); return; }
  const desiredSrc = mediaUrl(musicPath);
  if (bgm.getAttribute("data-src") !== desiredSrc) { bgm.src = desiredSrc; bgm.setAttribute("data-src", desiredSrc); bgm.currentTime = 0; }
  bgm.volume = Math.max(0.01, Math.min(1.0, volPct / 100.0));
  bgm.play().catch(() => {});
}
function openPreviewPlaylist(items, startIdx, title, audioOnly = false) {
  if (!items || !items.length) return;
  previewState = { items, idx: Math.max(0, Math.min(startIdx || 0, items.length - 1)), title: title || "Nghe thử", audioOnly };
  const bgm = document.getElementById("previewBgmAudio");
  if (bgm) { bgm.pause(); bgm.currentTime = 0; }
  document.getElementById("previewDock").classList.remove("hidden");
  _loadCurrentPreviewItem();
}
function _loadCurrentPreviewItem() {
  const it = previewState.items[previewState.idx];
  if (!it) return;
  const vid = document.getElementById("previewVideo");
  const multi = previewState.items.length > 1;
  document.getElementById("previewTitle").textContent = multi ? `🔊 ${previewState.title} (${previewState.idx + 1}/${previewState.items.length})` : `🔊 ${previewState.title}`;
  document.getElementById("previewSub").textContent = it.name || baseName(it.path);
  document.getElementById("prevClipBtn").disabled = previewState.idx <= 0;
  document.getElementById("nextClipBtn").disabled = previewState.idx >= previewState.items.length - 1;
  vid.style.height = previewState.audioOnly ? "44px" : "";
  vid.src = mediaUrl(it.path);
  vid.playbackRate = (currentCategory === "food" && !previewState.audioOnly) ? Number(document.getElementById("clipSpeed") ? document.getElementById("clipSpeed").value : 1) : 1.0;
  vid.muted = false;
  vid.play().catch(() => {});
  updatePlayingHighlights();
}
function stepPreview(delta) {
  const next = previewState.idx + delta;
  if (next < 0 || next >= previewState.items.length) return;
  previewState.idx = next;
  _loadCurrentPreviewItem();
}
function closePreview() {
  const vid = document.getElementById("previewVideo");
  const bgm = document.getElementById("previewBgmAudio");
  if (vid) { vid.pause(); vid.removeAttribute("src"); vid.load(); }
  if (bgm) { bgm.pause(); bgm.removeAttribute("src"); bgm.removeAttribute("data-src"); bgm.load(); }
  previewState = { items: [], idx: 0, title: "", audioOnly: false };
  document.getElementById("previewDock").classList.add("hidden");
  updatePlayingHighlights();
}
function previewBatchGroup(gIdx, startCIdx = 0) {
  const g = scannedGroups[gIdx];
  if (!g || !g.clips.length) return;
  if (_currentPlayingPath() && g.clips[startCIdx] && g.clips[startCIdx].path === _currentPlayingPath()) { closePreview(); return; }
  openPreviewPlaylist(g.clips.map(c => ({ path: c.path, name: c.name })), startCIdx, g.id, false);
}
function previewSingleClipPath(encodedPath, encodedName) {
  const path = decodeURIComponent(encodedPath);
  const name = encodedName ? decodeURIComponent(encodedName) : baseName(path);
  if (_currentPlayingPath() === path) { closePreview(); return; }
  openPreviewPlaylist([{ path, name }], 0, name, false);
}
function previewMusicTrack() {
  const p = (document.getElementById("musicPath") ? document.getElementById("musicPath").value : "").trim();
  if (!p) { alert("Chưa chọn file nhạc nền nào."); return; }
  if (!/\.(mp3|m4a|wav|aac|flac|ogg)$/i.test(p)) { alert("Đang chọn thư mục nhạc — bấm 'Đổi bài...' để chọn 1 file nhạc cụ thể."); return; }
  openPreviewPlaylist([{ path: p, name: baseName(p) }], 0, "Nhạc nền", true);
}
function previewSingleSequence() {
  const clips = singleClips.filter(Boolean).map(p => ({ path: p, name: baseName(p) }));
  if (!clips.length) { alert("Hãy chọn ít nhất 1 clip để nghe thử."); return; }
  openPreviewPlaylist(clips, 0, "Ghép lẻ 1→2→3", false);
}
let singleClips = ["", "", ""];
let lastOutputDir = "";
let defaultMusicPath = "";
let pollTimer = null;

function thumbUrl(path) {
  return "/api/thumb?path=" + encodeURIComponent(path) + "&v=" + scanNonce;
}

function joinPath(base, child) {
  const sep = base.includes("\\") ? "\\" : "/";
  return base.replace(/[\\/]+$/, "") + sep + child;
}
function baseName(p) {
  return p.split(/[\\/]/).pop() || p;
}
function dirName(p) {
  const m = p.match(/^(.*)[\\/][^\\/]+$/);
  return m ? m[1] : p;
}
function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}

const _ASYNC_PICKER_PATHS = new Set(["/api/pick_folder", "/api/pick_file", "/api/pick_videos", "/api/pick_audio", "/api/cgpt/pick_images"]);
async function _rawFetchJson(path, body = null) {
  const opts = body !== null
    ? { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) }
    : { method: "GET" };
  let lastErr = null;
  for (let attempt = 0; attempt < 2; attempt++) {
    try {
      const r = await fetch(path, opts);
      const data = await r.json();
      if (!r.ok) throw new Error(data.error || "Lỗi kết nối");
      return data;
    } catch (e) {
      lastErr = e;
      const msg = String((e && e.message) || e || "");
      const isNet = msg === "Load failed" || msg.includes("Failed to fetch") || msg.includes("NetworkError");
      if (isNet && attempt === 0) {
        await new Promise(res => setTimeout(res, 350));
        continue;
      }
      if (isNet) {
        throw new Error("Kết nối nội bộ tạm gián đoạn — hãy bấm thử lại 1 lần nữa nhé!");
      }
      throw e;
    }
  }
  throw lastErr;
}
async function api(path, body = null) {
  if (path === "/api/cgpt/status") {
    path = "/api/cgpt/status?engine=" + encodeURIComponent(typeof cgptEngine !== "undefined" ? cgptEngine : "chatgpt");
  } else if (path.startsWith("/api/cgpt/") && body && typeof body === "object" && !("engine" in body)) {
    body = { ...body, engine: (typeof cgptEngine !== "undefined" ? cgptEngine : "chatgpt") };
  }
  if (_ASYNC_PICKER_PATHS.has(path)) {
    const started = await _rawFetchJson("/api/picker/start", { endpoint: path, prompt: (body && body.prompt) || "" });
    const jid = started && started.job_id;
    if (!jid) return {};
    while (true) {
      await new Promise(res => setTimeout(res, 350));
      const st = await _rawFetchJson("/api/picker/poll", { job_id: jid });
      if (st && st.done) {
        if (st.error) throw new Error(st.error);
        return st.result || {};
      }
    }
  }
  return _rawFetchJson(path, body);
}

function switchTab(name) {
  const isImg = (name === "cgpt" || name === "flow");
  document.getElementById("tabBatch").classList.toggle("hidden", name !== "batch");
  document.getElementById("tabCGPT").classList.toggle("hidden", !isImg);
  document.getElementById("tabTele").classList.toggle("hidden", name !== "tele");
  document.getElementById("tabBatchBtn").classList.toggle("active", name === "batch");
  document.getElementById("tabCgptBtn").classList.toggle("active", name === "cgpt");
  const fb = document.getElementById("tabFlowBtn");
  if (fb) fb.classList.toggle("active", name === "flow");
  document.getElementById("tabTeleBtn").classList.toggle("active", name === "tele");
  const sc = document.getElementById("sharedMediaCard");
  if (sc) sc.classList.toggle("hidden", name !== "batch");
  if (isImg) { if (typeof setCgptEngine === "function") setCgptEngine(name === "flow" ? "flow" : "chatgpt"); startCgptStatusPolling(); }
  if (name === "tele") initTeleTab();
}

let defaultTeleOutDir = "";
function _updateDiskBadge(freeGb) {
  const db = document.getElementById("diskFreeBadge");
  if (!db || typeof freeGb !== "number" || freeGb < 0) return;
  if (freeGb < 1.5) { db.textContent = `🔴 💾 ${freeGb} GB`; db.style.color = "#fca5a5"; db.style.borderColor = "rgba(248,113,113,0.5)"; }
  else if (freeGb < 3.0) { db.textContent = `⚠ 💾 ${freeGb} GB`; db.style.color = "#fcd34d"; db.style.borderColor = "rgba(251,191,36,0.45)"; }
  else { db.textContent = `💾 ${freeGb} GB`; db.style.color = "#6ee7b7"; db.style.borderColor = ""; }
}
async function checkEnv() {
  try {
    const info = await api("/api/env");
    _updateDiskBadge(info.free_disk_gb);
    defaultMusicPath = info.default_music || "";
    defaultTeleOutDir = info.default_tele_out || "";
    const teleOutEl = document.getElementById("teleOutFolder");
    if (teleOutEl && defaultTeleOutDir && !teleOutEl.value.trim()) teleOutEl.value = defaultTeleOutDir;
    const savedKey = localStorage.getItem("ghepclip_music_set");
    if (!savedKey && defaultMusicPath && !document.getElementById("musicPath").value.trim()) {
      document.getElementById("musicPath").value = defaultMusicPath;
    }
    const pill = document.getElementById("envPill");
    if (info.ffmpeg) {
      pill.textContent = info.gpu ? `FFmpeg OK • ${info.gpu}` : "FFmpeg sẵn sàng • Windows";
      document.getElementById("ffmpegWarn").classList.add("hidden");
    } else {
      pill.textContent = "Thiếu FFmpeg";
      document.getElementById("ffmpegWarn").classList.remove("hidden");
    }
  } catch (e) {}
}
setInterval(() => { api("/api/env").then(i => _updateDiskBadge(i.free_disk_gb)).catch(() => {}); }, 35000);

let stagedClipsDir = "";
async function addSingleClips() {
  try {
    const r = await api("/api/pick_videos", { prompt: "Chọn 1 hoặc nhiều clip cần ghép (giữ Ctrl để chọn nhiều)" });
    const paths = (r && r.paths) || [];
    if (!paths.length) return;
    const srcEl = document.getElementById("srcFolder");
    const append = Boolean(stagedClipsDir && srcEl.value.trim() === stagedClipsDir);
    const st = await api("/api/stage_clips", { paths, append });
    stagedClipsDir = st.folder;
    srcEl.value = st.folder;
    const outEl = document.getElementById("outFolder");
    if (!append || !outEl.value.trim()) outEl.value = st.output_dir;
    await scanSrcFolder();
  } catch (e) { alert(e.message); }
}
async function clearAllMergeWorkspace() {
  if (!confirm("Xoá sạch danh sách bộ clip & kết quả ghép trên màn hình?\n\n✓ Video đã ghép và clip gốc vẫn GIỮ NGUYÊN trên máy.")) return;
  const srcEl = document.getElementById("srcFolder");
  try {
    await api("/api/job_clear", { clear_staged: Boolean(stagedClipsDir && srcEl.value.trim() === stagedClipsDir) });
  } catch (e) { alert(e.message); return; }
  scannedGroups = [];
  if (typeof scannedAllFiles !== "undefined") scannedAllFiles = [];
  selectedIds = new Set();
  selectedClipPaths.clear();
  lastClickedClip = null;
  lastScanMeta = { total_files: 0, group_by: (lastScanMeta && lastScanMeta.group_by) || "name" };
  lastOutputDir = "";
  srcEl.value = "";
  document.getElementById("outFolder").value = "";
  const card = document.getElementById("progressCard"); if (card) card.classList.add("hidden");
  const rows = document.getElementById("jobRows"); if (rows) rows.innerHTML = "";
  const lb = document.getElementById("logBox"); if (lb) lb.textContent = "";
  const sz = document.getElementById("splitDropZone"); if (sz) sz.classList.add("hidden");
  const sum = document.getElementById("scanSummary"); if (sum) { sum.textContent = "Chưa chọn thư mục"; sum.className = "pill"; }
  const list = document.getElementById("groupList");
  if (list) list.innerHTML = `<div class="empty-state" style="padding:72px 20px;"><div style="font-size:28px; margin-bottom:8px;">🎬</div>Bấm <b>📂 Chọn thư mục</b> hoặc <b>🎞️ Chọn từng clip</b> ở cột trái để bắt đầu lô mới.</div>`;
  updateBatchButton();
}

async function browseSrcFolder() {
  try {
    const r = await api("/api/pick_folder", { prompt: "Chọn thư mục chứa các clip cần ghép" });
    if (r.path) {
      document.getElementById("srcFolder").value = r.path;
      document.getElementById("outFolder").value = joinPath(r.path, "output_merged");
      await scanSrcFolder();
    }
  } catch (e) { alert(e.message); }
}

async function browseOutFolder() {
  try {
    const r = await api("/api/pick_folder", { prompt: "Chọn thư mục lưu video đã ghép" });
    if (r.path) {
      document.getElementById("outFolder").value = r.path;
      if (document.getElementById("srcFolder").value.trim()) await scanSrcFolder();
    }
  } catch (e) { alert(e.message); }
}

function onGroupByChange() {
  const mode = document.getElementById("groupBy").value;
  document.getElementById("visThreshold").classList.toggle("hidden", mode !== "visual");
  const fkWrap = document.getElementById("foodKeywordsWrap");
  if (fkWrap) fkWrap.classList.toggle("hidden", mode !== "food_name");
  if (document.getElementById("srcFolder").value.trim()) scanSrcFolder();
}
function saveFoodKeywordsAndScan() {
  const el = document.getElementById("foodKeywords");
  if (el) try { localStorage.setItem("ghepclip_food_keywords", el.value || ""); } catch (e) {}
  if (document.getElementById("srcFolder").value.trim()) scanSrcFolder();
}
function runVisualScanNow() {
  document.getElementById("groupBy").value = "visual";
  document.getElementById("visThreshold").classList.remove("hidden");
  const fkWrap = document.getElementById("foodKeywordsWrap"); if (fkWrap) fkWrap.classList.add("hidden");
  if (!document.getElementById("srcFolder").value.trim()) browseSrcFolder();
  else scanSrcFolder();
}
function runFoodScanNow() {
  document.getElementById("groupBy").value = "food";
  document.getElementById("visThreshold").classList.add("hidden");
  const fkWrap = document.getElementById("foodKeywordsWrap"); if (fkWrap) fkWrap.classList.add("hidden");
  if (!document.getElementById("srcFolder").value.trim()) browseSrcFolder();
  else scanSrcFolder();
}
function setBatchView(mode) {
  batchViewMode = (mode === "compact") ? "compact" : "cards";
  try { localStorage.setItem("ghepclip_batch_view", batchViewMode); } catch (e) {}
  const cBtn = document.getElementById("viewCardsBtn");
  const lBtn = document.getElementById("viewCompactBtn");
  if (cBtn) cBtn.classList.toggle("active", batchViewMode === "cards");
  if (lBtn) lBtn.classList.toggle("active", batchViewMode === "compact");
  if (scannedGroups.length) renderGroups(lastScanMeta);
}

async function scanSrcFolder() {
  const folder = document.getElementById("srcFolder").value.trim();
  const outDir = document.getElementById("outFolder").value.trim();
  const sortBy = document.getElementById("sortOrder") ? document.getElementById("sortOrder").value : "time";
  const groupBy = document.getElementById("groupBy") ? document.getElementById("groupBy").value : "name";
  const threshold = Number(document.getElementById("visThreshold") ? document.getElementById("visThreshold").value : 0.90);
  const fkEl = document.getElementById("foodKeywords");
  const foodKeywords = fkEl ? (fkEl.value || "").trim() : "";
  if (!folder) return;
  const summary = document.getElementById("scanSummary");
  const scanBtn = document.getElementById("scanBtn");
  const quickBtn = document.getElementById("quickVisBtn");
  const foodBtn = document.getElementById("quickFoodBtn");
  if (groupBy === "visual" || groupBy === "food") {
    summary.textContent = groupBy === "food" ? "🍜 Đang gom món ăn theo tên món & điểm ảnh..." : "🎨 Đang phân tích điểm ảnh & màu sắc...";
    summary.className = "pill run";
    if (scanBtn) scanBtn.disabled = true;
    if (quickBtn) quickBtn.disabled = true;
    if (foodBtn) foodBtn.disabled = true;
  }
  try {
    const data = await api("/api/scan", { folder, output_dir: outDir || null, sort_by: sortBy, group_by: groupBy, similarity_threshold: threshold, expected_clips: getSelectedClipCount(), focus_zone: currentCategory === "pants" ? "lower" : "full", food_keywords: foodKeywords });
    summary.className = "pill";
    document.getElementById("outFolder").value = data.output_dir;
    scanNonce = Date.now();
    scannedGroups = data.groups || [];
    lastScanMeta = { total_files: data.total_files || 0, group_by: data.group_by || groupBy };
    selectedIds = new Set(scannedGroups.filter(g => isGroupReadyForCategory(g)).map(g => g.id));
    renderGroups(data);
  } catch (e) {
    summary.className = "pill warn";
    alert(e.message);
  } finally {
    if (scanBtn) scanBtn.disabled = false;
    if (quickBtn) quickBtn.disabled = false;
    if (foodBtn) foodBtn.disabled = false;
  }
}

function renderGroups(data) {
  const list = document.getElementById("groupList");
  const rightScroll = document.getElementById("batchRightScroll");
  const prevRightScrollTop = rightScroll ? rightScroll.scrollTop : 0;
  const summary = document.getElementById("scanSummary");
  const totalFiles = (data && data.total_files != null) ? data.total_files : lastScanMeta.total_files;
  const gMode = (data && data.group_by) ? data.group_by : (lastScanMeta.group_by || "name");
  list.classList.toggle("compact-mode", batchViewMode === "compact");
  const splitZone = document.getElementById("splitDropZone");
  if (!scannedGroups.length) {
    summary.textContent = "Không thấy file video";
    if (splitZone) splitZone.classList.add("hidden");
    list.innerHTML = `<div class="empty-state">Không tìm thấy file .mp4 / .mov nào trong thư mục này.</div>`;
    updateBatchButton();
    return;
  }
  if (splitZone) splitZone.classList.remove("hidden");

  const reqMin = minRequiredClips();
  const readyCount = scannedGroups.filter(g => g.count >= reqMin).length;
  const incompleteCount = scannedGroups.filter(g => g.count < reqMin).length;
  summary.textContent = incompleteCount > 0 && currentCategory === "fashion"
    ? `${readyCount} bộ đủ 3 clip • ${incompleteCount} bộ thiếu clip (${totalFiles} clip)`
    : `${readyCount} bộ sẵn sàng (${totalFiles} clip)`;

  const prevScrollTop = list.scrollTop;
  list.innerHTML = scannedGroups.map((g, gIdx) => {
    const canMerge = g.count >= 2;
    const checked = selectedIds.has(g.id) ? "checked" : "";
    const disabled = canMerge ? "" : "disabled";
    let badge = "";
    const simTag = g.similarity_pct ? `<span class="badge extra" style="margin-right:4px;">🎨 ${g.similarity_pct}%</span>` : "";
    if (g.already_exists) badge = simTag + `<span class="badge exists">Đã ghép sẵn</span>`;
    else if (gMode === "food" && g.count >= 2) badge = simTag + `<span class="badge ready">🍜 Đủ ${g.count} clip</span>`;
    else if (g.count < reqMin) badge = `<span class="badge incomplete">Thiếu clip (${g.count}/${reqMin})</span>`;
    else if (g.count === reqMin) badge = simTag + `<span class="badge ready">Đủ ${reqMin} clip</span>`;
    else badge = simTag + `<span class="badge extra">${g.count} clip</span>`;

    if (batchViewMode === "compact") {
      const pills = g.clips.map((c, idx) =>
        `<span class="clip-pill" draggable="true" data-clip-path="${escapeHtml(c.path)}"
               ondragstart="onBatchClipDragStart(event,${gIdx},${idx})"
               ondragend="onAnyDragEnd(event)"
               ondragover="onBatchClipDragOver(event,${gIdx},${idx})"
               ondrop="onBatchClipDrop(event,${gIdx},${idx})"><b>${idx+1}</b>${escapeHtml(c.name)}${c.time_label ? ` <span style="font-size:10.5px;color:var(--muted);">(${c.time_label})</span>` : ""} <button class="rename-btn" title="Nghe thử" onclick="event.stopPropagation();previewBatchGroup(${gIdx},${idx})">🔊</button></span>`
      ).join("");
      _pruneSelectedClips();
      const selTotal = selectedClipPaths.size;
      const selInThis = g.clips.filter(c => selectedClipPaths.has(c.path)).length;
      const canDropMultiHere = selTotal > 0 && (selInThis < selTotal || g.clips.length === 0);
      const isHeldGroup = !!(heldClip && heldClip.kind === "group" && heldClip.gIdx === gIdx);
      const dropHeldBtnCompact = (heldClip && heldClip.kind === "group" && heldClip.gIdx !== gIdx)
        ? `<button class="drop-here-btn" onclick="dropHeldClipToGroup(${gIdx})">📥 Gộp cả bộ vào đây</button>`
        : (canDropMultiHere ? `<button class="drop-here-btn" onclick="dropHeldClipToGroup(${gIdx})">📥 Thả ${selTotal} clip vào đây</button>` : "");
      const splitThisBtnCompact = (selInThis > 0 && g.clips.length > selInThis)
        ? `<button class="small soft-warm" style="padding:4px 8px; font-size:11.5px; font-weight:700;" onclick="splitSelectedFromGroup(${gIdx})">✂️ Tách ${selInThis} clip → mục mới</button>`
        : `<button class="small" style="padding:4px 8px; font-size:11.5px;" onclick="createNewMergeGroup(${gIdx})">➕ Mục mới</button>`;
      return `
        <div class="group-item ${isHeldGroup ? "is-held-group" : ""}" ondragover="onBatchGroupDragOver(event,${gIdx})" ondrop="onBatchGroupDrop(event,${gIdx})">
          <input type="checkbox" ${checked} ${disabled} onchange="toggleGroup('${escapeHtml(g.id)}', this.checked)" />
          <div>
            <span class="group-drag-handle" draggable="true" title="Kéo cả cụm tên sản phẩm này thả vào bộ khác để gộp"
                  ondragstart="onBatchGroupDragStart(event,${gIdx})" ondragend="onAnyDragEnd(event)">
              <span class="group-grip">⋮⋮</span>
              <span class="group-name">${escapeHtml(g.id)}</span>
            </span>
            <button class="rename-btn" title="Đổi tên bộ" onclick="renameBatchGroup(${gIdx})">✎</button>
            <div style="font-size:11.5px; color:var(--muted);">→ ${escapeHtml(g.output_name)}</div>
          </div>
          <div class="clip-pills">${pills}</div>
          <div class="row" style="gap:6px; justify-content:flex-end;">
            ${dropHeldBtnCompact}
            ${splitThisBtnCompact}
            ${!g.clips.length ? `<button class="small danger" style="padding:4px 8px; font-size:11.5px;" onclick="removeEmptyMergeGroup(${gIdx})">🗑 Xoá mục</button>` : `<button class="small ${isHeldGroup ? "primary" : ""}" style="padding:4px 8px; font-size:11.5px;" onclick="toggleHoldGroup(${gIdx})">${isHeldGroup ? "✋ Đang giữ" : "✋ Gộp bộ"}</button>`}
            ${g.clips.length ? `<button class="small soft-matcha" style="padding:4px 9px; font-size:11.5px;" onclick="previewBatchGroup(${gIdx},0)">🔊 Nghe thử</button>` : ""}
            ${badge}
          </div>
        </div>
      `;
    }

    const cards = g.clips.map((c, idx) => {
      const isPlaying = (_currentPlayingPath() === c.path);
      const isHeld = selectedClipPaths.has(c.path);
      return `
      <div class="gv-clip ${isPlaying ? "now-playing" : ""} ${isHeld ? "is-held" : ""}" draggable="true" data-clip-path="${escapeHtml(c.path)}"
           title="Bấm vào ảnh để chọn nhiều clip cùng lúc (Shift+Click chọn dải) rồi kéo thả cả cụm sang mục khác • ${escapeHtml(c.name)}"
           onclick="onClipCardClick(event,${gIdx},${idx},false)"
           ondragstart="onBatchClipDragStart(event,${gIdx},${idx})"
           ondragend="onAnyDragEnd(event)"
           ondragover="onBatchClipDragOver(event,${gIdx},${idx})"
           ondrop="onBatchClipDrop(event,${gIdx},${idx})">
        <div class="gv-num">${isHeld ? "✓ " + (idx + 1) : (idx + 1)}</div>
        <div class="gv-actions">
          <button class="gv-act-btn hold ${isHeld ? "active" : ""}" title="${isHeld ? "Đang chọn clip này (bấm bỏ chọn)" : "Chọn clip này (chọn nhiều clip cùng lúc)"}" onclick="event.stopPropagation();onClipCardClick(event,${gIdx},${idx},true)">${isHeld ? "✓" : "✋"}</button>
          ${gIdx > 0 ? `<button class="gv-act-btn" title="Chuyển clip này lên bộ phía trên" onclick="event.stopPropagation();moveClipToAdjacentGroup(${gIdx},${idx},-1)">↑</button>` : ""}
          ${gIdx < scannedGroups.length - 1 ? `<button class="gv-act-btn" title="Chuyển clip này xuống bộ phía dưới" onclick="event.stopPropagation();moveClipToAdjacentGroup(${gIdx},${idx},1)">↓</button>` : ""}
          ${idx > 0 ? `<button class="gv-act-btn" onclick="event.stopPropagation();moveGroupClip(${gIdx},${idx},-1)">←</button>` : ""}
          ${idx < g.clips.length - 1 ? `<button class="gv-act-btn" onclick="event.stopPropagation();moveGroupClip(${gIdx},${idx},1)">→</button>` : ""}
          <button class="gv-act-btn del" onclick="event.stopPropagation();removeGroupClip(${gIdx},${idx})">✕</button>
        </div>
        <button class="gv-play-btn ${isPlaying ? "playing" : ""}" title="Nghe âm thanh clip này" onclick="event.stopPropagation();previewBatchGroup(${gIdx},${idx})">${isPlaying ? "🔊 Đang phát" : "🔊"}</button>
        <img class="gv-thumb" draggable="false" loading="lazy" src="${thumbUrl(c.path)}" alt="" />
        <div class="gv-cap">${escapeHtml(c.name)}</div>
      </div>
    `;
    }).join("");

    _pruneSelectedClips();
    const selTotal = selectedClipPaths.size;
    const selInThis = g.clips.filter(c => selectedClipPaths.has(c.path)).length;
    const canDropMultiHere = selTotal > 0 && (selInThis < selTotal || g.clips.length === 0);
    const isHeldGroup = !!(heldClip && heldClip.kind === "group" && heldClip.gIdx === gIdx);
    const dropHeldBtn = (heldClip && heldClip.kind === "group" && heldClip.gIdx !== gIdx)
      ? `<button class="drop-here-btn" onclick="dropHeldClipToGroup(${gIdx})">📥 Gộp cả bộ vào đây</button>`
      : (canDropMultiHere ? `<button class="drop-here-btn" onclick="dropHeldClipToGroup(${gIdx})">📥 Thả ${selTotal} clip vào mục này</button>` : "");
    const splitThisBtn = (selInThis > 0 && g.clips.length > selInThis)
      ? `<button class="small soft-warm" style="padding:4px 9px; font-size:11.5px; font-weight:700;" onclick="splitSelectedFromGroup(${gIdx})">✂️ Tách ${selInThis} clip → mục mới</button>`
      : `<button class="small" style="padding:4px 9px; font-size:11.5px;" onclick="createNewMergeGroup(${gIdx})">➕ Tạo mục mới</button>`;
    const emptyZoneHtml = !g.clips.length
      ? `<div style="grid-column:1/-1; padding:22px 16px; border:1.5px dashed rgba(110,231,183,0.4); border-radius:10px; text-align:center; color:#93c5fd; font-size:12.5px; background:rgba(15,23,42,0.45);">📥 <b>Mục mới đang trống</b> — Bấm chọn nhiều clip ở mục khác rồi kéo thả cả cụm vào đây (hoặc bấm <b>📥 Thả clip vào mục này</b> ở góc phải trên)</div>`
      : "";

    return `
      <div class="group-visual-card ${isHeldGroup ? "is-held-group" : ""}" ondragover="onBatchGroupDragOver(event,${gIdx})" ondrop="onBatchGroupDrop(event,${gIdx})">
        <div class="group-visual-head">
          <div class="group-visual-left">
            <input type="checkbox" ${checked} ${disabled} onchange="toggleGroup('${escapeHtml(g.id)}', this.checked)" />
            <div style="display:flex; align-items:center; flex-wrap:wrap; gap:2px;">
              <span class="group-drag-handle" draggable="true" title="Kéo cả cụm tên sản phẩm này thả vào bộ khác để gộp"
                    ondragstart="onBatchGroupDragStart(event,${gIdx})" ondragend="onAnyDragEnd(event)">
                <span class="group-grip">⋮⋮</span>
                <span class="group-name" style="font-size:14px;">${escapeHtml(g.id)}</span>
              </span>
              <button class="rename-btn" title="Đổi tên file xuất" onclick="renameBatchGroup(${gIdx})">✎</button>
              <span style="font-size:11.5px; color:var(--muted); margin-left:4px;">→ ${escapeHtml(g.output_name)}</span>
            </div>
          </div>
          <div class="row" style="gap:7px; flex-wrap:wrap;">
            ${dropHeldBtn}
            ${splitThisBtn}
            ${!g.clips.length ? `<button class="small danger" style="padding:4px 9px; font-size:11.5px;" onclick="removeEmptyMergeGroup(${gIdx})">🗑 Xoá mục trống</button>` : `<button class="small ${isHeldGroup ? "primary" : ""}" style="padding:4px 9px; font-size:11.5px;" onclick="toggleHoldGroup(${gIdx})">${isHeldGroup ? "✋ Đang giữ cả bộ" : "✋ Gộp bộ"}</button>`}
            ${g.clips.length ? `<button class="small soft-matcha" style="padding:4px 10px; font-size:11.5px;" onclick="previewBatchGroup(${gIdx},0)">🔊 Nghe thử ${g.clips.length > 1 ? "1→" + g.clips.length : ""}</button>` : ""}
            ${badge}
          </div>
        </div>
        <div class="group-visual-grid">${cards || emptyZoneHtml}</div>
      </div>
    `;
  }).join("");

  list.scrollTop = prevScrollTop;
  if (rightScroll) rightScroll.scrollTop = prevRightScrollTop;
  syncHoldDockUI();
  const readyGroups = scannedGroups.filter(g => isGroupReadyForCategory(g));
  document.getElementById("selectAll").checked = readyGroups.length > 0 && readyGroups.every(g => selectedIds.has(g.id));
  updateBatchButton();
}

function _refreshGroupMeta(g) {
  g.count = g.clips.length;
  const exp = minRequiredClips();
  if (currentCategory === "food" || lastScanMeta.group_by === "food" || lastScanMeta.group_by === "food_name") {
    g.expected_clips = Math.max(2, g.count);
    g.status_hint = g.count >= 2 ? "ready" : "incomplete";
  } else {
    g.expected_clips = exp;
    g.status_hint = g.count === exp ? "ready" : (g.count > exp ? "extra" : "incomplete");
  }
  if (g.count < exp) selectedIds.delete(g.id);
}
function renameBatchGroup(gIdx) {
  const g = scannedGroups[gIdx];
  if (!g) return;
  const next = prompt("Đặt tên mới cho bộ video này (không cần gõ .mp4):", g.id);
  if (!next || !next.trim()) return;
  const clean = next.trim().replace(/[\\/:*?"<>|]+/g, "_").replace(/\.mp4$/i, "");
  if (!clean) return;
  const wasSelected = selectedIds.has(g.id);
  selectedIds.delete(g.id);
  g.id = clean;
  g.output_name = clean + ".mp4";
  if (wasSelected && g.count >= 2) selectedIds.add(g.id);
  renderGroups(lastScanMeta);
}
function clearDragHighlights() {
  document.querySelectorAll(".drag-over-group").forEach(el => el.classList.remove("drag-over-group"));
  document.querySelectorAll(".drag-over-clip").forEach(el => el.classList.remove("drag-over-clip"));
  document.querySelectorAll(".is-dragging").forEach(el => el.classList.remove("is-dragging"));
  const sz = document.getElementById("splitDropZone");
  if (sz) { sz.classList.remove("dragging-active"); sz.classList.remove("drag-over-new"); }
}
function stopDragAutoScroll() {
  dragPointerY = null;
  if (dragAutoScrollRaf) { cancelAnimationFrame(dragAutoScrollRaf); dragAutoScrollRaf = null; }
  const gl = document.getElementById("groupList");
  if (gl) gl.classList.remove("is-drag-scrolling");
}
function _dragAutoScrollStep() {
  if (!dragState) { stopDragAutoScroll(); return; }
  if (dragPointerY != null) {
    const y = dragPointerY;
    const candidates = [document.getElementById("batchRightScroll"), document.getElementById("groupList")];
    let scrolledInner = false;
    for (const sc of candidates) {
      if (!sc || sc.scrollHeight <= sc.clientHeight + 4) continue;
      const rect = sc.getBoundingClientRect();
      const edge = Math.min(140, Math.max(80, rect.height * 0.22));
      if (y < rect.top + edge) {
        const ratio = Math.min(2.0, (rect.top + edge - y) / edge);
        const before = sc.scrollTop;
        sc.scrollTop -= Math.round(8 + 26 * ratio);
        if (sc.scrollTop !== before) { scrolledInner = true; break; }
      } else if (y > rect.bottom - edge) {
        const ratio = Math.min(2.0, (y - (rect.bottom - edge)) / edge);
        const before = sc.scrollTop;
        sc.scrollTop += Math.round(8 + 26 * ratio);
        if (sc.scrollTop !== before) { scrolledInner = true; break; }
      }
    }
    const vh = window.innerHeight || 800;
    if (!scrolledInner) {
      if (y < 95) window.scrollBy({ top: -Math.round(8 + 20 * Math.min(1.5, (95 - y) / 95)), behavior: "instant" });
      else if (y > vh - 95) window.scrollBy({ top: Math.round(8 + 20 * Math.min(1.5, (y - (vh - 95)) / 95)), behavior: "instant" });
    }
  }
  dragAutoScrollRaf = requestAnimationFrame(_dragAutoScrollStep);
}
function startDragAutoScroll() {
  const gl = document.getElementById("groupList");
  if (gl) gl.classList.add("is-drag-scrolling");
  if (!dragAutoScrollRaf) dragAutoScrollRaf = requestAnimationFrame(_dragAutoScrollStep);
}
document.addEventListener("dragover", (ev) => {
  if (!dragState) return;
  if (typeof ev.clientY === "number" && ev.clientY > 0) dragPointerY = ev.clientY;
  ev.preventDefault();
}, true);
document.addEventListener("drag", (ev) => {
  if (!dragState) return;
  if (typeof ev.clientY === "number" && ev.clientY > 0) dragPointerY = ev.clientY;
}, true);
document.addEventListener("drop", () => { stopDragAutoScroll(); }, true);
document.addEventListener("dragend", () => { stopDragAutoScroll(); }, true);
document.addEventListener("keydown", (ev) => { if (ev.key === "Escape" && (heldClip || selectedClipPaths.size)) cancelHoldClip(); });
function syncHoldDockUI() {
  const dock = document.getElementById("holdDock");
  if (!dock) return;
  _pruneSelectedClips();
  const splitBtn = document.getElementById("holdDockSplitBtn");
  if (heldClip && heldClip.kind === "group") {
    const g = scannedGroups[heldClip.gIdx];
    if (!g || !g.clips.length) { heldClip = null; dock.classList.add("hidden"); return; }
    document.getElementById("holdDockThumb").src = thumbUrl(g.clips[0].path);
    document.getElementById("holdDockTitle").textContent = `✋ Đang giữ CẢ BỘ: ${g.id} (${g.clips.length} clip)`;
    if (splitBtn) splitBtn.classList.add("hidden");
    dock.classList.remove("hidden");
    return;
  }
  const selList = _getSelectedClipsOrdered();
  if (!selList.length) {
    dock.classList.add("hidden");
    return;
  }
  document.getElementById("holdDockThumb").src = thumbUrl(selList[0].clip.path);
  document.getElementById("holdDockTitle").textContent = selList.length > 1
    ? `✋ Đang chọn ${selList.length} clip (kéo 1 tấm là đi cả ${selList.length} tấm!)`
    : `✋ Đang chọn: ${selList[0].clip.name} (bấm thêm ảnh khác để chọn nhiều tấm)`;
  if (splitBtn) {
    splitBtn.classList.remove("hidden");
    splitBtn.textContent = selList.length > 1 ? `➕ Tách ${selList.length} clip → mục mới` : "➕ Tách mục mới";
  }
  dock.classList.remove("hidden");
}
function toggleHoldClip(gIdx, cIdx) {
  onClipCardClick(null, gIdx, cIdx, true);
}
function toggleHoldGroup(gIdx) {
  selectedClipPaths.clear();
  heldClip = (heldClip && heldClip.kind === "group" && heldClip.gIdx === gIdx) ? null : { kind: "group", gIdx };
  renderGroups(lastScanMeta);
}
function cancelHoldClip() {
  heldClip = null;
  selectedClipPaths.clear();
  lastClickedClip = null;
  renderGroups(lastScanMeta);
}
function _applyBatchGroupMerge(srcGIdx, dstGIdx) {
  if (srcGIdx === dstGIdx) return;
  const srcGroup = scannedGroups[srcGIdx];
  const dstGroup = scannedGroups[dstGIdx];
  if (!srcGroup || !dstGroup || !srcGroup.clips.length) return;
  dstGroup.is_manual_empty = false;
  dstGroup.clips.push(...srcGroup.clips);
  _refreshGroupMeta(dstGroup);
  if (isGroupReadyForCategory(dstGroup)) selectedIds.add(dstGroup.id);
  selectedIds.delete(srcGroup.id);
  scannedGroups.splice(srcGIdx, 1);
  renderGroups(lastScanMeta);
}
function dropHeldClipToGroup(targetGIdx) {
  if (heldClip && heldClip.kind === "group") {
    const held = heldClip;
    heldClip = null;
    _applyBatchGroupMerge(held.gIdx, targetGIdx);
    return;
  }
  const selList = _getSelectedClipsOrdered();
  if (!selList.length) return;
  _transferClipPathsToGroup(selList.map(x => x.clip.path), targetGIdx, null);
}
function splitHeldClipToNewGroup() {
  const selList = _getSelectedClipsOrdered();
  if (!selList.length) return;
  _splitClipPathsToNewGroup(selList.map(x => x.clip.path), "", selList[0].group);
}
function autoScrollGroupList(ev) {
  if (!dragState) return;
  if (typeof ev.clientY === "number" && ev.clientY > 0) dragPointerY = ev.clientY;
}
function onBatchClipDragStart(ev, gIdx, cIdx) {
  if (ev.target && ev.target.closest && ev.target.closest("button")) { ev.preventDefault(); return; }
  const g = scannedGroups[gIdx];
  const c = g && g.clips[cIdx];
  if (!c) return;
  if (heldClip && heldClip.kind === "group") heldClip = null;
  _pruneSelectedClips();
  const paths = (selectedClipPaths.has(c.path) && selectedClipPaths.size > 1)
    ? _getSelectedClipsOrdered().map(x => x.clip.path)
    : [c.path];
  dragState = { source: "batch", kind: paths.length > 1 ? "multiclip" : "clip", gIdx, cIdx, paths };
  dragPointerY = ev.clientY || null;
  ev.dataTransfer.effectAllowed = "move";
  try { ev.dataTransfer.setData("text/plain", `batch:${gIdx}:${cIdx}:${paths.length}`); } catch (e) {}
  if (paths.length > 1) {
    const pSet = new Set(paths);
    document.querySelectorAll(".gv-clip").forEach(el => {
      if (pSet.has(el.getAttribute("data-clip-path"))) el.classList.add("is-dragging");
    });
  } else {
    ev.currentTarget.classList.add("is-dragging");
  }
  const sz = document.getElementById("splitDropZone");
  if (sz) sz.classList.add("dragging-active");
  startDragAutoScroll();
}
function onBatchGroupDragStart(ev, gIdx) {
  heldClip = null;
  selectedClipPaths.clear();
  syncHoldDockUI();
  dragState = { source: "batch", kind: "group", gIdx };
  dragPointerY = ev.clientY || null;
  ev.dataTransfer.effectAllowed = "move";
  try { ev.dataTransfer.setData("text/plain", `group:${gIdx}`); } catch (e) {}
  const card = ev.currentTarget.closest(".group-visual-card, .group-item");
  if (card) card.classList.add("is-dragging");
  startDragAutoScroll();
}
function onAnyDragEnd() {
  dragState = null;
  stopDragAutoScroll();
  clearDragHighlights();
}
function onBatchGroupDragOver(ev) {
  if (!dragState) return;
  if (typeof ev.clientY === "number" && ev.clientY > 0) dragPointerY = ev.clientY;
  ev.preventDefault();
  ev.dataTransfer.dropEffect = "move";
  document.querySelectorAll(".drag-over-group").forEach(el => { if (el !== ev.currentTarget) el.classList.remove("drag-over-group"); });
  ev.currentTarget.classList.add("drag-over-group");
}
function moveClipToAdjacentGroup(gIdx, cIdx, delta) {
  const dstGIdx = gIdx + delta;
  if (dstGIdx < 0 || dstGIdx >= scannedGroups.length) return;
  _applyBatchClipTransfer(gIdx, cIdx, dstGIdx, null);
}
function onBatchClipDragOver(ev) {
  if (!dragState) return;
  if (typeof ev.clientY === "number" && ev.clientY > 0) dragPointerY = ev.clientY;
  ev.preventDefault();
  ev.stopPropagation();
  ev.dataTransfer.dropEffect = "move";
  document.querySelectorAll(".drag-over-clip").forEach(el => { if (el !== ev.currentTarget) el.classList.remove("drag-over-clip"); });
  ev.currentTarget.classList.add("drag-over-clip");
  const card = ev.currentTarget.closest(".group-visual-card, .group-item");
  document.querySelectorAll(".drag-over-group").forEach(el => { if (el !== card) el.classList.remove("drag-over-group"); });
  if (card) card.classList.add("drag-over-group");
}
function _applyBatchClipTransfer(srcGIdx, srcCIdx, dstGIdx, dstCIdx) {
  const srcGroup = scannedGroups[srcGIdx];
  const dstGroup = scannedGroups[dstGIdx];
  if (!srcGroup || !dstGroup || srcCIdx < 0 || srcCIdx >= srcGroup.clips.length) return;
  if (srcGIdx === dstGIdx) {
    let targetIdx = (dstCIdx == null) ? srcGroup.clips.length - 1 : dstCIdx;
    if (targetIdx === srcCIdx) return;
    const [moved] = srcGroup.clips.splice(srcCIdx, 1);
    srcGroup.clips.splice(Math.min(srcGroup.clips.length, targetIdx), 0, moved);
    renderGroups(lastScanMeta);
    return;
  }
  const [moved] = srcGroup.clips.splice(srcCIdx, 1);
  const insertAt = (dstCIdx == null) ? dstGroup.clips.length : Math.min(dstGroup.clips.length, dstCIdx);
  dstGroup.clips.splice(insertAt, 0, moved);
  _refreshGroupMeta(dstGroup);
  if (isGroupReadyForCategory(dstGroup)) selectedIds.add(dstGroup.id);
  if (srcGroup.clips.length === 0) { selectedIds.delete(srcGroup.id); scannedGroups.splice(srcGIdx, 1); }
  else _refreshGroupMeta(srcGroup);
  renderGroups(lastScanMeta);
}
function onBatchClipDrop(ev, targetGIdx, targetCIdx) {
  if (!dragState || (dragState.source && dragState.source !== "batch")) return;
  ev.preventDefault();
  ev.stopPropagation();
  const st = dragState;
  dragState = null;
  stopDragAutoScroll();
  clearDragHighlights();
  if (st.kind === "group") {
    _applyBatchGroupMerge(st.gIdx, targetGIdx);
  } else if (st.paths && st.paths.length > 1) {
    _transferClipPathsToGroup(st.paths, targetGIdx, targetCIdx);
  } else {
    selectedClipPaths.clear();
    _applyBatchClipTransfer(st.gIdx, st.cIdx, targetGIdx, targetCIdx);
  }
}
function onBatchGroupDrop(ev, targetGIdx) {
  if (!dragState || (dragState.source && dragState.source !== "batch")) return;
  ev.preventDefault();
  ev.stopPropagation();
  const st = dragState;
  dragState = null;
  stopDragAutoScroll();
  clearDragHighlights();
  if (st.kind === "group") {
    _applyBatchGroupMerge(st.gIdx, targetGIdx);
  } else if (st.paths && st.paths.length > 1) {
    _transferClipPathsToGroup(st.paths, targetGIdx, null);
  } else {
    selectedClipPaths.clear();
    _applyBatchClipTransfer(st.gIdx, st.cIdx, targetGIdx, null);
  }
}
function onSplitZoneDragOver(ev) {
  if (!dragState || (dragState.source && dragState.source !== "batch") || dragState.kind === "group") return;
  ev.preventDefault();
  ev.dataTransfer.dropEffect = "move";
  ev.currentTarget.classList.add("drag-over-new");
}
function onSplitZoneDragLeave(ev) {
  ev.currentTarget.classList.remove("drag-over-new");
}
function onSplitZoneDrop(ev) {
  if (!dragState || (dragState.source && dragState.source !== "batch") || dragState.kind === "group") return;
  ev.preventDefault();
  ev.stopPropagation();
  const st = dragState;
  dragState = null;
  stopDragAutoScroll();
  clearDragHighlights();
  const paths = (st.paths && st.paths.length) ? st.paths : ((scannedGroups[st.gIdx] && scannedGroups[st.gIdx].clips[st.cIdx]) ? [scannedGroups[st.gIdx].clips[st.cIdx].path] : []);
  if (!paths.length) return;
  _splitClipPathsToNewGroup(paths, "", scannedGroups[st.gIdx] || null);
}
function moveGroupClip(gIdx, cIdx, delta) {
  const g = scannedGroups[gIdx];
  const target = cIdx + delta;
  if (!g || target < 0 || target >= g.clips.length) return;
  [g.clips[cIdx], g.clips[target]] = [g.clips[target], g.clips[cIdx]];
  renderGroups(lastScanMeta);
}
function removeGroupClip(gIdx, cIdx) {
  const g = scannedGroups[gIdx];
  if (!g) return;
  g.clips.splice(cIdx, 1);
  if (g.clips.length === 0) { selectedIds.delete(g.id); scannedGroups.splice(gIdx, 1); }
  else _refreshGroupMeta(g);
  renderGroups(lastScanMeta);
}

function toggleGroup(id, checked) {
  if (checked) selectedIds.add(id); else selectedIds.delete(id);
  updateBatchButton();
}

function toggleSelectAll(checked) {
  selectedIds.clear();
  if (checked) scannedGroups.filter(g => isGroupReadyForCategory(g)).forEach(g => selectedIds.add(g.id));
  renderGroups(lastScanMeta);
}

function _fmtDurVi(sec) {
  sec = Math.max(0, Math.round(Number(sec) || 0));
  const h = Math.floor(sec / 3600), m = Math.floor((sec % 3600) / 60);
  if (h > 0) return `${h} giờ ${m} phút`;
  if (m > 0) return `${m} phút`;
  return `${sec} giây`;
}
const _teleDoneSamples = [];
function _teleEtaText(s) {
  const items = s.items || [];
  const remain = items.filter(it => it.status !== "done" && it.status !== "skipped").length;
  const nowS = Date.now() / 1000;
  const doneNow = (Number(s.succeeded) || 0) + (Number(s.skipped) || 0);
  if (_teleDoneSamples.length && doneNow < _teleDoneSamples[0][1]) _teleDoneSamples.length = 0;
  const lastS = _teleDoneSamples[_teleDoneSamples.length - 1];
  if (!lastS || lastS[1] !== doneNow) _teleDoneSamples.push([nowS, doneNow]);
  while (_teleDoneSamples.length > 40) _teleDoneSamples.shift();
  let per = 0;
  if (_teleDoneSamples.length >= 4) {
    const a = _teleDoneSamples[0], b = _teleDoneSamples[_teleDoneSamples.length - 1];
    if (b[1] > a[1]) per = (b[0] - a[0]) / (b[1] - a[1]);
  }
  if (!per) {
    const el = items.filter(it => it.status === "done" && Number(it.elapsed_sec) > 0).slice(-12).map(it => Number(it.elapsed_sec));
    if (el.length) per = el.reduce((x, y) => x + y, 0) / el.length + Math.max(2, Number(s.delay_sec) || 4) + 8;
  }
  let txt = `⏱ Đã chạy ${_fmtDurVi(s.elapsed_sec)}`;
  if (remain > 0) {
    if (s.paused) txt += ` • Còn ${remain} clip (đang tạm dừng)`;
    else if (!per) txt += ` • Còn ${remain} clip • đang đo tốc độ để dự kiến giờ xong...`;
    else {
      const etaSec = per * remain;
      const fin = new Date(Date.now() + etaSec * 1000);
      const hhmm = fin.toLocaleTimeString("vi-VN", { hour: "2-digit", minute: "2-digit" });
      const dayTag = fin.toDateString() !== new Date().toDateString() ? " ngày mai" : "";
      txt += ` • Còn ${remain} clip (~${Math.round(per)}s/clip) • 🏁 Dự kiến xong sau ~${_fmtDurVi(etaSec)} (khoảng ${hhmm}${dayTag})`;
    }
  }
  if (!s.paused && s.pause_reason) txt += ` • ${s.pause_reason}`;
  return txt;
}
function updateBatchButton() {
  const hasGroups = Boolean(typeof scannedGroups !== "undefined" && scannedGroups && scannedGroups.length);
  const topClr = document.getElementById("clearAllTopBtn"); if (topClr) topClr.classList.toggle("hidden", !hasGroups);
  const topNew = document.getElementById("newGroupTopBtn"); if (topNew) topNew.classList.toggle("hidden", !hasGroups);
  const btn = document.getElementById("startBatchBtn");
  if (!btn || mergeWasRunning) return;
  const n = selectedIds.size;
  btn.classList.remove("btn-running-red");
  btn.disabled = n === 0;
  btn.textContent = n > 0 ? `▶ Bắt đầu ghép ${n} bộ clip` : "▶ Bắt đầu ghép hàng loạt";
}

function updateMusicVolLabel() {
  const v = Number(document.getElementById("musicVol").value || 5);
  let hint = v <= 10 ? "rất nhỏ, rõ thoại" : (v <= 25 ? "nhẹ nhàng" : (v <= 50 ? "vừa phải" : "nhạc to"));
  document.getElementById("musicVolLabel").textContent = `${v}% (${hint})`;
  try { localStorage.setItem("ghepclip_music_vol", String(v)); } catch (e) {}
  syncPreviewBgm();
}
function saveMusicPath() {
  try {
    localStorage.setItem("ghepclip_music_path", (document.getElementById("musicPath").value || "").trim());
    localStorage.setItem("ghepclip_music_set", "1");
  } catch (e) {}
}
function useDefaultMusic() {
  if (!defaultMusicPath) { alert("Chưa có file nhạc mặc định."); return; }
  document.getElementById("musicPath").value = defaultMusicPath;
  document.getElementById("musicVol").value = "5";
  saveMusicPath();
  updateMusicVolLabel();
}
let currentCategory = "fashion";
function updatePresetButtons() {
  const fBtn = document.getElementById("presetFashionBtn");
  const pBtn = document.getElementById("presetPantsBtn");
  const dBtn = document.getElementById("presetFoodBtn");
  const hint = document.getElementById("presetHint");
  const hookRow = document.getElementById("foodHookRow");
  const musicWrap = document.getElementById("musicControlsWrap");
  const musicVolWrap = document.getElementById("musicVolWrap");
  const foodSilentBanner = document.getElementById("foodSilentBanner");
  const quickFoodBtn = document.getElementById("quickFoodBtn");
  const isFashion = (currentCategory === "fashion");
  const isPants = (currentCategory === "pants");
  const isFood = (currentCategory === "food");
  if (hookRow) hookRow.classList.add("hidden");
  if (musicWrap) musicWrap.classList.toggle("hidden", isFood);
  if (musicVolWrap) musicVolWrap.classList.toggle("hidden", isFood);
  if (foodSilentBanner) foodSilentBanner.classList.toggle("hidden", !isFood);
  if (quickFoodBtn) quickFoodBtn.classList.toggle("hidden", !isFood);
  if (!isFood) document.getElementById("bestHookFirst").checked = false;
  if (fBtn) fBtn.className = isFashion ? "preset-pill active-matcha" : "preset-pill";
  if (pBtn) pBtn.className = isPants ? "preset-pill active-matcha" : "preset-pill";
  if (dBtn) dBtn.className = isFood ? "preset-pill active-warm" : "preset-pill";
  if (hint) hint.textContent = isFashion ? "Chế độ Thời trang — 3 clip/bộ, tốc độ 1x, giữ nguyên thứ tự voice & nhạc nền 5%." : (isPants ? "Chế độ Quần — 2 clip/bộ, tốc độ 1x, giữ nguyên thứ tự voice 1-2 & nhạc nền 5%." : "Chế độ Đồ ăn — tua nhẹ 1.4x, xuất video im lặng (tự lồng tiếng sau) & đẩy cảnh cuốn nhất lên #1.");
  const counter = document.getElementById("heroCounter");
  if (counter) counter.textContent = isFashion ? "MODE: FASHION (3 CLIPS) • 1X • AUDIO + 5% BGM" : (isPants ? "MODE: PANTS (2 CLIPS) • 1X • AUDIO + 5% BGM" : "MODE: FOOD 1.4X • SILENT • HOOK #1");
  syncPreviewBgm();
}
function applyPreset(kind) {
  const prev = currentCategory;
  currentCategory = kind;
  const grpSel = document.getElementById("groupBy");
  const visThr = document.getElementById("visThreshold");
  if (kind === "fashion" || kind === "pants") {
    document.getElementById("clipSpeed").value = "1";
    document.getElementById("bestHookFirst").checked = false;
    document.getElementById("muteOrig").checked = false;
    setSelectedClipCount(kind === "pants" ? 2 : 3, false);
    if (grpSel && grpSel.value === "food") {
      grpSel.value = "name";
      if (visThr) visThr.classList.add("hidden");
    }
  } else if (kind === "food") {
    document.getElementById("clipSpeed").value = "1.4";
    document.getElementById("bestHookFirst").checked = true;
    document.getElementById("muteOrig").checked = true;
    if (grpSel) {
      grpSel.value = "food";
      if (visThr) visThr.classList.add("hidden");
    }
  }
  saveSpeedOpts();
  if (prev !== kind && document.getElementById("srcFolder").value.trim()) scanSrcFolder();
}
function saveSpeedOpts() {
  try {
    localStorage.setItem("ghepclip_cat_v34", currentCategory);
    localStorage.setItem("ghepclip_speed", document.getElementById("clipSpeed").value);
    localStorage.setItem("ghepclip_mute_orig", document.getElementById("muteOrig").checked ? "1" : "0");
    const trimEl = document.getElementById("trimTail");
    if (trimEl) localStorage.setItem("ghepclip_trim_tail", trimEl.checked ? "1" : "0");
    localStorage.setItem("ghepclip_best_hook", (currentCategory === "food" && document.getElementById("bestHookFirst").checked) ? "1" : "0");
  } catch (e) {}
  updatePresetButtons();
}
function loadSavedMusic() {
  try {
    const p = localStorage.getItem("ghepclip_music_path");
    const v = localStorage.getItem("ghepclip_music_vol");
    if (p) document.getElementById("musicPath").value = p;
    if (v) document.getElementById("musicVol").value = v;
    const savedCat = localStorage.getItem("ghepclip_cat_v34");
    const savedClipCnt = localStorage.getItem("ghepclip_clip_count");
    if (savedClipCnt === "2" || savedClipCnt === "3") {
      const cSel = document.getElementById("clipCountSelect");
      if (cSel) cSel.value = savedClipCnt;
    }
    const savedView = localStorage.getItem("ghepclip_batch_view");
    if (savedView === "compact" || savedView === "cards") {
      batchViewMode = savedView;
      const cBtn = document.getElementById("viewCardsBtn");
      const lBtn = document.getElementById("viewCompactBtn");
      if (cBtn) cBtn.classList.toggle("active", batchViewMode === "cards");
      if (lBtn) lBtn.classList.toggle("active", batchViewMode === "compact");
    }
    const grpSel = document.getElementById("groupBy");
    if (savedCat === "food") {
      currentCategory = "food";
      document.getElementById("clipSpeed").value = localStorage.getItem("ghepclip_speed") || "1.4";
      document.getElementById("bestHookFirst").checked = localStorage.getItem("ghepclip_best_hook") !== "0";
      document.getElementById("muteOrig").checked = localStorage.getItem("ghepclip_mute_orig") !== "0";
      if (grpSel) grpSel.value = "food";
    } else if (savedCat === "pants") {
      currentCategory = "pants";
      document.getElementById("clipSpeed").value = "1";
      document.getElementById("bestHookFirst").checked = false;
      document.getElementById("muteOrig").checked = false;
    } else {
      currentCategory = "fashion";
      document.getElementById("clipSpeed").value = "1";
      document.getElementById("bestHookFirst").checked = false;
      document.getElementById("muteOrig").checked = false;
    }
    const trimEl = document.getElementById("trimTail");
    if (trimEl) trimEl.checked = (localStorage.getItem("ghepclip_trim_tail") !== "0");
  } catch (e) {}
  updateMusicVolLabel();
  updatePresetButtons();
}
function getMusicOptions() {
  const isFood = (currentCategory === "food");
  return {
    music_path: isFood ? "" : (document.getElementById("musicPath").value || "").trim(),
    music_volume: Number(document.getElementById("musicVol").value || 5) / 100.0,
    speed: Number(document.getElementById("clipSpeed") ? document.getElementById("clipSpeed").value : 1),
    mute_original: isFood ? true : Boolean(document.getElementById("muteOrig") && document.getElementById("muteOrig").checked),
    best_hook_first: false,
    trim_tail: !isFood && Boolean(document.getElementById("trimTail") && document.getElementById("trimTail").checked),
  };
}
async function browseMusicFile() {
  try {
    const r = await api("/api/pick_audio", { prompt: "Chọn file nhạc nền (.mp3, .m4a, .wav)" });
    if (r.path) { document.getElementById("musicPath").value = r.path; saveMusicPath(); }
  } catch (e) { alert(e.message); }
}
async function browseMusicFolder() {
  try {
    const r = await api("/api/pick_folder", { prompt: "Chọn thư mục chứa nhạc nền (mỗi video tự lấy 1 bài)" });
    if (r.path) { document.getElementById("musicPath").value = r.path; saveMusicPath(); }
  } catch (e) { alert(e.message); }
}
function clearMusic() { document.getElementById("musicPath").value = ""; saveMusicPath(); }

async function startBatchMerge() {
  const outDir = document.getElementById("outFolder").value.trim();
  const mode = document.getElementById("batchMode").value;
  const lowPriority = document.getElementById("batchLowPrio").checked;
  const skipExisting = document.getElementById("batchSkipExisting").checked;

  const items = scannedGroups
    .filter(g => selectedIds.has(g.id) && g.count >= 2)
    .map(g => ({ id: g.id, clips: g.clips.map(c => c.path), output_name: g.output_name }));

  if (!items.length) return;
  try {
    await api("/api/start", { items, output_dir: outDir, mode, low_priority: lowPriority, skip_existing: skipExisting, ...getMusicOptions() });
    startPolling();
  } catch (e) { alert(e.message); }
}

function renderSingleSlots() {
  document.getElementById("singleSlots").innerHTML = singleClips.map((p, idx) => `
    <div class="slot">
      <div class="slot-num">Clip ${idx + 1}</div>
      <div class="slot-path ${p ? "" : "empty"}" title="${escapeHtml(p)}">${escapeHtml(p ? baseName(p) : "Chưa chọn file...")}</div>
      <div class="row" style="gap:6px;">
        <button class="small soft-matcha" onclick="previewSingleClipPath('${encodeURIComponent(p)}','${encodeURIComponent(baseName(p))}')" ${p ? "" : "disabled"}>🔊</button>
        <button class="small" onclick="pickSingleClip(${idx})">Chọn file...</button>
        <button class="small" onclick="moveSingle(${idx}, -1)" ${idx === 0 ? "disabled" : ""}>↑</button>
        <button class="small" onclick="moveSingle(${idx}, 1)" ${idx === singleClips.length - 1 ? "disabled" : ""}>↓</button>
        <button class="small" onclick="clearSingle(${idx})" ${p ? "" : "disabled"}>✕</button>
      </div>
    </div>
  `).join("");
}

async function pickSingleClip(idx) {
  try {
    const r = await api("/api/pick_file", { prompt: `Chọn Clip ${idx + 1}` });
    if (r.path) {
      singleClips[idx] = r.path;
      if (idx === 0) {
        const fname = baseName(r.path);
        const dir = dirName(r.path);
        const stem = fname.replace(/\.[^.]+$/, "");
        if (!document.getElementById("singleOutDir").value.trim()) {
          document.getElementById("singleOutDir").value = joinPath(dir, "output_merged");
        }
        if (!document.getElementById("singleOutName").value.trim()) {
          document.getElementById("singleOutName").value = stem + "_merged.mp4";
        }
      }
      renderSingleSlots();
    }
  } catch (e) { alert(e.message); }
}

function moveSingle(idx, delta) {
  const target = idx + delta;
  if (target < 0 || target >= singleClips.length) return;
  [singleClips[idx], singleClips[target]] = [singleClips[target], singleClips[idx]];
  renderSingleSlots();
}

function clearSingle(idx) { singleClips[idx] = ""; renderSingleSlots(); }

async function browseSingleOutDir() {
  try {
    const r = await api("/api/pick_folder", { prompt: "Chọn thư mục lưu file ghép" });
    if (r.path) document.getElementById("singleOutDir").value = r.path;
  } catch (e) { alert(e.message); }
}

async function startSingleMerge() {
  const clips = singleClips.filter(Boolean);
  if (clips.length < 2) { alert("Hãy chọn ít nhất 2 clip (khuyên dùng đủ 3 clip 1-2-3)."); return; }
  let outName = document.getElementById("singleOutName").value.trim() || "merged_clip.mp4";
  if (!outName.toLowerCase().endsWith(".mp4")) outName += ".mp4";
  let outDir = document.getElementById("singleOutDir").value.trim() || joinPath(dirName(clips[0]), "output_merged");

  try {
    await api("/api/start", {
      items: [{ id: outName.replace(/\.mp4$/i, ""), clips, output_name: outName }],
      output_dir: outDir,
      mode: document.getElementById("singleMode").value,
      low_priority: document.getElementById("singleLowPrio").checked,
      skip_existing: false,
      ...getMusicOptions(),
    });
    startPolling();
  } catch (e) { alert(e.message); }
}

async function cancelJob() { try { await api("/api/cancel", {}); } catch (e) {} }
async function openOutputFolder() { if (lastOutputDir) try { await api("/api/open_folder", { path: lastOutputDir }); } catch (e) {} }

async function shutdownServer() {
  if (!confirm("Tắt hẳn tiến trình nền của GhepClip?")) return;
  try { await api("/api/shutdown", {}); } catch (e) {}
  document.body.innerHTML = `<div style="display:grid;place-items:center;height:100vh;background:#090b09;color:#8f9e8b;font-family:'Segoe UI',sans-serif;">
    <div style="text-align:center;background:#101410;padding:34px 42px;border-radius:20px;border:1px solid rgba(198,236,164,0.14);">
      <h2 style="color:#c3eb97;margin-top:0;">GhepClip đã tắt</h2>
      <p style="margin-bottom:0;">Bạn có thể đóng tab này. Mở lại bằng cách bấm đúp <b style="color:#f1f5ee;">Mo_GhepClip.bat</b> bất cứ lúc nào.</p>
    </div>
  </div>`;
}

function startPolling() {
  if (pollTimer) clearInterval(pollTimer);
  pollStatus();
  pollTimer = setInterval(pollStatus, 700);
}

let mergeWasRunning = false;
let cgptWasRunning = false;
let cgptLastErrorAlertKey = "";
let teleLastErrorAlertKey = "";
let cgptLastSucceeded = 0;

let _alertAudioEl = null;
function getAlertMode() { try { const s = localStorage.getItem("ghepclip_alert_mode"); if (s) return s; if (localStorage.getItem("ghepclip_chime_off") === "1") return "off"; } catch (e) {} return "voice"; }
function getAlertVoiceText() { try { const t = localStorage.getItem("ghepclip_alert_text"); if (t !== null && t.trim()) return t.trim(); } catch (e) {} return "Xong rồi ní ơi!"; }
function getAlertCustomFile() { try { return localStorage.getItem("ghepclip_alert_file") || ""; } catch (e) { return ""; } }
function _playFourNoteChime() {
  try {
    const AudioCtx = window.AudioContext || window.webkitAudioContext;
    if (!AudioCtx) return;
    const ctx = new AudioCtx();
    const now = ctx.currentTime;
    [587.33, 880.0, 1174.66, 1567.98].forEach((freq, i) => {
      const osc = ctx.createOscillator(), gain = ctx.createGain();
      osc.type = "triangle"; osc.frequency.setValueAtTime(freq, now + i * 0.12);
      gain.gain.setValueAtTime(0.001, now + i * 0.12);
      gain.gain.exponentialRampToValueAtTime(0.22, now + i * 0.12 + 0.02);
      gain.gain.exponentialRampToValueAtTime(0.0008, now + i * 0.12 + 0.55);
      osc.connect(gain); gain.connect(ctx.destination);
      osc.start(now + i * 0.12); osc.stop(now + i * 0.12 + 0.6);
    });
    setTimeout(() => { try { ctx.close(); } catch (e) {} }, 1400);
  } catch (e) {}
}
function _playAudioUrl(url) { try { if (_alertAudioEl) { try { _alertAudioEl.pause(); } catch (e) {} } _alertAudioEl = new Audio(url); _alertAudioEl.volume = 1.0; return _alertAudioEl.play().catch(() => {}); } catch (e) {} }
function _speakVietnameseFallback(text) {
  try {
    if (!window.speechSynthesis) return;
    window.speechSynthesis.cancel();
    const u = new SpeechSynthesisUtterance(text); u.lang = "vi-VN"; u.rate = 1.0;
    const vi = (window.speechSynthesis.getVoices() || []).find(v => (v.lang || "").toLowerCase().startsWith("vi"));
    if (vi) u.voice = vi;
    window.speechSynthesis.speak(u);
  } catch (e) {}
}
async function _playCompletionVoiceNow() {
  const mode = getAlertMode();
  if (mode === "custom_file") { const f = getAlertCustomFile(); if (f) { _playAudioUrl("/api/media?path=" + encodeURIComponent(f) + "&v=" + Date.now()); return; } }
  const txt = getAlertVoiceText();
  const norm = txt.toLowerCase().replace(/[!.,?]+/g, "").trim();
  if (norm === "xong rồi ní ơi") { _playAudioUrl("/api/alert_voice?v=" + Date.now()); return; }
  try { const r = await api("/api/alert_speak", { text: txt }); if (r && r.ok) return; } catch (e) {}
  _speakVietnameseFallback(txt);
}
function playCompletionChime(forcePreview = false) {
  const mode = getAlertMode();
  if (mode === "off") { if (forcePreview) alert("Bạn đang chọn 'Tắt báo'. Hãy đổi sang Giọng nói hoặc Chuông để nghe thử nhé!"); return; }
  if (mode === "chime") _playFourNoteChime();
  else if (mode === "both") { _playFourNoteChime(); setTimeout(() => { _playCompletionVoiceNow(); }, 520); }
  else _playCompletionVoiceNow();
}
function _isFatalPauseReason(reason) {
  const low = String(reason || "").toLowerCase().trim();
  if (!low) return false;
  if (low.includes("người dùng tạm dừng") || low.includes("tạm dừng theo yêu cầu") || low.includes("tạm dừng thủ công")) return false;
  return true;
}
function _playErrorAlarmChime() {
  try {
    const AudioCtx = window.AudioContext || window.webkitAudioContext;
    if (!AudioCtx) return;
    const ctx = new AudioCtx();
    const notes = [880, 660, 520, 880, 660, 520], offsets = [0.0, 0.16, 0.32, 0.62, 0.78, 0.94];
    notes.forEach((freq, i) => {
      const osc = ctx.createOscillator(), gain = ctx.createGain();
      osc.type = "triangle"; osc.frequency.value = freq;
      const t0 = ctx.currentTime + offsets[i];
      gain.gain.setValueAtTime(0.001, t0); gain.gain.exponentialRampToValueAtTime(0.28, t0 + 0.02); gain.gain.exponentialRampToValueAtTime(0.0001, t0 + 0.20);
      osc.connect(gain); gain.connect(ctx.destination); osc.start(t0); osc.stop(t0 + 0.22);
    });
  } catch (e) {}
}
function _buildErrorVoiceMessage(reason) {
  const low = String(reason || "").toLowerCase();
  if (low.includes("ổ cứng") || low.includes("đầy") || low.includes("no space") || low.includes("dung lượng")) return "Báo lỗi ní ơi! Ổ cứng gần đầy rồi, dọn trống máy để chạy tiếp nha!";
  if (low.includes("hết lượt") || low.includes("gia hạn") || low.includes("quota") || low.includes("mua thêm")) return "Báo lỗi ní ơi! Bot đã hết lượt rồi, kiểm tra lại tài khoản giúp em nha!";
  if (low.includes("qr") || low.includes("đăng nhập") || low.includes("khung chat")) return "Báo lỗi ní ơi! Telegram chưa kết nối hoặc chưa mở khung chat, kiểm tra lại giúp em nha!";
  if (low.includes("4 clip lỗi") || low.includes("liên tiếp")) return "Báo lỗi ní ơi! Bị lỗi liên tiếp nên máy đã tự dừng, kiểm tra lại giúp em nha!";
  return "Báo lỗi ní ơi! App gặp lỗi không thể chạy tiếp, kiểm tra lại máy giúp em nha!";
}
async function playErrorAlert(reason = "", forcePreview = false) {
  const mode = getAlertMode();
  if (mode === "off" && !forcePreview) return;
  _playErrorAlarmChime();
  if (mode === "chime" && !forcePreview) return;
  const msg = _buildErrorVoiceMessage(reason);
  setTimeout(async () => {
    try { const r = await api("/api/alert_error_speak", { reason: String(reason || ""), force: Boolean(forcePreview) }); if (r && r.ok) return; } catch (e) {}
    _speakVietnameseFallback(msg);
  }, 650);
}
function updateChimeBtnUi() {
  const btn = document.getElementById("chimeBtn"), mode = getAlertMode(), txt = getAlertVoiceText(), file = getAlertCustomFile();
  if (btn) {
    btn.classList.toggle("active", mode !== "off");
    if (mode === "off") btn.textContent = "🔕 Tắt báo";
    else if (mode === "chime") btn.textContent = "🔔 Chuông";
    else if (mode === "both") btn.textContent = "🔔+🗣️ Báo nói";
    else if (mode === "custom_file") btn.textContent = "🎙️ Voice riêng";
    else btn.textContent = "🗣️ " + (txt.length > 16 ? txt.slice(0, 15) + "…" : txt);
  }
  const sel = document.getElementById("alertModeSelect"); if (sel) sel.value = mode;
  const inp = document.getElementById("alertVoiceText"); if (inp && document.activeElement !== inp) inp.value = txt;
  const txtRow = document.getElementById("alertTextRow"); if (txtRow) txtRow.classList.toggle("hidden", mode !== "voice" && mode !== "both");
  const fileRow = document.getElementById("alertFileRow"); if (fileRow) fileRow.classList.toggle("hidden", mode !== "custom_file");
  const fnEl = document.getElementById("alertCustomFileName"); if (fnEl) fnEl.textContent = file ? ("🎙️ " + baseName(file)) : "Chưa chọn file voice (sẽ đọc mặc định)";
}
function onAlertSettingChange() {
  const sel = document.getElementById("alertModeSelect"), inp = document.getElementById("alertVoiceText");
  try { if (sel) localStorage.setItem("ghepclip_alert_mode", sel.value); if (inp) localStorage.setItem("ghepclip_alert_text", inp.value || "Xong rồi ní ơi!"); } catch (e) {}
  updateChimeBtnUi();
}
function toggleAlertPopover(ev) { if (ev) ev.stopPropagation(); const pop = document.getElementById("alertPopover"); if (!pop) return; const op = pop.classList.contains("hidden"); pop.classList.toggle("hidden", !op); if (op) updateChimeBtnUi(); }
function closeAlertPopover() { const pop = document.getElementById("alertPopover"); if (pop) pop.classList.add("hidden"); }
async function pickCustomAlertVoiceFile() {
  try {
    const r = await api("/api/pick_music", { prompt: "Chọn file giọng nói báo xong (.mp3 / .wav / .m4a)" });
    if (r.path) { localStorage.setItem("ghepclip_alert_file", r.path); localStorage.setItem("ghepclip_alert_mode", "custom_file"); updateChimeBtnUi(); playCompletionChime(true); }
  } catch (e) { alert(e.message); }
}
document.addEventListener("click", (ev) => {
  const pop = document.getElementById("alertPopover"), btn = document.getElementById("chimeBtn");
  if (pop && !pop.classList.contains("hidden") && !pop.contains(ev.target) && (!btn || !btn.contains(ev.target))) pop.classList.add("hidden");
});

async function pollStatus() {
  try {
    const s = await api("/api/status");
    if (!s.total) return;

    lastOutputDir = s.output_dir || lastOutputDir;
    document.getElementById("progressCard").classList.remove("hidden");
    const title = document.getElementById("progTitle");
    const sub = document.getElementById("progSubtitle");
    const fill = document.getElementById("progFill");
    const cancelBtn = document.getElementById("cancelBtn");
    const openBtn = document.getElementById("openOutBtn");
    const bgHint = document.getElementById("bgHint");
    const envPill = document.getElementById("envPill");

    fill.style.width = `${s.overall_progress || 0}%`;

    const startBtn = document.getElementById("startBatchBtn");
    if (s.running) {
      mergeWasRunning = true;
      if (startBtn) { startBtn.classList.add("btn-running-red"); startBtn.disabled = true; startBtn.textContent = `🔴 Đang ghép ${s.completed + 1}/${s.total}...`; }
      title.textContent = `Đang ghép ${s.completed + 1}/${s.total}: ${s.current_id || "..."} (${s.overall_progress}%)`;
      sub.textContent = `${s.current_stage || ""} • Thời gian: ${s.elapsed_sec}s`;
      cancelBtn.classList.remove("hidden");
      bgHint.classList.remove("hidden");
      openBtn.classList.toggle("hidden", !lastOutputDir);
      envPill.textContent = `Đang chạy ngầm ${s.completed}/${s.total}`;
      const cab = document.getElementById("clearAllMergeBtn"); if (cab) cab.classList.add("hidden");
    } else {
      if (mergeWasRunning && !s.cancelled) { mergeWasRunning = false; if ((s.succeeded || 0) === 0 && (s.failed || 0) > 0) playErrorAlert("Ghép clip bị lỗi toàn bộ, hãy kiểm tra lại ổ cứng hoặc file gốc"); else playCompletionChime(); } else { mergeWasRunning = false; }
      updateBatchButton();
      cancelBtn.classList.add("hidden");
      const cab2 = document.getElementById("clearAllMergeBtn"); if (cab2) cab2.classList.remove("hidden");
      bgHint.classList.add("hidden");
      openBtn.classList.toggle("hidden", !lastOutputDir);
      title.textContent = s.cancelled
        ? `Đã dừng (${s.succeeded}/${s.total} video hoàn tất)`
        : `Hoàn tất! Đã ghép ${s.succeeded}/${s.total} video` + (s.failed ? ` (${s.failed} lỗi)` : "");
      sub.textContent = `Tổng thời gian: ${s.elapsed_sec}s • Lưu tại: ${s.output_dir}`;
      checkEnv();
      if (pollTimer) { clearInterval(pollTimer); pollTimer = null; }
      if (document.getElementById("srcFolder").value.trim()) scanSrcFolder();
    }

    document.getElementById("jobRows").innerHTML = (s.items || []).map(it => {
      const fixHtml = it.status === "error" ? _renderErrorFixTip(it.message) : "";
      return `<div class="job-row"><div><b>${escapeHtml(it.id)}</b> → ${escapeHtml(it.output_name)}</div><div class="st-${it.status}" style="text-align:right;">${escapeHtml(it.message)}${fixHtml}</div></div>`;
    }).join("");

    const logBox = document.getElementById("logBox");
    logBox.textContent = (s.logs || []).join("\n");
    logBox.scrollTop = logBox.scrollHeight;
  } catch (e) {}
}

const _pvEl = document.getElementById("previewVideo");
if (_pvEl) {
  _pvEl.addEventListener("play", () => syncPreviewBgm());
  _pvEl.addEventListener("pause", () => syncPreviewBgm());
  _pvEl.addEventListener("ended", () => {
    if (previewState.idx + 1 < previewState.items.length) { previewState.idx += 1; _loadCurrentPreviewItem(); }
    else syncPreviewBgm();
  });
}
function previewFullImage(encodedPath, encodedName) {
  const path = decodeURIComponent(encodedPath || ""), name = decodeURIComponent(encodedName || "");
  const box = document.getElementById("imgLightbox"), img = document.getElementById("imgLightboxEl"), cap = document.getElementById("imgLightboxCap");
  if (!box || !img || !path) return;
  img.src = "/api/image?path=" + encodeURIComponent(path) + "&v=" + Date.now();
  if (cap) cap.textContent = name || baseName(path);
  box.classList.remove("hidden");
}
function closeImgLightbox() {
  const box = document.getElementById("imgLightbox"), img = document.getElementById("imgLightboxEl");
  if (box) box.classList.add("hidden");
  if (img) img.src = "";
}
document.addEventListener("keydown", (ev) => { if (ev.key === "Escape") closeImgLightbox(); });

function _batchBadgeHtml(batchNo, rotSlot = 0) { const r = Number(rotSlot || 0); if (r > 0) return `<span class="qt-batch-tag qt-batch-${((r - 1) % 4) + 1}">🔁 Prompt ${r}</span>`; const b = Number(batchNo || 0); if (!b) return ""; return `<span class="qt-batch-tag qt-batch-${((b - 1) % 4) + 1}">📦 Đợt ${b}</span>`; }
function _parseRotatePromptBlock(raw) { return String(raw || "").replace(/\r\n/g, "\n").replace(/[\r\u2028\u2029]/g, "\n").split(/\n[ \t]*\n+/).map(p => p.replace(/\n+/g, " ").replace(/[ \t]{2,}/g, " ").trim()).filter(Boolean); }
function _loadRotateRaw(key, legacyKey, fb) { try { const r = localStorage.getItem(key); if (r !== null && r.trim()) return r; const a = JSON.parse(localStorage.getItem(legacyKey) || "null"); if (Array.isArray(a)) { const c = a.map(x => String(x || "").trim()).filter(Boolean); if (c.length) return c.join("\n\n"); } } catch (e) {} return String(fb || ""); }
function _saveRotateRaw(key, raw) { try { localStorage.setItem(key, String(raw || "")); } catch (e) {} }
function toggleStudioCollapse(which) {
  const isTele = which === "tele";
  const tab = document.getElementById(isTele ? "tabTele" : "tabCGPT");
  const btn = document.getElementById(isTele ? "teleCollapseTopBtn" : "cgptCollapseTopBtn");
  if (!tab) return;
  const col = tab.classList.toggle("studio-collapsed");
  if (btn) btn.textContent = col ? "🔽 Mở lại ô Prompt" : "🔼 Thu gọn ô nhập";
}
function toggleExpandPrompt(which) {
  const ta = document.getElementById(which === "tele" ? "telePrompt" : "cgptPrompt");
  const btn = document.getElementById(which === "tele" ? "teleExpandPromptBtn" : "cgptExpandPromptBtn");
  if (!ta) return;
  const exp = ta.classList.toggle("expanded");
  if (btn) btn.textContent = exp ? "⤡ Thu gọn ô ghi" : "⤢ Phóng to ô ghi";
}
let cgptImages = [], cgptPollTimer = null, cgptLastOutDir = "", cgptLastPaused = false, cgptExtConnected = false, cgptTableKey = "", cgptHasServerSession = false;
let cgptPromptMode = localStorage.getItem("ghepclip_cgpt_pmode") || "all", cgptNextBatchNo = 1, cgptEditBatchNo = 0;

(function _seedSyncedMacPromptsV996() {
  try {
    if (localStorage.getItem("ghepclip_synced_prompts_v996") === "1") return;
    const data = {"cgpt_presets": [{"name": "quần che mặt 2", "text": "Tạo từng bức ảnh riêng lẻ cho ảnh thời trang chân thực, khung dọc 9:16, phong cách selfie toàn thân qua gương. Cô gái đứng lệch về bên phải khung hình, sản phẩm trên móc treo ở bên trái, nổi rõ trên mảng tường be sáng. Lấy trọn người mẫu từ đỉnh tóc đến đế giày và toàn bộ sản phẩm trên móc. Cô gái trẻ có làn da sáng hồng nhẹ, vóc dáng đầy đặn tự nhiên, vai xuôi, bắp tay tròn, eo rõ và hông nở. Tóc dài màu nâu sô-cô-la, ngôi lệch nhẹ, chân tóc phồng tự nhiên, vài sợi mái thưa rủ trên trán. Tóc uốn sóng chữ S lọn lớn, phần tóc dày đổ qua vai phía trái khung hình xuống gần eo. Phía tóc còn lại vén nhẹ để lộ khuyên tai vòng nhỏ màu bạc. Cô mặc quần như ảnh cung cấp , THAY KIỂU  áo kiểu khác mẫu cung cấp trẻ trung họa tiết có gu, đứng gần chính diện, vai thả lỏng, hai bàn chân đặt gần nhau, một chân nhích nhẹ về trước, mang bata trắng . Ở phía phải khung hình, cô gập khuỷu tay, cầm điện thoại trắng ngà theo chiều dọc ngay trước mặt. Mặt lưng điện thoại có cụm ba camera đen hướng vào gương, thân máy che gần hết mắt, mũi và miệng. Các ngón tay đặt chéo tự nhiên trên ốp, móng màu nude nhạt, cổ tay đeo vòng mảnh. Ở phía trái khung hình, tay còn lại nâng gần ngang vai, các ngón khum nhẹ giữ phần móc cong của móc treo kim loại vàng nhạt có hai kẹp. Quần như người mẫu mặc được treo thẳng bên cạnh người, mặt trước hướng về gương. Giữ đúng màu sắc, chất liệu, phom dáng, họa tiết và từng đường may của cả quần đang mặc lẫn sản phẩm trên móc theo ảnh tham chiếu. Hậu cảnh là một góc phòng hiện đại trang trí Tết Nguyên Đán sang trọng. Khoảng hai phần năm bên trái là tường be sáng, phẳng và trống. Từ đó sang mép phải là tường ốp gỗ nâu óc chó sẫm, vân dọc, tấm lớn, đường ghép mảnh. Sát mép phải đặt tủ ngăn kéo đen mờ. Trên mặt tủ trang trí Tết với bình gốm trắng cắm cành đào hồng, khay mứt Tết, đèn lồng đỏ và quạt giấy đỏ xếp tầng. Một phần cây mai vàng nở rộ xuất hiện ở rìa phải, treo bao lì xì đỏ, dây đồng xu vàng và đèn lồng đỏ mini có tua rua, không khí Tết Việt Nam tinh tế, sang trọng. Sàn lát thanh dài màu nâu đỏ, vân gỗ rõ, đường ghép chạy chéo theo phối cảnh. Ánh sáng trong trẻo không ám vàng,.làm mờ nền chỉ focus vào người mẫu và áo treo trên móc"}, {"name": "đầm cầm tết", "text": "Create image with aspect ratio 9:16: Tạo từng bức ảnh riêng lẻ người mẫu nữ Việt Nam 30–35 tuổi, xinh đẹp, phúc hậu, da trắng sáng, tóc dài nâu đen uốn sóng kiểu Hàn Quốc, trang điểm nhẹ, môi đỏ hồng, mỉm cười duyên dáng, nhìn thẳng camera. Thân hình hơi tròn, khoảng 68–72kg, dáng người đầy đặn tự nhiên, có bụng nhẹ, eo không thon, tay hơi to, đùi đầy, form trung niên thực tế, không gầy, không slim, không mang túi xách. Người mẫu đứng chính diện, toàn thân, tay phải giơ ngang vai, ngón cái và ngón trỏ cầm vòng kim loại của móc treo gỗ màu be. Trên móc treo sản phẩm đầm giống hệt đầm người mẫu đang mặc, buông thẳng tự nhiên, mặt trước hướng về camera. Tay trái thả nhẹ bên hông, Tạo nền từng tấm riêng lẻ phòng khách sang trọng phong cách Á Đông truyền thống, trang trí Tết Nguyên Đán Việt Nam, ảnh chân thực 4K, tỷ lệ 9:16. Hậu cảnh là một góc phòng hiện đại. Khoảng hai phần năm bên trái là tường be sáng, phẳng và trống. Từ đó sang mép phải là tường ốp gỗ nâu óc chó sẫm, vân dọc, tấm lớn, đường ghép mảnh. Sát mép phải đặt tủ ngăn kéo đen mờ. Trên mặt tủ trang trí bình hoa đào hồng, khay mứt Tết và bánh chưng. Một phần cây mai vàng xuất hiện ở rìa phải, trang trí bao lì xì đỏ, dây treo chữ Phúc Lộc Thọ tuỳ ảnh và đèn lồng đỏ nhỏ xinh. Không gian Tết sang trọng, ấm cúng, tinh tế, không che khuất người mẫu và sản phẩm. Sàn lát thanh dài màu nâu đỏ, vân gỗ rõ, đường ghép chạy chéo theo phối cảnh. Ánh sáng trắng tự nhiên, trong trẻo, không ám vàng. Không xuất hiện bất kỳ vật trang trí Noel nào. Giữ nguyên 100% chi tiết, màu sắc, họa tiết, chất liệu và kiểu dáng trang phục theo ảnh gốc.làm mờ nền chỉ focus vào người mẫu và sản phẩm treo trên móc"}, {"name": "áo cầm tết", "text": "Create image with aspect ratio 9:16: Tạo từng bức ảnh riêng lẻ người mẫu nữ Việt Nam 30–35 tuổi, xinh đẹp, phúc hậu, da trắng sáng, tóc dài nâu đen uốn sóng kiểu Hàn Quốc, trang điểm nhẹ, môi đỏ hồng, mỉm cười duyên dáng, nhìn thẳng camera. Thân hình hơi tròn, khoảng 68–72kg, dáng người đầy đặn tự nhiên, có bụng nhẹ, eo không thon, tay hơi to, đùi đầy, form trung niên thực tế, không gầy, không slim, không mang túi xách. Người mẫu đứng chính diện, toàn thân, tay phải giơ ngang vai, ngón cái và ngón trỏ cầm vòng kim loại của móc treo gỗ màu be. Trên móc treo áo giống hệt áo người mẫu đang mặc, buông thẳng tự nhiên, mặt trước hướng về camera. Tay trái thả nhẹ bên hông. Áo phía sau là áo trơn không có dây kéo. Tạo nền từng tấm riêng lẻ phòng khách sang trọng phong cách Á Đông truyền thống, trang trí Tết Nguyên Đán Việt Nam, ảnh chân thực 4K, tỷ lệ 9:16. Hậu cảnh là một góc phòng hiện đại. Khoảng hai phần năm bên trái là tường be sáng, phẳng và trống. Từ đó sang mép phải là tường ốp gỗ nâu óc chó sẫm, vân dọc, tấm lớn, đường ghép mảnh. Sát mép phải đặt tủ ngăn kéo đen mờ. Trên mặt tủ trang trí bình hoa đào hồng, khay mứt Tết và bánh chưng. Một phần cây mai vàng xuất hiện ở rìa phải, trang trí bao lì xì đỏ, dây treo chữ Phúc Lộc Thọ tuỳ ảnh và đèn lồng đỏ nhỏ xinh. Không gian Tết sang trọng, ấm cúng, tinh tế, không che khuất người mẫu và sản phẩm. Sàn lát thanh dài màu nâu đỏ, vân gỗ rõ, đường ghép chạy chéo theo phối cảnh. Ánh sáng trắng tự nhiên, trong trẻo, không ám vàng. Không xuất hiện bất kỳ vật trang trí Noel nào. Giữ nguyên 100% chi tiết, màu sắc, họa tiết, chất liệu và kiểu dáng trang phục theo ảnh gốc.làm mờ nền chỉ focus vào người mẫu và áo treo trên móc"}, {"name": "cầm đồ tết", "text": "Create image with aspect ratio 9:16: Tạo từng bức ảnh riêng lẻ người mẫu nữ Việt Nam 30–35 tuổi, xinh đẹp, phúc hậu, da trắng sáng, tóc dài nâu đen uốn sóng kiểu Hàn Quốc, trang điểm nhẹ, môi đỏ hồng, mỉm cười duyên dáng, nhìn thẳng camera. Thân hình hơi tròn, khoảng 68–72kg, dáng người đầy đặn tự nhiên, có bụng nhẹ, eo không thon, tay hơi to, đùi đầy, form trung niên thực tế, không gầy, không slim, không mang túi xách. Người mẫu đứng chính diện, toàn thân, tay phải giơ ngang vai, ngón cái và ngón trỏ cầm vòng kim loại của móc treo gỗ màu be. Trên móc treo một bộ đồ giống hệt bộ đồ người mẫu đang mặc, buông thẳng tự nhiên, mặt trước hướng về camera. Tay trái thả nhẹ bên hông. Áo phía sau là áo trơn không có dây kéo. Tạo nền từng tấm riêng lẻ phòng khách sang trọng phong cách Á Đông truyền thống, trang trí Tết Nguyên Đán Việt Nam, ảnh chân thực 4K, tỷ lệ 9:16. Hậu cảnh là một góc phòng hiện đại. Khoảng hai phần năm bên trái là tường be sáng, phẳng và trống. Từ đó sang mép phải là tường ốp gỗ nâu óc chó sẫm, vân dọc, tấm lớn, đường ghép mảnh. Sát mép phải đặt tủ ngăn kéo đen mờ. Trên mặt tủ trang trí bình hoa đào hồng, khay mứt Tết và bánh chưng. Một phần cây mai vàng xuất hiện ở rìa phải, trang trí bao lì xì đỏ, dây treo chữ Phúc Lộc Thọ tuỳ ảnh và đèn lồng đỏ nhỏ xinh. Không gian Tết sang trọng, ấm cúng, tinh tế, không che khuất người mẫu và sản phẩm. Sàn lát thanh dài màu nâu đỏ, vân gỗ rõ, đường ghép chạy chéo theo phối cảnh. Ánh sáng trắng tự nhiên, trong trẻo, không ám vàng. Không xuất hiện bất kỳ vật trang trí Noel nào. Giữ nguyên 100% chi tiết, màu sắc, họa tiết, chất liệu và kiểu dáng trang phục theo ảnh gốc.làm mờ nền chỉ focus vào người mẫu và bộ đồ treo trên móc"}], "flow_presets": [{"name": "áo lẻ cầm tay", "text": "STRICTLY preserve 100% exact garment design, exact stripe width, exact stripe count, pattern placement, colors, neckline, sleeves, and pants cut from the reference image — DO NOT add extra stripes, DO NOT simplify or alter any pattern. Tight full-body head-to-toe vertical 9:16 framing: the model stands straight upright with legs neatly together, filling 93% of the frame height — top of her head very close to the top edge (minimal headroom, ~3% margin) and her feet in white pointed-toe heels right near the bottom edge (~2% margin), NEVER cropped at the knees or ankles. Giữ nguyên tuyệt đối 100% thiết kế, độ dày sọc, số lượng sọc, vị trí hoa văn, màu sắc và form đồ y hệt ảnh tham chiếu trên cả người mẫu lẫn áo treo trên móc.Ảnh chụp thời trang toàn thân dọc 9:16 riêng lẻ, góc máy thẳng chính diện lấy trọn từ đỉnh đầu tới gót giày, phần đỉnh đầu sát cạnh trên và phần bàn chân đi giày cao gót trắng mũi nhọn sát cạnh dưới khung ảnh (không chừa trần trống, không cắt chân). Người mẫu nữ Việt Nam 30–35 tuổi, vóc dáng mũm mĩm đầy đặn tự nhiên (khoảng 68–72kg, bigsize thực tế, vai tròn, bắp tay đầy, eo mềm không thắt nhỏ, hông và đùi đầy đặn tự nhiên — tuyệt đối không gầy, không slim, không bóp dáng). Gương mặt tròn bầu bĩnh phúc hậu, hai má đầy đặn tươi tắn, da trắng hồng mịn màng tự nhiên, mắt hai mí cười cong thân thiện, lông mày cong mềm tự nhiên, nụ cười rạng rỡ duyên dáng, trang điểm nhẹ nhàng, môi đỏ hồng đất, nhìn thẳng camera. Tóc dài ngang ngực màu nâu đen uốn sóng lơi kiểu Hàn Quốc rẽ ngôi lệch 7/3 thả mềm sang hai vai; đeo khuyên tai ngọc trai tròn nhỏ, dây chuyền mảnh mặt nhỏ và lắc tay mảnh tinh tế, không đeo túi xách. Dáng đứng thẳng tắp chính diện, hai chân khép tự nhiên, một tay thả lỏng bên hông, tay còn lại giơ ngang vai dùng ngón cái và ngón trỏ giữ móc kim loại của móc gỗ màu be. Trên móc treo áo buông thẳng, mặt trước hướng camera, giống hệt 100% áo người mẫu đang mặc từ phom dáng, đường may đến chất liệu vải, không biến dạng chi tiết. Hậu cảnh phòng khách sang trọng phong cách Á Đông hiện đại trang trí Tết Nguyên Đán ấm cúng, xóa phông làm mờ hậu cảnh để tập trung sắc nét vào người mẫu và áo trên móc."}, {"name": "đồ bộ cầm tay", "text": "STRICTLY preserve 100% exact garment design, exact stripe width, exact stripe count, pattern placement, colors, neckline, sleeves, and pants cut from the reference image — DO NOT add extra stripes, DO NOT simplify or alter any pattern. Tight full-body head-to-toe vertical 9:16 framing: the model stands straight upright with legs neatly together, filling 93% of the frame height — top of her head very close to the top edge (minimal headroom, ~3% margin) and her feet in white pointed-toe heels right near the bottom edge (~2% margin), NEVER cropped at the knees or ankles. Giữ nguyên tuyệt đối 100% thiết kế, độ dày sọc, số lượng sọc, vị trí hoa văn, màu sắc và form đồ y hệt ảnh tham chiếu trên cả người mẫu lẫn bộ đồ treo trên móc.Ảnh chụp thời trang toàn thân dọc 9:16 riêng lẻ, góc máy thẳng chính diện lấy trọn từ đỉnh đầu tới gót giày, phần đỉnh đầu sát cạnh trên và phần bàn chân đi giày cao gót trắng mũi nhọn sát cạnh dưới khung ảnh (không chừa trần trống, không cắt chân). Người mẫu nữ Việt Nam 30–35 tuổi, vóc dáng mũm mĩm đầy đặn tự nhiên (khoảng 68–72kg, bigsize thực tế, vai tròn, bắp tay đầy, eo mềm không thắt nhỏ, hông và đùi đầy đặn tự nhiên — tuyệt đối không gầy, không slim, không bóp dáng). Gương mặt tròn bầu bĩnh phúc hậu, hai má đầy đặn tươi tắn, da trắng hồng mịn màng tự nhiên, mắt hai mí cười cong thân thiện, lông mày cong mềm tự nhiên, nụ cười rạng rỡ duyên dáng, trang điểm nhẹ nhàng, môi đỏ hồng đất, nhìn thẳng camera. Tóc dài ngang ngực màu nâu đen uốn sóng lơi kiểu Hàn Quốc rẽ ngôi lệch 7/3 thả mềm sang hai vai; đeo khuyên tai ngọc trai tròn nhỏ, dây chuyền mảnh mặt nhỏ và lắc tay mảnh tinh tế, không đeo túi xách. Dáng đứng thẳng tắp chính diện, hai chân khép tự nhiên, một tay thả lỏng bên hông, tay còn lại giơ ngang vai dùng ngón cái và ngón trỏ giữ móc kim loại của móc gỗ màu be. Trên móc treo nguyên bộ (áo và quần) buông thẳng, mặt trước hướng camera, giống hệt 100% bộ đồ người mẫu đang mặc từ phom dáng, đường may đến chất liệu vải, không biến dạng chi tiết. Hậu cảnh phòng khách sang trọng phong cách Á Đông hiện đại trang trí Tết Nguyên Đán ấm cúng, xóa phông làm mờ hậu cảnh để tập trung sắc nét vào người mẫu và bộ đồ trên móc."}], "tele_presets": [{"name": "quần cầm tay 8s", "text": "Mirror selfie video, 8 seconds, vertical 9:16. Keep the exact subject, worn outfit, hanging sample item, and background from the source image unchanged. The person holds a phone covering their face with one hand and holds the hanger steady at their side with the other hand. From 0:00 to 0:02, they smoothly turn their body to a side profile to show the side silhouette while keeping the hanger steady. From 0:03 to 0:05, they turn back to the front as the camera pushes in to a close-up of the waist, waistband, pockets, and surface details of the worn item. From 0:06 to 0:08, the camera tilts slightly down toward the lower hem and pulls back to the original full-body front view. Natural fabric drape matching the original material, smooth motion, no distortion.\n\nContinuation mirror selfie video, 8 seconds, vertical 9:16. Keep the exact subject, worn outfit, hanging sample item, and background from the source image unchanged. Starting from a full-body front pose (0:08–0:11), the person makes subtle hip and foot shifts in place so the garment sways and drapes naturally. From 0:12 to 0:13, they extend the arm holding the hanger straight forward toward the camera, briefly blocking their torso and holding for 1–2 seconds to showcase the front silhouette of the sample item. From 0:14 to 0:16, they pull the hanger back to their side with a gentle inertia sway before settling back into the centered full-body front pose. Smooth physics, consistent product details.", "clipsPerImg": 2, "duration": "8s", "quality": "720p", "mode": "rotate"}], "cgpt_prompt": "Create image with aspect ratio 9:16: Tạo từng bức ảnh riêng lẻ người mẫu nữ Việt Nam 30–35 tuổi, xinh đẹp, phúc hậu, da trắng sáng, tóc dài nâu đen uốn sóng kiểu Hàn Quốc, trang điểm nhẹ, môi đỏ hồng, mỉm cười duyên dáng, nhìn thẳng camera. Thân hình hơi tròn, khoảng 68–72kg, dáng người đầy đặn tự nhiên, có bụng nhẹ, eo không thon, tay hơi to, đùi đầy, form trung niên thực tế, không gầy, không slim, không mang túi xách. Người mẫu đứng chính diện, toàn thân, tay phải giơ ngang vai, ngón cái và ngón trỏ cầm vòng kim loại của móc treo gỗ màu be. Trên móc treo một bộ đồ giống hệt bộ đồ người mẫu đang mặc, buông thẳng tự nhiên, mặt trước hướng về camera. Tay trái thả nhẹ bên hông. Áo phía sau là áo trơn không có dây kéo. Tạo nền từng tấm riêng lẻ phòng khách sang trọng phong cách Á Đông truyền thống, trang trí Tết Nguyên Đán Việt Nam, ảnh chân thực 4K, tỷ lệ 9:16. Hậu cảnh là một góc phòng hiện đại. Khoảng hai phần năm bên trái là tường be sáng, phẳng và trống. Từ đó sang mép phải là tường ốp gỗ nâu óc chó sẫm, vân dọc, tấm lớn, đường ghép mảnh. Sát mép phải đặt tủ ngăn kéo đen mờ. Trên mặt tủ trang trí bình hoa đào hồng, khay mứt Tết và bánh chưng. Một phần cây mai vàng xuất hiện ở rìa phải, trang trí bao lì xì đỏ, dây treo chữ Phúc Lộc Thọ tuỳ ảnh và đèn lồng đỏ nhỏ xinh. Không gian Tết sang trọng, ấm cúng, tinh tế, không che khuất người mẫu và sản phẩm. Sàn lát thanh dài màu nâu đỏ, vân gỗ rõ, đường ghép chạy chéo theo phối cảnh. Ánh sáng trắng tự nhiên, trong trẻo, không ám vàng. Không xuất hiện bất kỳ vật trang trí Noel nào. Giữ nguyên 100% chi tiết, màu sắc, họa tiết, chất liệu và kiểu dáng trang phục theo ảnh gốc.làm mờ nền chỉ focus vào người mẫu và bộ đồ treo trên móc", "flow_prompt": "STRICTLY preserve 100% exact garment design, exact stripe width, exact stripe count, pattern placement, colors, neckline, sleeves, and pants cut from the reference image — DO NOT add extra stripes, DO NOT simplify or alter any pattern. Tight full-body head-to-toe vertical 9:16 framing: the model stands straight upright with legs neatly together, filling 93% of the frame height — top of her head very close to the top edge (minimal headroom, ~3% margin) and her feet in white pointed-toe heels right near the bottom edge (~2% margin), NEVER cropped at the knees or ankles. Giữ nguyên tuyệt đối 100% thiết kế, độ dày sọc, số lượng sọc, vị trí hoa văn, màu sắc và form đồ y hệt ảnh tham chiếu trên cả người mẫu lẫn áo treo trên móc.Ảnh chụp thời trang toàn thân dọc 9:16 riêng lẻ, góc máy thẳng chính diện lấy trọn từ đỉnh đầu tới gót giày, phần đỉnh đầu sát cạnh trên và phần bàn chân đi giày cao gót trắng mũi nhọn sát cạnh dưới khung ảnh (không chừa trần trống, không cắt chân). Người mẫu nữ Việt Nam 30–35 tuổi, vóc dáng mũm mĩm đầy đặn tự nhiên (khoảng 68–72kg, bigsize thực tế, vai tròn, bắp tay đầy, eo mềm không thắt nhỏ, hông và đùi đầy đặn tự nhiên — tuyệt đối không gầy, không slim, không bóp dáng). Gương mặt tròn bầu bĩnh phúc hậu, hai má đầy đặn tươi tắn, da trắng hồng mịn màng tự nhiên, mắt hai mí cười cong thân thiện, lông mày cong mềm tự nhiên, nụ cười rạng rỡ duyên dáng, trang điểm nhẹ nhàng, môi đỏ hồng đất, nhìn thẳng camera. Tóc dài ngang ngực màu nâu đen uốn sóng lơi kiểu Hàn Quốc rẽ ngôi lệch 7/3 thả mềm sang hai vai; đeo khuyên tai ngọc trai tròn nhỏ, dây chuyền mảnh mặt nhỏ và lắc tay mảnh tinh tế, không đeo túi xách. Dáng đứng thẳng tắp chính diện, hai chân khép tự nhiên, một tay thả lỏng bên hông, tay còn lại giơ ngang vai dùng ngón cái và ngón trỏ giữ móc kim loại của móc gỗ màu be. Trên móc treo áo buông thẳng, mặt trước hướng camera, giống hệt 100% áo người mẫu đang mặc từ phom dáng, đường may đến chất liệu vải, không biến dạng chi tiết. Hậu cảnh phòng khách sang trọng phong cách Á Đông hiện đại trang trí Tết Nguyên Đán ấm cúng, xóa phông làm mờ hậu cảnh để tập trung sắc nét vào người mẫu và áo trên móc.", "packs": {"0": "người mẫu vừa đi vừa nói giọng miền nam \"quá trời cái bộ này đẹp dữ thần luôn á mấy bà! em nghe giá mà giật mình luôn á, vừa rẻ vừa xịn xò nữa, bửa tình cờ thấy bộ này em đặt thử mà ai dè đâu mặc dô thấy ưng ghê luôn,Mấy chị coi chất vải nè, mềm, mát, mặc lên nhẹ người lắm. Nhìn thì sang, nền nã mà giá nhỏ xíu à mấy bà, tính ra quá được luôn!.\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Bộ này được đánh giá 5 sao liên tục, mấy chị bigsize cũng khen đáng mua lắm. Mặc nhà hay đi dạo cũng đều xinh, vừa đẹp vừa thoải mái dữ thần nha ai mê đồ sang xịn mịn mà giá còn hợp túi tiền thì hốt liền bộ này cho em nha! Giỏ hàng góc trái kìa, bấm lẹ trước khi hết hàng nghen mấy chế ơi!\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Trang phục đồng nhất tuyệt đối khi xoay người, cầm áo và zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam \"Cái bộ kiểu này nó đẹp nhưng mà hơi đắt, chị em có điều kiện, có kinh tế một chút mới mua được bộ đồ kiểu này nha. Trời ơi cầm lên nó đẹp, đẹp điên luôn á chị em ơi. Phải có điều kiện mới mua cơ. Nhưng đó là mức giá ngày xưa, chứ bây giờ giá hời quá trời rồi, bấm vào giỏ hàng là thấy bất ngờ luôn!\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Nói thiệt luôn nha em thấy hiếm có bộ nào vừa đẹp vừa thoải mái như vầy lắm nghe. Mặc đi nhiều dịp, vừa mát mẻ, dễ chịu mà nhìn vẫn sang xịn quá trời, Nhìn đơn giản vậy thôi chứ mặc lên đẹp dữ lắm, mặc cả ngày cũng thoải mái. Có size cho mấy chị đầy đặn, thích thì bấm giỏ hàng bên trái nha mấy chế!\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Trang phục đồng nhất tuyệt đối khi xoay người, cầm áo và zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam \"Mấy chế ơi, nhìn cái bộ này nè, đẹp muốn xỉu luôn á trời! Em coi giá mà hết hồn, rẻ gì đâu mà nhìn sang xịn mịn dữ thần. Bữa tình cờ đặt thử, ai dè mặc lên ưng ghê, form đứng dáng, màu sắc sang chảnh hết sảy, nhìn gọn dáng mà vẫn sang xịn mịn, đúng kiểu mua một lần là muốn mua thêm mấy màu nữa!\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Hiếm có bộ nào vừa đẹp vừa thoải mái như vầy, em mặc mà ai cũng hỏi mua ở đâu hết trơn. Đi ra ngoài thì mát, mặc ở nhà thì bao dễ chịu, Chốt lại là em này vừa đẹp, vừa thoải mái, Chị em bigsize mặc vô nhìn gọn người mà vẫn tự nhiên, không bị ôm khó chịu đâu! hốt lẹ về mặc cho kịp tết nha mấy chế ơi\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Trang phục đồng nhất tuyệt đối khi xoay người, cầm áo và zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam \"Cái bộ kiểu này nó đẹp nhưng mà hơi đắt, chị em có điều kiện, có kinh tế một chút mới mua được bộ đồ kiểu này nha. Trời ơi cầm lên nó đẹp, đẹp điên luôn á chị em ơi. Phải có điều kiện mới mua cơ. Nhưng đó là mức giá ngày xưa, chứ bây giờ giá hời quá trời rồi, bấm vào giỏ hàng là thấy bất ngờ luôn\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Hiếm có bộ nào vừa đẹp vừa thoải mái như vầy, em mặc mà ai cũng hỏi mua ở đâu hết trơn. Đi ra ngoài thì mát, mặc ở nhà thì bao dễ chịu. Tóm lại em này rất đáng có mặt trong tủ đồ nha, vừa dễ mặc, thoải mái mà lên dáng vẫn sang. Mấy chị em đầy đặn mặc vô nhìn cũng gọn người lắm chôt 1 bộ mặc thử hén\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Trang phục đồng nhất tuyệt đối khi xoay người, cầm áo và zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam \"Mấy bà biết cảm giác mua đồ online mà nhận về đẹp hơn tưởng tượng hông? Em đang mê mẩn cái bộ này luôn nè! Mặc lên nhìn trẻ hẳn, vừa sang vừa có gu, mà giá nghe xong chỉ muốn chốt thêm màu nữa. Công nhận lâu rồi em mới gặp bộ đồ mặc lên thấy tự tin dữ vậy á chèn, màu thì tôn da phôm thì tôn dáng\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Bộ này mặc ở nhà thì xinh, ra ngoài lại càng nổi bật, vừa mát mẻ vừa dễ chịu, diện được nhiều dịp lắm nghen! Có bigsize cho chị em mình tha hồ tự tin diện đẹp. Thiệt chớ bộ này đáng mua lắm luôn á, mặc ở nhà thì thoải mái mà đi chơi vẫn xinh xắn, lịch sự. Chị em bigsize mặc vô vẫn tự tin nha mấy chế\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Trang phục đồng nhất tuyệt đối khi xoay người, cầm áo và zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam  \"Cái bộ kiểu này nó đẹp nhưng mà hơi đắt, chị em có điều kiện, có kinh tế một chút mới mua được bộ đồ kiểu này nha. Trời ơi cầm lên nó đẹp, đẹp điên luôn á chị em ơi. Phải có điều kiện mới mua cơ. Nhưng đó là mức giá ngày xưa, chứ bây giờ giá hời quá trời rồi, bấm vào giỏ hàng là thấy bất ngờ luôn\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc , Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Bộ này mặc ở nhà thì xinh, ra ngoài lại càng nổi bật, vừa mát mẻ vừa dễ chịu, diện được nhiều dịp lắm nghen! Có bigsize cho chị em mình tha hồ tự tin diện đẹp. Thiệt chớ bộ này đáng mua lắm luôn á, mặc ở nhà thì thoải mái mà đi chơi vẫn xinh xắn, lịch sự.  tuổi nào mặc vô vẫn tự tin nha mấy chế” vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên", "1": "người mẫu vừa đi vừa nói giọng miền nam \"Cái bộ kiểu này nó đẹp nhưng mà hơi đắt, chị em có điều kiện, có kinh tế một chút mới mua được bộ đồ kiểu này nha. Trời ơi cầm lên nó đẹp, đẹp điên luôn á chị em ơi. Phải có điều kiện mới mua cơ. Nhưng đó là mức giá ngày xưa, chứ bây giờ giá hời quá trời rồi, bấm vào giỏ hàng là thấy bất ngờ luôn\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Phải nói là bộ này mặc ưng cái bụng ghê luôn á, trời nóng cũng thấy dễ chịu, nằm máy lạnh thì càng thích, mặc từ sáng tới tối vẫn thoải mái hết sức luôn, mặc ở nhà thì xinh, đi ngủ nằm thoải mác cực kì luôn, vừa mát mẻ vừa dễ chịu! Có size cho chị em bigsize luôn, giỏ hàng góc trái đang chờ mấy bà đó!\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Trang phục đồng nhất tuyệt đối khi xoay người, cầm áo và zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam \"Quá trời cái bộ này đẹp dữ thần luôn á mấy bà! Em nghe giá mà giật mình, vừa rẻ vừa xịn xò. Bữa tình cờ đặt thử, ai dè mặc dô ưng ghê luôn! Từ ngày có bộ này là em cứ muốn lấy ra mặc quài luôn á , ai mà mê đồ mặc thoải mái là phải thử bộ này nha, mặc nhẹ tênh luôn không bó khó chịu gì hết trơn á\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Mặc dô dễ chịu hết sức mấy chị ơi, đi đứng hay ngồi nằm kiểu nào cũng thoải mái. Vải mát, nằm ngủ hông bí, hông hầm nóng gì hết trơn. Form rộng vừa phải, mặc ở nhà hay ra ngoài đều xinh, thích gì đâu luôn á, ai bigsize cũng gật gù “đáng mua lắm”. mặc nhà hay đi ngủ cũng đều xinh chốt lẹ mấy chế ơi.\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Trang phục đồng nhất tuyệt đối khi xoay người, cầm áo và zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam \"Trời ơi, mấy bữa nay nóng dữ thần, tối nằm xuống là lưng ướt nhẹp, trằn trọc hoài ngủ hông được đúng hông mấy chị? Em hồi trước cũng y chang vậy đó! Từ khi mặc bộ này là khác liền, mềm mát, nằm ngủ hông bị bí nóng gì hết trơn, Chất vải nhẹ, mặc không bí người mà nhìn gọn gàng dễ thương lắm nha mấy chế!\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"phôm rộng vừa phải, đi đứng hay nằm ngồi đều thoải mái lắm nghe. Mặc thử rồi mới thấy bộ này ưng thiệt sự luôn á, vải thì mềm nịnh tay , mặc dễ chịu mà mát lắm nghe, Đánh giá 5 sao liên tục, chị em bigsize cũng khen đáng mua lắm. Giỏ hàng góc trái kìa, bấm lẹ trước khi hết hàng nghen mấy chế ơi\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Trang phục đồng nhất tuyệt đối khi xoay người, cầm áo và zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam \"\"Cái bộ kiểu này nó đẹp nhưng mà hơi đắt, chị em có điều kiện, có kinh tế một chút mới mua được bộ đồ kiểu này nha. Trời ơi cầm lên nó đẹp, đẹp điên luôn á chị em ơi. Phải có điều kiện mới mua cơ. Nhưng đó là mức giá ngày xưa, chứ bây giờ giá hời quá trời rồi, bấm vào giỏ hàng là thấy bất ngờ luôn!\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Mấy chế mê đồ thoải mái thì phải thử bộ này nha! Đi tới đi lui hay nằm nghỉ cả ngày cũng hông thấy vướng víu gì hết.,Mấy chị coi chất vải nè, mềm, mát, mặc lên nhẹ người lắm mà giá nhỏ xíu à, mua rồi mới biết ưng cỡ nào, có size cho chị em bigsize luôn! Giỏ hàng góc trái kìa, chốt lẹ mấy bà ơi!\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Trang phục đồng nhất tuyệt đối khi xoay người, cầm áo và zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam \"\"Cái bộ kiểu này nó đẹp nhưng mà hơi đắt, chị em có điều kiện, có kinh tế một chút mới mua được bộ đồ kiểu này nha. Trời ơi cầm lên nó đẹp, đẹp điên luôn á chị em ơi. Phải có điều kiện mới mua cơ. Nhưng đó là mức giá ngày xưa, chứ bây giờ giá hời quá trời rồi, bấm vào giỏ hàng là thấy bất ngờ luôn\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Phải nói là bộ này mặc ưng cái bụng ghê luôn á! Đánh giá 5 sao liên tục, chị em bigsize cũng khen đáng mua lắm,Thiệt chớ bộ này đáng mua lắm luôn á, đi ngủ thì mát mà mặc ở nhà thì bao thoải mái luôn! Mặc ở nhà hay đi ngủ đều xinh hết trơn nha! Giỏ hàng góc trái kìa, bấm lẹ trước khi hết hàng nghen\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Trang phục đồng nhất tuyệt đối khi xoay người, cầm áo và zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam  \"Cái bộ kiểu này nó đẹp nhưng mà hơi đắt, chị em có điều kiện, có kinh tế một chút mới mua được bộ đồ kiểu này nha. Trời ơi cầm lên nó đẹp, đẹp điên luôn á chị em ơi. Phải có điều kiện mới mua cơ. Nhưng đó là mức giá ngày xưa, chứ bây giờ giá hời quá trời rồi, bấm vào giỏ hàng là thấy bất ngờ luôn\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc , Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"bộ này mặc ở nhà thì xinh, mà đi ngủ là bao mát luôn khỏi cần mở máy lạnh cũng được luôn á mấy chế, Thiệt chớ bộ này đáng mua lắm luôn á, được cái màu sắc đa dạng quá chừng tuổi nào mặc vô vẫn tự tin nha mấy chế, đủ size đủ số luôn! giỏ hàng em để sẳn góc trái chị em thích thì tham khảo thử nghe!” vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo đường may, form dáng, kiểu quần và chất liệu Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận.Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên", "2": "người mẫu vừa đi vừa nói giọng miền nam  \"quá trời cái áo này đẹp dữ thần luôn á mấy bà! em nghe giá mà giật mình luôn á, vừa rẻ vừa xịn xò nữa, bửa tình cờ thấy áo này em đặt thử mà ai dè đâu mặc dô thấy ưng ghê luôn,Mấy chị coi chất vải nè, mềm, mát, mặc lên nhẹ người lắm. Nhìn thì sang, nền nã mà giá nhỏ xíu à mấy bà, tính ra quá được luôn!.\" vừa thay đổi tư thế: người mẫu đi tới tay chạm nhẹ áo trên móc , Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Thiết kế nhìn đơn giản vậy chớ lên dáng sang dữ thần à nghen, phần cổ với vai may gọn gàng nên nhìn người thanh thoát lắm! cỡ mấy bà bigsize là mặc đẹp điên luôn! mà ta nói dịp nào mặc cũng được đi cà phê hay ăn uống cuối tuần, sinh nhật hay đi du lịch là em nó cân hết nha! bà nào mê thì tham khảo thử nha!\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước người rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận, Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam  \"Cái áo kiểu này nó đẹp nhưng mà hơi đắt, chị em có điều kiện, có kinh tế một chút mới mua được bộ đồ kiểu này nha. Trời ơi cầm lên nó đẹp, đẹp điên luôn á chị em ơi. Phải có điều kiện mới mua cơ. Nhưng đó là mức giá ngày xưa, chứ bây giờ giá hời quá trời rồi, bấm vào giỏ hàng là thấy bất ngờ luôn.\" vừa thay đổi tư thế: người mẫu đi tới tay chạm nhẹ áo trên móc , Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"mà mấy chị coi chất vải nè ta nói mát rượi luôn, thiết kế thì form chuẩn, rũ nhẹ vừa che khuyết điểm tinh tế vừa tôn nét sang trọng tự nhiên dễ phối đồ lắm nghe quần hay váy đều cân được hết, phơm đứng dáng nên đi làm đi chơi hay gặp bạn bè đều quá chừng ưng! bà nào tìm áo dễ mặc dễ phối thì tham khảo nha” vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước người rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Ưu tiên giữ nguyên sản phẩm hơn chuyển động., ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam  \"hời ơi chị em ơi, có ai giống em hông, mở tủ đồ ra mà toàn áo mặc lên là lộ dáng, nhăn nhúm nhìn muốn buồn ngang hông luôn. Kiếm quài mới gặp được cái áo này đúng kiểu chân ái, Mấy chị coi chất vải nè, mềm, mát, mặc lên nhẹ người lắm. Nhìn thì sang, nền nã mà giá nhỏ xíu à mấy bà, tính ra quá được luôn!\" vừa thay đổi tư thế: người mẫu đi tới tay chạm nhẹ áo trên móc , Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"mà mấy chị coi chất vải nè ta nói mát rượi luôn, thiết kế thì form chuẩn, rũ nhẹ vừa che khuyết điểm tinh tế vừa tôn nét sang trọng tự nhiên dễ phối đồ lắm nghe quần hay váy đều cân được hết, phơm đứng dáng nên đi làm đi chơi hay gặp bạn bè đều quá chừng ưng! bà nào tìm áo dễ mặc dễ phối thì tham khảo nha” vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước người rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên", "3": "người mẫu vừa đi vừa nói giọng miền nam  \"quá trời cái đầm này đẹp dữ thần luôn á mấy bà! em nghe giá mà giật mình luôn á, vừa rẻ vừa xịn xò nữa, bửa tình cờ thấy đầm này em đặt thử mà ai dè đâu mặc dô thấy ưng ghê luôn,Mấy chị coi chất vải nè, mềm, mát, mặc lên nhẹ người lắm. Nhìn thì sang, nền nã mà giá nhỏ xíu à mấy bà, tính ra quá được luôn!.\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc , Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Thiết kế nhìn đơn giản vậy chớ lên dáng sang dữ thần à nghen, phần cổ với vai may gọn gàng nên nhìn người thanh thoát lắm! cỡ mấy bà bigsize là mặc đẹp điên luôn! mà ta nói dịp nào mặc cũng được đi hội họp hay ăn uống cuối tuần, đám cưới đám tiệc là em nó cân hết nha! bà nào mê thì tham khảo thử nha!\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận.. Ưu tiên giữ nguyên sản phẩm hơn chuyển động, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam  \"Cái đầm kiểu này nó đẹp nhưng mà hơi đắt, chị em có điều kiện, có kinh tế một chút mới mua được cái đầm kiểu này nha. Trời ơi cầm lên nó đẹp, đẹp điên luôn á chị em ơi. Phải có điều kiện mới mua cơ. Nhưng đó là mức giá ngày xưa, chứ bây giờ giá hời quá trời rồi, bấm vào giỏ hàng là thấy bất ngờ luôn.\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc , Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Mấy chị coi chất vải nè, mềm, mát, mặc lên nhẹ người lắm, dáng đứng phôm nhìn sang mà vẫn thoải mái, lên người vừa sang vừa trẻ, đi ra ngoài hay đi dự tiệc đều nỗi bật lắm luôn! nhất là với mấy chị em bigsize như mình nè! màu sắc thì cơ bản dễ phối phụ kiện, chị nào mà còn đang loay hoay kiếm đồ đi tiệc thì tham khảo thử nha!” vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới.Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên"}};
    const mergePresets = (key, incoming) => {
      if (!Array.isArray(incoming) || !incoming.length) return;
      let cur = [];
      try { cur = JSON.parse(localStorage.getItem(key) || "[]"); if (!Array.isArray(cur)) cur = []; } catch (e) { cur = []; }
      const names = new Set(cur.map(x => String((x && x.name) || "").trim().toLowerCase()));
      for (const item of incoming) {
        const nm = String((item && item.name) || "").trim().toLowerCase();
        if (nm && !names.has(nm)) {
          cur.push(item);
          names.add(nm);
        }
      }
      localStorage.setItem(key, JSON.stringify(cur.slice(0, 20)));
    };
    mergePresets("ghepclip_cgpt_presets", data.cgpt_presets);
    mergePresets("ghepclip_flow_presets", data.flow_presets);
    mergePresets("ghepclip_tele_saved_prompts_v1", data.tele_presets);
    if (data.cgpt_prompt && !(localStorage.getItem("ghepclip_cgpt_prompt") || "").trim()) {
      localStorage.setItem("ghepclip_cgpt_prompt", data.cgpt_prompt);
    }
    if (data.flow_prompt && !(localStorage.getItem("ghepclip_flow_prompt") || "").trim()) {
      localStorage.setItem("ghepclip_flow_prompt", data.flow_prompt);
    }
    if (data.packs) {
      for (const [idx, val] of Object.entries(data.packs)) {
        const k = "ghepclip_tele_pack_override_" + idx;
        if (val && !(localStorage.getItem(k) || "").trim()) {
          localStorage.setItem(k, val);
        }
      }
    }
    localStorage.setItem("ghepclip_synced_prompts_v996", "1");
  } catch (e) {}
})();

let cgptEngine = localStorage.getItem("ghepclip_cgpt_engine") || "chatgpt";
let cgptFlowConnected = false;
function _cgptPromptStorageKey() {
  return cgptEngine === "flow" ? "ghepclip_flow_prompt" : "ghepclip_cgpt_prompt";
}
function _cgptPresetsStorageKey() {
  return cgptEngine === "flow" ? "ghepclip_flow_presets" : "ghepclip_cgpt_presets";
}
function _cgptRotateStorageKey() {
  return cgptEngine === "flow" ? "ghepclip_flow_rotate_raw" : "ghepclip_cgpt_rotate_raw";
}
function _cgptCopiesStorageKey() {
  return cgptEngine === "flow" ? "ghepclip_flow_copies_per_img" : "ghepclip_cgpt_copies_per_img";
}
function _getCgptCopiesPerImg() {
  const el = document.getElementById("cgptCopiesPerImg");
  const n = el ? Number(el.value || 1) : 1;
  return Math.max(1, Math.min(3, n));
}
let cgptRotateRaw = _loadRotateRaw(_cgptRotateStorageKey(), "ghepclip_cgpt_rotate_prompts", localStorage.getItem(_cgptPromptStorageKey()) || ""), _cgptLastRotateCount = 0;
function _getCgptRotateList() { return _parseRotatePromptBlock(cgptRotateRaw); }
function _buildCgptDraftRows() {
  const mult = _getCgptCopiesPerImg();
  const rotList = cgptPromptMode === "rotate" ? _getCgptRotateList() : [];
  const rotLen = rotList.length;
  const rows = [];
  let flatIdx = 0;
  for (let i = 0; i < cgptImages.length; i++) {
    const im = cgptImages[i];
    if (!Array.isArray(im.copyPrompts)) im.copyPrompts = [im.prompt || ""];
    if (!Array.isArray(im.copyCustom)) im.copyCustom = [Boolean(im._customPrompt)];
    for (let k = 0; k < mult; k++) {
      let pText = "";
      let rotSlot = 0;
      if (cgptPromptMode === "rotate" && rotLen) {
        rotSlot = (flatIdx % rotLen) + 1;
        if (im.copyCustom[k] && typeof im.copyPrompts[k] === "string") pText = im.copyPrompts[k];
        else { pText = rotList[flatIdx % rotLen]; im.copyPrompts[k] = pText; }
      } else {
        if (typeof im.copyPrompts[k] === "string" && (im.copyCustom[k] || k === 0 || im.copyPrompts[k])) pText = im.copyPrompts[k];
        else { pText = im.prompt || ""; im.copyPrompts[k] = pText; }
      }
      if (k === 0) { im.prompt = pText; im.rotate_slot = rotSlot; }
      rows.push({ flatIdx, imgIdx: i, copyIdx: k, mult, img: im, prompt: pText, rotate_slot: rotSlot, batch_no: im.batch_no || 0 });
      flatIdx++;
    }
  }
  return rows;
}
function onChangeCgptCopiesPerImg() {
  const mult = _getCgptCopiesPerImg();
  try { localStorage.setItem(_cgptCopiesStorageKey(), String(mult)); } catch (e) {}
  if (!cgptHasServerSession && cgptPromptMode === "rotate") {
    cgptImages.forEach(im => { im.copyCustom = []; im._customPrompt = false; });
  }
  updateCgptModeHintAndBatches();
  if (!cgptHasServerSession) renderCgptImages();
}
function _applyCgptRotateToDraftRows(reRender = false) {
  if (cgptHasServerSession || !cgptImages.length) return;
  const list = _getCgptRotateList(), n = list.length;
  cgptImages.forEach(im => {
    im.batch_no = 0;
    if (reRender) { im.copyCustom = []; im._customPrompt = false; }
  });
  const rows = _buildCgptDraftRows();
  rows.forEach(r => {
    const ta = document.getElementById("cgptRowPrompt_" + r.flatIdx);
    if (ta && document.activeElement !== ta) ta.value = r.prompt;
  });
  if (reRender || n !== _cgptLastRotateCount) { _cgptLastRotateCount = n; renderCgptImages(); }
}
function setCgptPromptMode(mode) {
  if (!["all", "per_image", "per_batch", "rotate"].includes(mode)) mode = "all";
  const prevMode = cgptPromptMode; cgptPromptMode = mode;
  try { localStorage.setItem("ghepclip_cgpt_pmode", mode); } catch (e) {}
  ["all", "per_image", "per_batch", "rotate"].forEach(m => { const b = document.getElementById("cgptModeBtn_" + m); if (b) b.classList.toggle("active", m === mode); });
  const tab = document.getElementById("tabCGPT"); if (tab) tab.classList.toggle("mode-per-image", mode === "per_image");
  const el = document.getElementById("cgptPrompt");
  if (mode === "per_batch") {
    if (prevMode === "rotate" && el) el.value = localStorage.getItem(_cgptPromptStorageKey()) || "";
    let maxB = 0; cgptImages.forEach(im => { im.rotate_slot = 0; if (im.batch_no > maxB) maxB = im.batch_no; });
    if (cgptImages.length && maxB === 0) { cgptImages.forEach(im => { im.batch_no = 1; }); maxB = 1; }
    cgptNextBatchNo = maxB + 1; cgptEditBatchNo = 0;
  } else if (mode === "rotate") {
    cgptEditBatchNo = 0;
    if (el) {
      if (!cgptRotateRaw.trim() && el.value.trim()) { cgptRotateRaw = el.value; _saveRotateRaw(_cgptRotateStorageKey(), cgptRotateRaw); }
      el.value = cgptRotateRaw;
      el.placeholder = "Dán TẤT CẢ các Prompt vào đây — mỗi Prompt cách nhau 1 dòng trống (Enter 2 lần). Ví dụ dán 10 Prompt cho 50 ảnh → tự tách và xoay vòng Ảnh 1→P1 ... Ảnh 10→P10 → lặp lại...";
      el.classList.add("expanded");
      const eb = document.getElementById("cgptExpandPromptBtn"); if (eb) eb.textContent = "⤡ Thu gọn ô ghi";
    }
    _applyCgptRotateToDraftRows(false);
  } else {
    if (prevMode === "rotate" && el) el.value = localStorage.getItem(_cgptPromptStorageKey()) || "";
    cgptEditBatchNo = 0; cgptImages.forEach(im => { im.rotate_slot = 0; });
  }
  updateCgptModeHintAndBatches();
  if (!cgptHasServerSession) renderCgptImages();
}
function updateCgptModeHintAndBatches() {
  const hint = document.getElementById("cgptPromptModeHint"), strip = document.getElementById("cgptBatchStrip");
  if (hint) {
    if (cgptPromptMode === "all") hint.textContent = "① Ghi 1 lần ở ô dưới → tự áp dụng cho tất cả ảnh";
    else if (cgptPromptMode === "per_image") hint.textContent = "② Viết / chỉnh Prompt trực tiếp ngay cạnh từng tấm ảnh trong bảng";
    else if (cgptPromptMode === "rotate") { const l = _getCgptRotateList(), mult = _getCgptCopiesPerImg(), total = cgptImages.length * mult; hint.textContent = l.length >= 2 ? (mult > 1 ? `④ Đã tách ${l.length} Prompt → xoay vòng cho ${cgptImages.length} ảnh × ${mult} = ${total} lượt tạo!` : `④ Đã tách ${l.length} Prompt (cách nhau dòng trống) → tự xoay vòng cho ${cgptImages.length || "tất cả"} ảnh!`) : "④ Dán nhiều Prompt vào 1 ô dưới — mỗi Prompt cách nhau 1 dòng trống (Enter 2 lần)"; }
    else if (cgptEditBatchNo > 0) hint.textContent = `✏️ Đang sửa Prompt Đợt ${cgptEditBatchNo} (${cgptImages.filter(im => im.batch_no === cgptEditBatchNo).length} ảnh)`;
    else hint.textContent = `③ Đang soạn Prompt cho Đợt ${cgptNextBatchNo} — bấm + Chọn ảnh / + Thư mục để nạp Đợt ${cgptNextBatchNo}`;
  }
  if (!strip) return;
  if (cgptPromptMode === "rotate") {
    strip.classList.remove("hidden");
    const list = _getCgptRotateList(), n = Math.max(1, list.length), mult = _getCgptCopiesPerImg(), total = cgptImages.length * mult;
    const badge = `<span class="sv-batch-pill active" style="cursor:default;">✅ Đã tách: ${list.length} Prompt</span>`;
    const pills = list.slice(0, 12).map((t, i) => `<span class="sv-batch-pill" style="cursor:default;opacity:0.9;" title="${escapeHtml(t.slice(0,180))}">🔁 P${i + 1}</span>`).join("") + (list.length > 12 ? `<span style="font-size:11px;color:var(--muted);">+${list.length - 12} nữa</span>` : "");
    const appBtn = cgptImages.length ? `<button class="small soft-warm" style="padding:3px 9px; font-size:11px;" onclick="_applyCgptRotateToDraftRows(true)">🔀 Chia luân phiên cho ${mult > 1 ? `${total} lượt (${cgptImages.length} ảnh × ${mult})` : `${cgptImages.length} ảnh`}</button>` : "";
    const seq = list.length >= 2 ? (mult > 1 && n === 2 ? `Mỗi ảnh tạo ${mult} lần: Lần 1→P1, Lần 2→P2${mult > 2 ? ", Lần 3→P1" : ""}!` : (mult > 1 ? `${cgptImages.length} ảnh × ${mult} = ${total} lượt (xoay vòng ${n} Prompt)` : `Ảnh 1→P1, Ảnh 2→P2${n > 2 ? ` … Ảnh ${n}→P${n}` : ""}, Ảnh ${n + 1}→P1…`)) : "Dán nhiều Prompt cách nhau 1 dòng trống (Enter 2 lần)";
    strip.innerHTML = badge + pills + appBtn + `<span style="font-size:11px; color:var(--muted); margin-left:auto;">${seq}</span>`;
    return;
  }
  if (cgptPromptMode !== "per_batch") { strip.classList.add("hidden"); strip.innerHTML = ""; return; }
  strip.classList.remove("hidden");
  const counts = new Map(); cgptImages.forEach(im => { const b = Number(im.batch_no || 1); counts.set(b, (counts.get(b) || 0) + 1); });
  const bNums = Array.from(counts.keys()).sort((a, b) => a - b);
  const pills = bNums.map(b => `<span class="sv-batch-pill ${cgptEditBatchNo === b ? "active" : ""}" onclick="selectCgptEditBatch(${b})">📦 Đợt ${b} (${counts.get(b)} ảnh)</span>`).join("");
  const newPill = `<span class="sv-batch-pill ${cgptEditBatchNo === 0 ? "active" : ""}" onclick="selectCgptEditBatch(0)">➕ Đợt mới (#${cgptNextBatchNo})</span>`;
  const b1 = counts.get(1) || 0;
  const cloneBtn = b1 > 0 ? `<button class="small soft-warm" style="padding:3px 9px; font-size:11px;" onclick="cloneCgptBatch1ToNew()">🧬 Dùng lại ${b1} ảnh Đợt 1 → Đợt ${cgptNextBatchNo}</button>` : "";
  const mult = _getCgptCopiesPerImg();
  const sum = bNums.length ? `<span style="font-size:11px; color:var(--muted); margin-left:auto;">Tổng: <b style="color:#f1f5f9;">${mult > 1 ? `${cgptImages.length} ảnh × ${mult} = ${cgptImages.length * mult} lượt` : `${cgptImages.length} ảnh`} • ${bNums.length} đợt</b></span>` : `<span style="font-size:11px; color:var(--muted);">Nhập Prompt 1 → up ảnh (Đợt 1) → đổi Prompt 2 → up tiếp (Đợt 2)...</span>`;
  strip.innerHTML = pills + newPill + cloneBtn + sum;
}
function selectCgptEditBatch(bNo) {
  cgptEditBatchNo = Number(bNo || 0);
  const el = document.getElementById("cgptPrompt");
  if (el && cgptEditBatchNo > 0) { const first = cgptImages.find(im => im.batch_no === cgptEditBatchNo); if (first) el.value = first.prompt || ""; }
  updateCgptModeHintAndBatches();
  if (el) el.focus();
}
function cloneCgptBatch1ToNew() {
  const b1 = cgptImages.filter(im => Number(im.batch_no || 1) === 1);
  if (!b1.length) return alert("Chưa có ảnh ở Đợt 1 để nhân đôi.");
  const promptTxt = (document.getElementById("cgptPrompt").value || "").trim();
  if (!promptTxt) return alert(`Hãy nhập Prompt cho Đợt ${cgptNextBatchNo} ở ô phía dưới trước rồi bấm nút này!`);
  const bNo = cgptNextBatchNo++; cgptEditBatchNo = 0;
  b1.forEach(im => cgptImages.push({ path: im.path, name: im.name, stem: im.stem, prompt: promptTxt, batch_no: bNo, _customPrompt: false }));
  updateCgptModeHintAndBatches(); renderCgptImages();
}
function loadCgptPromptLocal() { const el = document.getElementById("cgptPrompt"); if (el) { const s = localStorage.getItem(_cgptPromptStorageKey()); if (s) el.value = s; } renderCgptSavedPrompts(); setCgptPromptMode(cgptPromptMode); }
function saveCgptPromptLocal() { const el = document.getElementById("cgptPrompt"); if (el) localStorage.setItem(_cgptPromptStorageKey(), el.value); }
function onCgptSharedPromptInput() {
  const shared = (document.getElementById("cgptPrompt").value || "");
  if (cgptPromptMode === "rotate") { cgptRotateRaw = shared; _saveRotateRaw(_cgptRotateStorageKey(), cgptRotateRaw); _applyCgptRotateToDraftRows(false); updateCgptModeHintAndBatches(); return; }
  saveCgptPromptLocal();
  if (cgptHasServerSession || !cgptImages.length) return;
  const mult = _getCgptCopiesPerImg();
  if (cgptPromptMode === "all") {
    cgptImages.forEach((im, idx) => {
      if (!Array.isArray(im.copyPrompts)) im.copyPrompts = [im.prompt || ""];
      if (!Array.isArray(im.copyCustom)) im.copyCustom = [Boolean(im._customPrompt)];
      if (!im._customPrompt) im.prompt = shared;
      for (let k = 0; k < mult; k++) {
        if (!im.copyCustom[k]) {
          im.copyPrompts[k] = shared;
          const ta = document.getElementById("cgptRowPrompt_" + (idx * mult + k));
          if (ta && document.activeElement !== ta) ta.value = shared;
        }
      }
    });
  } else if (cgptPromptMode === "per_batch" && cgptEditBatchNo > 0) {
    cgptImages.forEach((im, idx) => {
      if (Number(im.batch_no || 0) === cgptEditBatchNo) {
        if (!Array.isArray(im.copyPrompts)) im.copyPrompts = [im.prompt || ""];
        if (!Array.isArray(im.copyCustom)) im.copyCustom = [];
        im.prompt = shared;
        for (let k = 0; k < mult; k++) {
          im.copyPrompts[k] = shared; im.copyCustom[k] = false;
          const ta = document.getElementById("cgptRowPrompt_" + (idx * mult + k));
          if (ta && document.activeElement !== ta) ta.value = shared;
        }
      }
    });
  }
}
function applyCgptSharedPromptToAllRows() {
  if (cgptPromptMode === "rotate" && !cgptHasServerSession) {
    cgptRotateRaw = document.getElementById("cgptPrompt").value || ""; _saveRotateRaw(_cgptRotateStorageKey(), cgptRotateRaw);
    if (!_getCgptRotateList().length) { alert("Hãy dán các Prompt luân phiên (cách nhau 1 dòng trống) vào ô phía trên trước."); return; }
    cgptImages.forEach(im => { im._customPrompt = false; im.copyCustom = []; });
    _applyCgptRotateToDraftRows(true);
    return;
  }
  const shared = (document.getElementById("cgptPrompt").value || "").trim();
  if (!shared) return alert("Hãy nhập câu lệnh Prompt ở ô phía trên trước.");
  saveCgptPromptLocal();
  if (cgptHasServerSession) {
    api("/api/cgpt/update_prompt", { prompt: shared }).then(() => {
      document.querySelectorAll("#cgptTableBody textarea.qt-prompt").forEach(ta => {
        if (ta.dataset.status === "pending" || ta.dataset.status === "error") ta.value = shared;
      });
      pollCgptStatus();
    }).catch(e => alert(e.message));
    return;
  }
  const mult = _getCgptCopiesPerImg();
  cgptImages.forEach((im, idx) => {
    im.prompt = shared; im._customPrompt = false;
    im.copyPrompts = Array(mult).fill(shared); im.copyCustom = Array(mult).fill(false);
    for (let k = 0; k < mult; k++) {
      const ta = document.getElementById("cgptRowPrompt_" + (idx * mult + k));
      if (ta) ta.value = shared;
    }
  });
}
function onCgptDraftPromptChange(imgIdx, copyIdx, val) {
  const im = cgptImages[imgIdx];
  if (!im) return;
  if (!Array.isArray(im.copyPrompts)) im.copyPrompts = [im.prompt || ""];
  if (!Array.isArray(im.copyCustom)) im.copyCustom = [Boolean(im._customPrompt)];
  im.copyPrompts[copyIdx] = val; im.copyCustom[copyIdx] = true;
  if (copyIdx === 0) { im.prompt = val; im._customPrompt = true; }
}
async function onCgptServerPromptBlur(taskId, val) { try { await api("/api/cgpt/update_item_prompt", { task_id: taskId, prompt: val }); } catch (e) {} }
function clearCgptPromptBox() { const el = document.getElementById("cgptPrompt"); if (el) { el.value = ""; saveCgptPromptLocal(); el.focus(); } }
function _getSavedCgptPresets() { try { const a = JSON.parse(localStorage.getItem(_cgptPresetsStorageKey()) || "[]"); if (Array.isArray(a)) return a; } catch (e) {} return []; }
function saveCurrentCgptPromptPreset() {
  const txt = (document.getElementById("cgptPrompt").value || "").trim();
  if (!txt) return alert("Hãy nhập Prompt trước.");
  const name = prompt("Đặt tên cho Prompt này:", "Prompt của tôi");
  if (!name || !name.trim()) return;
  const list = _getSavedCgptPresets().filter(x => x.name.toLowerCase() !== name.trim().toLowerCase());
  list.unshift({ name: name.trim(), text: txt });
  localStorage.setItem(_cgptPresetsStorageKey(), JSON.stringify(list.slice(0, 15)));
  renderCgptSavedPrompts();
}
function useSavedCgptPreset(idx) { const list = _getSavedCgptPresets(); if (list[idx]) { document.getElementById("cgptPrompt").value = list[idx].text; onCgptSharedPromptInput(); } }
function deleteSavedCgptPreset(idx) { const list = _getSavedCgptPresets(); list.splice(idx, 1); localStorage.setItem(_cgptPresetsStorageKey(), JSON.stringify(list)); renderCgptSavedPrompts(); }
function renderCgptSavedPrompts() {
  const bar = document.getElementById("cgptSavedPromptsBar");
  if (!bar) return;
  const saved = _getSavedCgptPresets();
  bar.innerHTML = `${saved.length ? '<span style="font-size:11px; color:var(--muted); align-self:center;">⭐ Mẫu đã lưu:</span>' : ''}` +
    saved.map((p, i) => `<span class="pill" style="display:inline-flex;align-items:center;gap:4px;padding:2px 8px;font-size:11px;cursor:pointer;" onclick="useSavedCgptPreset(${i})">⭐ ${escapeHtml(p.name)} <span style="opacity:0.65;font-weight:700;" onclick="event.stopPropagation();deleteSavedCgptPreset(${i})">×</span></span>`).join("");
}
async function applyCgptPromptLive() {
  const txt = (document.getElementById("cgptPrompt").value || "").trim();
  if (!txt) return alert("Ô Prompt đang trống.");
  saveCgptPromptLocal();
  try { await api("/api/cgpt/update_prompt", { prompt: txt }); pollCgptStatus(); } catch (e) { alert(e.message); }
}
function fillCgptPromptPreset(kind) {
  const el = document.getElementById("cgptPrompt");
  if (!el) return;
  if (kind === "fashion") el.value = "Create image with aspect ratio 9:16: Tạo từng bức ảnh riêng lẻ người mẫu nữ Việt Nam 30-35 tuổi, xinh đẹp, phúc hậu, da trắng sáng, thân hình đầy đặn tóc dài nâu đen uốn sóng kiểu Hàn Quốc, trang điểm nhẹ, môi đỏ hồng, mỉm cười duyên dáng, nhìn thẳng camera. Dáng người đầy đặn tự nhiên, form trung niên thực tế, không gầy, không slim, ánh sáng trong trẻo không bị ám vàng. Người mẫu đứng chính diện, toàn thân, mặc đúng bộ đồ trong ảnh, tay phải giơ ngang vai cầm móc treo gỗ màu be treo thêm 1 bộ đồ giống hệt bộ đồ người mẫu đang mặc hướng về camera, tay trái thả nhẹ bên hông. Hậu cảnh là phòng khách hiện đại sang trọng, ảnh chân thực 4K, tỷ lệ 9:16.";
  else if (kind === "pants") el.value = "Create image with aspect ratio 9:16: Tạo ảnh chân thực 4K người mẫu nữ Việt Nam đứng chính diện toàn thân trong shop thời trang sáng đẹp, mặc đúng chiếc quần trong ảnh đầu vào (giữ chuẩn 100% phom dáng, màu sắc và chi tiết cạp quần), phối áo đơn giản tôn dáng quần, ánh sáng tự nhiên trong trẻo, tỷ lệ 9:16.";
  else el.value = "Create image with aspect ratio 9:16: Ảnh chụp chân thực 4K món ăn và bao bì sản phẩm giống hệt trong ảnh đầu vào, bày trên quầy phố Việt Nam sáng đẹp, nền kệ trưng bày hàng phía sau rõ nét, ánh sáng tự nhiên hấp dẫn ngon mắt, tỷ lệ 9:16.";
  onCgptSharedPromptInput();
}
async function copyCgptPromptOnly() {
  const txt = (document.getElementById("cgptPrompt").value || "").trim();
  if (!txt) return alert("Chưa có Prompt.");
  try { await navigator.clipboard.writeText(txt); } catch (e) { document.getElementById("cgptPrompt").select(); document.execCommand("copy"); }
}
const cgptDraftByEng = {
  chatgpt: { images: [], outDir: "", customOutDir: false, nextBatchNo: 1, hasSession: false },
  flow: { images: [], outDir: "", customOutDir: false, nextBatchNo: 1, hasSession: false },
};

function setCgptEngine(eng) {
  const nextEng = eng === "flow" ? "flow" : "chatgpt";
  const prevEng = (typeof cgptEngine !== "undefined" ? cgptEngine : "chatgpt");
  const changed = prevEng !== nextEng;
  const el = document.getElementById("cgptPrompt");
  const outEl = document.getElementById("cgptOutFolder");
  if (changed) {
    if (el) {
      if (cgptPromptMode === "rotate") {
        cgptRotateRaw = el.value || "";
        _saveRotateRaw(_cgptRotateStorageKey(), cgptRotateRaw);
      } else {
        localStorage.setItem(_cgptPromptStorageKey(), el.value || "");
      }
    }
    cgptDraftByEng[prevEng] = {
      images: Array.isArray(cgptImages) ? cgptImages.slice() : [],
      outDir: outEl ? outEl.value : "",
      customOutDir: Boolean(cgptCustomOutDir),
      nextBatchNo: Number(cgptNextBatchNo || 1),
      hasSession: Boolean(cgptHasServerSession),
    };
  }
  cgptEngine = nextEng;
  try { localStorage.setItem("ghepclip_cgpt_engine", cgptEngine); } catch (e) {}
  const bC = document.getElementById("cgptEngBtn_chatgpt");
  const bF = document.getElementById("cgptEngBtn_flow");
  if (bC) bC.classList.toggle("active", cgptEngine === "chatgpt");
  if (bF) bF.classList.toggle("active", cgptEngine === "flow");
  const tC = document.getElementById("tabCgptBtn");
  const tF = document.getElementById("tabFlowBtn");
  const tabC = document.getElementById("tabCGPT");
  if (tabC && !tabC.classList.contains("hidden")) {
    if (tC) tC.classList.toggle("active", cgptEngine === "chatgpt");
    if (tF) tF.classList.toggle("active", cgptEngine === "flow");
  }
  const openBtn = document.getElementById("cgptOpenWebBtn");
  if (openBtn) {
    openBtn.textContent = cgptEngine === "flow" ? "🌊 Mở Google Flow" : "👻 Mở ẩn ChatGPT";
  }
  const ncSel = document.getElementById("cgptNewChatEvery");
  if (ncSel) ncSel.classList.toggle("hidden", cgptEngine === "flow");
  if (changed) {
    const dst = cgptDraftByEng[nextEng] || { images: [], outDir: "", customOutDir: false, nextBatchNo: 1, hasSession: false };
    cgptImages = dst.images.slice();
    cgptCustomOutDir = dst.customOutDir;
    cgptNextBatchNo = dst.nextBatchNo;
    cgptHasServerSession = false;
    cgptTableKey = "";
    if (outEl) outEl.value = dst.outDir || "";
    const pBanner = document.getElementById("cgptPauseBanner");
    if (pBanner) pBanner.classList.add("hidden");
    const startBtn = document.getElementById("startCgptBtn");
    if (startBtn) {
      startBtn.classList.remove("btn-running-red");
      startBtn.disabled = false;
      startBtn.textContent = "▶ Bắt đầu tạo ảnh";
    }
    ["cgptPauseBtn", "cgptSkipBtn", "cgptCancelBtn", "cgptRetryFailedBtn", "cgptApplyPromptLiveBtn", "cgptClearDoneBtn"].forEach(id => {
      const b = document.getElementById(id);
      if (b) b.classList.add("hidden");
    });
    const pf0 = document.getElementById("cgptProgFill"); if (pf0) pf0.style.width = "0%";
    const pt0 = document.getElementById("cgptProgTitle"); if (pt0) pt0.textContent = "Sẵn sàng";
    const ps0 = document.getElementById("cgptProgSub"); if (ps0) ps0.textContent = "";
    const lb0 = document.getElementById("cgptLogBox");
    if (lb0) lb0.textContent = nextEng === "flow" ? "Nhật ký tạo ảnh Google Flow sẽ hiện trực tiếp tại đây..." : "Nhật ký tạo ảnh ChatGPT Plus sẽ hiện trực tiếp tại đây...";
    if (typeof renderCgptImages === "function") renderCgptImages();
  }
  const copiesSel = document.getElementById("cgptCopiesPerImg");
  if (copiesSel) {
    let savedCopies = "1";
    try { savedCopies = localStorage.getItem(_cgptCopiesStorageKey()) || "1"; } catch (e) {}
    copiesSel.value = ["1", "2", "3"].includes(savedCopies) ? savedCopies : "1";
  }
  if (el) {
    el.placeholder = cgptEngine === "flow"
      ? "Nhập câu lệnh riêng cho Google Flow (chạy song song độc lập với ChatGPT)..."
      : "Nhập Prompt tạo ảnh ChatGPT Plus...";
    cgptRotateRaw = _loadRotateRaw(_cgptRotateStorageKey(), "", "");
    if (cgptPromptMode === "rotate") {
      el.value = cgptRotateRaw || "";
    } else {
      el.value = localStorage.getItem(_cgptPromptStorageKey()) || "";
    }
    if (cgptPromptMode === "all" && !cgptHasServerSession && Array.isArray(cgptImages) && cgptImages.length) {
      const pVal = el.value || "";
      const mult = _getCgptCopiesPerImg();
      cgptImages.forEach(im => {
        im.prompt = pVal;
        im.copyPrompts = Array(mult).fill(pVal);
        im.copyCustom = Array(mult).fill(false);
      });
    }
  }
  if (!cgptHasServerSession) {
    updateCgptModeHintAndBatches();
    if (typeof renderCgptImages === "function") renderCgptImages();
  }
  if (typeof renderCgptSavedPrompts === "function") renderCgptSavedPrompts();
  _updateCgptConnBadge();
  if (changed && typeof pollCgptStatus === "function") pollCgptStatus();
}
function _updateCgptConnBadge() {
  const bar = document.getElementById("cgptExtBar");
  const badge = document.getElementById("cgptExtBadge");
  if (!bar || !badge) return;
  const ok = cgptEngine === "flow" ? cgptFlowConnected : cgptExtConnected;
  bar.classList.toggle("connected", ok);
  badge.className = ok ? "pill ok" : "pill warn";
  if (cgptEngine === "flow") {
    badge.textContent = ok ? "🟢 Đã nối Google Flow" : "⚪ Chưa nối Google Flow";
  } else {
    badge.textContent = ok ? "🟢 Đã nối ChatGPT Plus" : "⚪ Chưa nối ChatGPT Chrome";
  }
}

async function openCgptWeb() {
  if (cgptEngine === "flow") {
    window.open("https://flow.google.com/", "_blank");
    startCgptStatusPolling();
    return;
  }
  const hideCb = document.getElementById("cgptHideChrome");
  const hidden = hideCb ? Boolean(hideCb.checked) : true;
  try {
    await api("/api/worker_window/open", { service: "chatgpt", hidden });
    startCgptStatusPolling();
  } catch (e) {
    window.open("https://chatgpt.com/", "_blank");
  }
}
setTimeout(() => { try { setCgptEngine(cgptEngine); } catch (e) {} }, 50);
async function onToggleWorkerHide(service, hidden) {
  try { localStorage.setItem("ghepclip_hide_" + service, hidden ? "1" : "0"); await api("/api/worker_window/visibility", { service, hidden }); } catch (e) {}
}
async function openCgptExtFolder() { try { await api("/api/cgpt/open_ext_folder", {}); } catch (e) { alert(e.message); } }
let cgptCustomOutDir = false;
async function pickCgptImages() {
  try {
    const r = await api("/api/cgpt/pick_images", { prompt: "Chọn nhiều ảnh sản phẩm" });
    if (r.paths && r.paths.length) {
      if (cgptHasServerSession) { try { await api("/api/cgpt/clear", {}); } catch (e) {} cgptHasServerSession = false; cgptTableKey = ""; cgptImages = []; cgptCustomOutDir = false; }
      const wasEmpty = (cgptImages.length === 0);
      const shared = (document.getElementById("cgptPrompt").value || "");
      if (cgptPromptMode === "per_batch") {
        const bNo = cgptNextBatchNo++; cgptEditBatchNo = 0;
        r.paths.forEach(p => { const name = baseName(p); cgptImages.push({ path: p, name, stem: name.replace(/\.[^.]+$/, ""), prompt: shared, batch_no: bNo, _customPrompt: false }); });
      } else {
        const seen = new Set(cgptImages.map(x => x.path));
        r.paths.forEach(p => { if (!seen.has(p)) { const name = baseName(p); cgptImages.push({ path: p, name, stem: name.replace(/\.[^.]+$/, ""), prompt: cgptPromptMode === "per_image" ? "" : shared, batch_no: 0, _customPrompt: cgptPromptMode === "per_image" }); } });
      }
      const outEl = document.getElementById("cgptOutFolder");
      if (outEl && (wasEmpty || !outEl.value.trim() || !cgptCustomOutDir)) { outEl.value = joinPath(dirName(cgptImages[0].path), "chatgpt_anh_xong"); cgptCustomOutDir = false; }
      if (cgptPromptMode === "rotate") _applyCgptRotateToDraftRows(false);
      updateCgptModeHintAndBatches(); renderCgptImages();
    }
  } catch (e) { alert(e.message); }
}
async function pickCgptImageFolder() {
  try {
    const r = await api("/api/pick_folder", { prompt: "Chọn thư mục chứa ảnh sản phẩm" });
    if (r.path) {
      if (cgptHasServerSession) { try { await api("/api/cgpt/clear", {}); } catch (e) {} cgptHasServerSession = false; cgptTableKey = ""; cgptImages = []; cgptCustomOutDir = false; }
      const wasEmpty = (cgptImages.length === 0);
      const res = await api("/api/cgpt/scan_images", { folder: r.path });
      const imgs = res.images || [];
      if (!imgs.length) return alert("Không tìm thấy file ảnh nào trong thư mục này.");
      const shared = (document.getElementById("cgptPrompt").value || "");
      if (cgptPromptMode === "per_batch") {
        const bNo = cgptNextBatchNo++; cgptEditBatchNo = 0;
        imgs.forEach(im => cgptImages.push({ ...im, prompt: shared, batch_no: bNo, _customPrompt: false }));
      } else {
        cgptImages = imgs.map(im => ({ ...im, prompt: cgptPromptMode === "per_image" ? "" : shared, batch_no: 0, _customPrompt: cgptPromptMode === "per_image" }));
      }
      if (cgptPromptMode === "rotate") _applyCgptRotateToDraftRows(false);
      const outEl = document.getElementById("cgptOutFolder");
      if (outEl && (wasEmpty || cgptPromptMode !== "per_batch" || !outEl.value.trim())) { outEl.value = joinPath(r.path, "chatgpt_anh_xong"); cgptCustomOutDir = false; }
      updateCgptModeHintAndBatches(); renderCgptImages();
    }
  } catch (e) { alert(e.message); }
}
function clearCgptImages() { cgptImages = []; cgptTableKey = ""; cgptNextBatchNo = 1; cgptEditBatchNo = 0; cgptCustomOutDir = false; const oe = document.getElementById("cgptOutFolder"); if (oe) oe.value = ""; updateCgptModeHintAndBatches(); renderCgptImages(); }
function removeCgptImage(idx) { cgptImages.splice(idx, 1); if (cgptPromptMode === "rotate") _applyCgptRotateToDraftRows(false); updateCgptModeHintAndBatches(); renderCgptImages(); }
function renderCgptImages() {
  const tbody = document.getElementById("cgptTableBody"), pill = document.getElementById("cgptImgCount"), btn = document.getElementById("startCgptBtn");
  const n = cgptImages.length, mult = _getCgptCopiesPerImg(), totalImgs = n * mult, engLabel = cgptEngine === "flow" ? "Flow" : "ChatGPT";
  if (!n) {
    if (pill) { pill.textContent = "0 ảnh"; pill.className = "pill"; }
    if (btn) btn.textContent = "▶ Bắt đầu tạo ảnh";
    if (tbody) tbody.innerHTML = `<tr><td colspan="7" style="text-align:center; padding:54px 16px; color:var(--muted);"><div style="font-size:26px; margin-bottom:6px;">✨</div>Bấm <b>+ Chọn ảnh</b> hoặc <b>+ Chọn thư mục</b> ở trên — mỗi ảnh sẽ hiện 1 dòng kèm Prompt &amp; trạng thái trực quan tại đây!</td></tr>`;
    return;
  }
  if (pill) { pill.textContent = mult > 1 ? `${n} ảnh × ${mult} = ${totalImgs} lượt` : `${n} ảnh`; pill.className = "pill ok"; }
  if (btn) btn.textContent = mult > 1 ? `▶ Tạo ${totalImgs} ảnh ${engLabel} (×${mult})` : `▶ Tạo ${totalImgs} ảnh ${engLabel}`;
  if (!tbody) return;
  const rows = _buildCgptDraftRows();
  tbody.innerHTML = rows.map(r => {
    const img = r.img;
    const copyTag = r.mult > 1 ? `<span style="display:inline-block; padding:1px 6px; border-radius:999px; font-size:10.5px; font-weight:700; margin-left:4px; background:${r.copyIdx === 0 ? 'rgba(52,211,153,0.16); color:#6ee7b7; border:1px solid rgba(52,211,153,0.35)' : 'rgba(251,191,36,0.16); color:#fcd34d; border:1px solid rgba(251,191,36,0.35)'};">Lần ${r.copyIdx + 1}/${r.mult}</span>` : "";
    return `<tr><td class="qt-idx">${r.flatIdx+1}</td><td><img class="qt-thumb" loading="lazy" src="/api/image?path=${encodeURIComponent(img.path)}" alt="" onclick="previewFullImage('${encodeURIComponent(img.path)}','${encodeURIComponent(img.name)}')" /></td><td><div class="qt-fname" title="${escapeHtml(img.name)}">${escapeHtml(img.name)}</div><div class="qt-sub">Ảnh gốc #${r.imgIdx+1}${copyTag}</div>${_batchBadgeHtml(r.batch_no, r.rotate_slot)}</td><td><textarea id="cgptRowPrompt_${r.flatIdx}" class="qt-prompt" rows="3" oninput="onCgptDraftPromptChange(${r.imgIdx}, ${r.copyIdx}, this.value)">${escapeHtml(r.prompt || "")}</textarea></td><td><span class="qt-status-pill st-pending">⏳ Chờ chạy</span></td><td style="color:var(--muted); font-size:11px;">Chưa tạo</td><td><div class="qt-act-btns"><button class="qt-act-btn del" title="${r.mult > 1 ? `Bỏ ảnh #${r.imgIdx+1} (cả ${r.mult} lượt)` : 'Bỏ dòng này'}" onclick="removeCgptImage(${r.imgIdx})">✕</button></div></td></tr>`;
  }).join("");
}
async function browseCgptOutFolder() { try { const r = await api("/api/pick_folder", { prompt: "Chọn thư mục lưu ảnh ChatGPT" }); if (r.path) { document.getElementById("cgptOutFolder").value = r.path; cgptCustomOutDir = true; } } catch (e) { alert(e.message); } }
async function startCgptBatch() {
  if (!cgptImages.length && cgptHasServerSession && window._cgptServerPendingCount > 0) {
    try { await api("/api/cgpt/resume_pending", {}); startCgptStatusPolling(); } catch (e) { alert(e.message); }
    return;
  }
  if (!cgptImages.length) return alert("Hãy bấm + Chọn ảnh hoặc + Chọn thư mục trước.");
  if (cgptPromptMode === "rotate") { cgptRotateRaw = document.getElementById("cgptPrompt").value || ""; _saveRotateRaw(_cgptRotateStorageKey(), cgptRotateRaw); _applyCgptRotateToDraftRows(false); }
  const draftRows = _buildCgptDraftRows();
  const rotList = cgptPromptMode === "rotate" ? _getCgptRotateList() : [];
  const prompt = cgptPromptMode === "rotate" ? (rotList[0] || "") : (document.getElementById("cgptPrompt").value || "").trim();
  const hasRowPrompt = draftRows.some(r => (r.prompt || "").trim());
  if (!prompt && !hasRowPrompt) return alert("Hãy điền Prompt trước.");
  const outDir = (document.getElementById("cgptOutFolder").value || "").trim();
  if (!outDir) return alert("Hãy chọn thư mục lưu.");
  if (cgptPromptMode !== "rotate") saveCgptPromptLocal();
  const activeConn = cgptEngine === "flow" ? cgptFlowConnected : cgptExtConnected;
  if (!activeConn) {
    const label = cgptEngine === "flow" ? "Google Flow (flow.google.com)" : "ChatGPT Plus (chatgpt.com)";
    const ok = confirm(`Chưa thấy tab ${label} nối tiện ích Chrome.\n\nBạn vẫn muốn xếp hàng đợi sẵn (mở tab ${label} là tự chạy ngay)?`);
    if (!ok) return;
  }
  try {
    cgptTableKey = "";
    const ar = document.getElementById("cgptAutoRetryEnd");
    await api("/api/cgpt/start", { images: draftRows.map(r => ({ path: r.img.path, name: r.img.name, prompt: (r.prompt || "").trim() || prompt, batch_no: r.batch_no || 0 })), prompt, output_dir: outDir, delay_sec: Number(document.getElementById("cgptDelaySec").value || 10), new_chat_every: Number(document.getElementById("cgptNewChatEvery").value || 8), skip_existing: false, auto_retry_end: ar ? Boolean(ar.checked) : true, engine: cgptEngine });
    startCgptStatusPolling();
  } catch (e) { alert(e.message); }
}
function startCgptStatusPolling() { if (cgptPollTimer) clearInterval(cgptPollTimer); pollCgptStatus(); cgptPollTimer = setInterval(pollCgptStatus, 1800); }
function _explainErrorReasonAndFix(rawMsg) {
  const s = String(rawMsg || "").trim(), low = s.toLowerCase();
  if (low.includes("đã dừng") || low.includes("đã bỏ qua") || low.includes("bỏ qua")) return null;
  if (low.includes("ổ cứng") || low.includes("download.save_as: canceled") || low.includes("no space left") || low.includes("enospc") || low.includes("đầy")) return { reason: "Ổ cứng sắp đầy hoặc bị hủy tải", fix: "Dọn trống ít nhất 3–5 GB (Thùng rác / clip cũ) rồi bấm ↻ Tạo lại." };
  if (low.includes("menu 📎") || low.includes("khung gửi ảnh") || low.includes("attach")) return { reason: "Telegram Web chưa bung được menu gửi ảnh 📎", fix: "Bấm 'Mở Telegram Web K' để tải lại đúng khung chat Bot, rồi bấm ↻ Tạo lại." };
  if (low.includes("hết lượt") || low.includes("quota") || low.includes("gia hạn") || low.includes("muagoi") || low.includes("cần 1 video")) return { reason: "Tài khoản Bot đã hết lượt tạo", fix: "Nạp thêm gói trên Bot hoặc đổi sang con Bot khác rồi bấm Tiếp tục." };
  if (low.includes("quá tải") || low.includes("rate") || low.includes("quá nhanh") || low.includes("limit") || low.includes("too many")) return { reason: "Bot đang bị quá tải tạm thời", fix: "Đợi 30 giây hoặc tăng 'Nghỉ' lên 8s rồi bấm Tiếp tục / ↻ Tạo lại." };
  if (low.includes("locator.click") || low.includes("tải video từ telegram") || low.includes("nút tải video") || low.includes("bong bóng video")) return { reason: "Telegram Web bị nghẹt bộ nhớ đệm lúc tải video", fix: "Không cần làm gì — tool đã ghi nhớ video Bot tạo sẵn, cuối lượt tự dọn bộ nhớ đệm & tải lại đúng video đó (không tốn lượt Grok)." };
  if (low.includes("timeout") || low.includes("quá thời gian") || low.includes("chưa nhận được video") || low.includes("chưa trả video") || low.includes("quá lâu")) return { reason: "Bot xử lý lâu hơn thời gian chờ", fix: "Tăng ô 'Chờ' lên 8–10 phút rồi bấm nút ↻ tạo lại dòng này." };
  if (low.includes("xác nhận tạo") || low.includes("không bấm được") || low.includes("thông số")) return { reason: "Bot phản hồi chậm hoặc đang kẹt ở menu cũ", fix: "Gõ /cancel trong Telegram Web rồi bấm nút ↻ tạo lại dòng này." };
  if (low.includes("không thấy file ảnh") || low.includes("no such file") || low.includes("filenotfound")) return { reason: "Ảnh gốc đã bị dời hoặc xoá khỏi máy", fix: "Bấm '+ Chọn ảnh' chọn lại tấm ảnh đó từ vị trí hiện tại." };
  if (low.includes("qr") || low.includes("đăng nhập") || low.includes("chưa nối") || low.includes("extension") || low.includes("chatgpt")) return { reason: "Chưa kết nối hoặc chưa đăng nhập trình duyệt", fix: "Bấm nút mở Chrome (Telegram / ChatGPT), đăng nhập sẵn rồi bấm Tiếp tục." };
  if (low.includes("ffmpeg") || low.includes("moov") || low.includes("invalid data") || low.includes("codec") || low.includes("corrupt")) return { reason: "File video gốc bị lỗi hoặc tải chưa xong", fix: "Mở xem thử clip gốc có lỗi không, hoặc đổi Tuỳ chọn xuất sang 'Chuẩn hoá MP4' rồi ghép lại." };
  return { reason: s || "Lỗi kết nối tạm thời", fix: "Kiểm tra mạng & cửa sổ Bot/ChatGPT rồi bấm nút ↻ ở cuối dòng để chạy lại." };
}
function _renderErrorFixTip(rawMsg) {
  const info = _explainErrorReasonAndFix(rawMsg);
  return info ? `<div class="err-fix-tip">💡 <b>Cách xử lý:</b> ${escapeHtml(info.fix)}</div>` : "";
}
function _formatStatusBadge(status, message) {
  const ico = status === "done" ? "✓" : status === "running" ? "⚡" : status === "error" ? "✗" : status === "skipped" ? "⏭" : status === "cancelled" ? "⏹" : "⏳";
  if (status === "error") {
    const info = _explainErrorReasonAndFix(message);
    const pill = `<span class="qt-status-pill st-error" title="${escapeHtml(message || '')}">${ico} ${escapeHtml(message || status)}</span>`;
    return info ? (pill + `<div class="err-fix-tip">💡 <b>Giải pháp:</b> ${escapeHtml(info.fix)}</div>`) : pill;
  }
  return `<span class="qt-status-pill st-${escapeHtml(status)}">${ico} ${escapeHtml(message || status)}</span>`;
}
function _renderCgptOutputCell(it) {
  if ((it.status === "done" || it.status === "skipped") && it.output_path) {
    return `<div class="qt-out-wrap"><div class="qt-out-thumb-box"><img loading="lazy" src="/api/image?path=${encodeURIComponent(it.output_path)}&v=${Math.floor(it.elapsed_sec || 1)}" alt="" onclick="previewFullImage('${encodeURIComponent(it.output_path)}','${encodeURIComponent(it.output_name)}')" /></div><div style="min-width:0;"><div class="qt-fname" style="max-width:105px; color:#6ee7b7;" title="${escapeHtml(it.output_name)}">${escapeHtml(it.output_name)}</div><div class="qt-sub" style="max-width:105px;">Bấm ảnh để phóng to</div></div></div>`;
  }
  if (it.status === "running") return `<span style="font-size:11px; color:#5eead4;">⏳ Đang vẽ 4K...</span>`;
  return `<span style="font-size:11px; color:var(--muted);">—</span>`;
}
function _syncCgptTable(items) {
  const tbody = document.getElementById("cgptTableBody");
  if (!tbody) return;
  const structKey = items.map(it => it.task_id).join("|");
  if (structKey !== cgptTableKey) {
    cgptTableKey = structKey;
    tbody.innerHTML = items.map(it => `<tr data-task-id="${escapeHtml(it.task_id)}" class="row-${escapeHtml(it.status)}"><td class="qt-idx">${it.index+1}</td><td><img class="qt-thumb" loading="lazy" src="/api/image?path=${encodeURIComponent(it.image_path)}" alt="" onclick="previewFullImage('${encodeURIComponent(it.image_path)}','${encodeURIComponent(it.image_name)}')" /></td><td><div class="qt-fname" title="${escapeHtml(it.image_name)}">${escapeHtml(it.image_name)}</div><div class="qt-sub">→ ${escapeHtml(it.output_name)}</div>${_batchBadgeHtml(it.batch_no)}</td><td><textarea class="qt-prompt" rows="3" data-task-id="${escapeHtml(it.task_id)}" data-status="${escapeHtml(it.status)}" onblur="onCgptServerPromptBlur('${escapeHtml(it.task_id)}', this.value)">${escapeHtml(it.prompt || "")}</textarea></td><td data-cell="status">${_formatStatusBadge(it.status, it.message)}</td><td data-cell="output" data-out-key="${escapeHtml(it.status + ":" + it.output_path)}">${_renderCgptOutputCell(it)}</td><td data-cell="actions"><div class="qt-act-btns"><button class="qt-act-btn retry" title="Tạo lại riêng dòng ảnh này" onclick="retryCgptSingle('${escapeHtml(it.task_id)}')">↻</button><button class="qt-act-btn del" title="Xoá bỏ ảnh này khỏi danh sách" onclick="deleteCgptServerItem('${escapeHtml(it.task_id)}')">✕</button></div></td></tr>`).join("");
    return;
  }
  items.forEach(it => {
    const tr = tbody.querySelector(`tr[data-task-id="${CSS.escape(it.task_id)}"]`);
    if (!tr) return;
    tr.className = "row-" + it.status;
    const stCell = tr.querySelector('[data-cell="status"]'), nextSt = _formatStatusBadge(it.status, it.message);
    if (stCell && stCell.innerHTML !== nextSt) stCell.innerHTML = nextSt;
    const outCell = tr.querySelector('[data-cell="output"]'), nextKey = it.status + ":" + it.output_path;
    if (outCell && outCell.getAttribute("data-out-key") !== nextKey) { outCell.setAttribute("data-out-key", nextKey); outCell.innerHTML = _renderCgptOutputCell(it); }
    const ta = tr.querySelector("textarea.qt-prompt");
    if (ta) { ta.dataset.status = it.status; if (document.activeElement !== ta && (it.prompt || "") && ta.value !== it.prompt) ta.value = it.prompt; }
  });
}
async function pollCgptStatus() {
  try {
    const reqEng = cgptEngine;
    const s = await api("/api/cgpt/status");
    if (reqEng !== cgptEngine || (s.engine && s.engine !== cgptEngine)) return;
    cgptExtConnected = Boolean(s.extension_connected);
    cgptFlowConnected = Boolean(s.flow_connected);
    _updateCgptConnBadge();
    const tC = document.getElementById("tabCgptBtn");
    const tF = document.getElementById("tabFlowBtn");
    if (tC) {
      const sp = tC.querySelector("span");
      if (sp) sp.textContent = s.chatgpt_running ? `✨ ChatGPT 🔴 ${s.chatgpt_progress || ""}` : "✨ ChatGPT";
    }
    if (tF) {
      const sp = tF.querySelector("span");
      if (sp) sp.textContent = s.flow_running ? `🌊 Flow 🔴 ${s.flow_progress || ""}` : "🌊 Flow";
    }
    if (!s.total) {
      if (cgptHasServerSession) {
        cgptHasServerSession = false;
        cgptTableKey = "";
        if (typeof renderCgptImages === "function") renderCgptImages();
      } cgptHasServerSession = false; return; }
    cgptHasServerSession = true; cgptLastOutDir = s.output_dir || cgptLastOutDir; cgptLastPaused = Boolean(s.paused);
    const pf = document.getElementById("cgptProgFill"); if (pf) pf.style.width = `${s.overall_progress || 0}%`;
    const cntPill = document.getElementById("cgptImgCount"), pb = document.getElementById("cgptPauseBtn"), sb = document.getElementById("cgptSkipBtn"), ob = document.getElementById("cgptOpenOutBtn"), cb = document.getElementById("cgptCancelBtn"), ban = document.getElementById("cgptPauseBanner"), liveBtn = document.getElementById("cgptApplyPromptLiveBtn"), retryBtn = document.getElementById("cgptRetryFailedBtn"), clearDoneBtn = document.getElementById("cgptClearDoneBtn");
    cgptLastSucceeded = Number(s.succeeded || 0) + Number(s.skipped || 0);
    if (cntPill) { cntPill.textContent = `${s.succeeded}/${s.total} xong` + (s.failed ? ` • ${s.failed} lỗi` : ""); cntPill.className = s.failed ? "pill warn" : "pill ok"; }
    if (liveBtn) liveBtn.classList.toggle("hidden", !s.running);
    if (retryBtn) { const showRetry = (s.failed > 0 && (!s.running || s.paused)); retryBtn.classList.toggle("hidden", !showRetry); if (s.failed > 0) retryBtn.textContent = `↻ Chạy lại lỗi (${s.failed})`; }
    const cgptStartBtn = document.getElementById("startCgptBtn");
    if (s.running) {
      cgptWasRunning = true;
      if (cgptStartBtn) { cgptStartBtn.classList.add("btn-running-red"); cgptStartBtn.disabled = true; cgptStartBtn.textContent = s.paused ? `🔴 Tạm dừng (${s.completed}/${s.total})` : `🔴 Đang tạo ảnh (${s.completed}/${s.total})...`; }
      document.getElementById("cgptProgTitle").textContent = s.paused ? `⏸ Tạm dừng (${s.completed}/${s.total})` : `⚡ Đang tạo (${s.completed}/${s.total} • ${s.overall_progress}%)`;
      document.getElementById("cgptProgSub").textContent = `${s.elapsed_sec}s`;
      if (pb) { pb.classList.remove("hidden"); pb.textContent = s.paused ? "▶ Tiếp tục" : "⏸ Tạm dừng"; }
      if (sb) sb.classList.remove("hidden"); if (cb) cb.classList.remove("hidden"); if (ob) ob.classList.toggle("hidden", !cgptLastOutDir);
      if (clearDoneBtn) clearDoneBtn.classList.add("hidden");
      if (ban) { if (s.paused && s.pause_reason) { ban.innerHTML = `⏸ <b>${escapeHtml(s.pause_reason)}</b>${_renderErrorFixTip(s.pause_reason)}`; ban.classList.remove("hidden"); } else ban.classList.add("hidden"); }
      if (s.paused && _isFatalPauseReason(s.pause_reason)) { const ek = `${s.pause_reason}|${s.completed}|${s.failed}`; if (ek !== cgptLastErrorAlertKey) { cgptLastErrorAlertKey = ek; playErrorAlert(s.pause_reason); } } else if (!s.paused) { cgptLastErrorAlertKey = ""; }
    } else {
      cgptLastErrorAlertKey = "";
      if (cgptWasRunning && !s.cancelled) { cgptWasRunning = false; if ((s.succeeded || 0) === 0 && (s.failed || 0) > 0) playErrorAlert("Tất cả ảnh ChatGPT đều bị lỗi, không tạo được tấm nào"); else playCompletionChime(); } else { cgptWasRunning = false; }
      if (cgptStartBtn) { cgptStartBtn.classList.remove("btn-running-red"); cgptStartBtn.disabled = false; const pendN = (s.items || []).filter(it => it.status === "pending").length; window._cgptServerPendingCount = pendN; const draftTotal = cgptImages.length * _getCgptCopiesPerImg(); cgptStartBtn.textContent = draftTotal ? `▶ Tạo ${draftTotal} ảnh ${cgptEngine === "flow" ? "Flow" : "4K"}` : (pendN > 0 ? `▶ Chạy tiếp (${pendN} ảnh còn lại)` : "▶ Bắt đầu tạo ảnh"); }
      if (pb) pb.classList.add("hidden"); if (sb) sb.classList.add("hidden"); if (cb) cb.classList.add("hidden"); if (ban) ban.classList.add("hidden"); if (ob) ob.classList.toggle("hidden", !cgptLastOutDir);
      if (clearDoneBtn) clearDoneBtn.classList.toggle("hidden", cgptLastSucceeded <= 0);
      document.getElementById("cgptProgTitle").textContent = s.cancelled ? `⏹ Đã dừng (${s.succeeded}/${s.total})` : `🔔 Hoàn tất ${s.succeeded}/${s.total}` + (s.failed ? ` (${s.failed} lỗi)` : "");
      document.getElementById("cgptProgSub").textContent = `${s.elapsed_sec}s`;
    }
    _syncCgptTable(s.items || []);
    const lb = document.getElementById("cgptLogBox");
    if (lb) { const nextLog = (s.logs || []).join("\n") || "Nhật ký tạo ảnh từng bước trên ChatGPT Plus sẽ hiện trực tiếp tại đây..."; if (lb.textContent !== nextLog) { lb.textContent = nextLog; lb.scrollTop = lb.scrollHeight; } }
  } catch (e) {}
}
async function retryCgptSingle(taskId) {
  const ta = document.querySelector(`#cgptTableBody textarea[data-task-id="${CSS.escape(taskId)}"]`);
  try { await api("/api/cgpt/retry_single", { task_id: taskId, prompt: ta ? ta.value.trim() : "" }); startCgptStatusPolling(); } catch (e) { alert(e.message); }
}
async function deleteCgptServerItem(taskId) {
  try {
    const s = await api("/api/cgpt/delete_item", { task_id: taskId });
    cgptTableKey = "";
    if (!s.total) { cgptHasServerSession = false; cgptImages = []; renderCgptImages(); }
    else pollCgptStatus();
  } catch (e) { alert(e.message); }
}
async function togglePauseCgpt() { try { await api(cgptLastPaused ? "/api/cgpt/resume" : "/api/cgpt/pause", {}); pollCgptStatus(); } catch (e) {} }
async function skipCgptCurrent() { try { await api("/api/cgpt/skip", {}); pollCgptStatus(); } catch (e) {} }
async function cancelCgptBatch() { try { await api("/api/cgpt/cancel", {}); pollCgptStatus(); } catch (e) {} }
async function retryCgptFailed() { try { await api("/api/cgpt/retry_failed", {}); startCgptStatusPolling(); } catch (e) { alert(e.message); } }
async function clearCgptDoneRows() { try { const s = await api("/api/cgpt/clear_done", {}); cgptTableKey = ""; if (!s.total) _resetCgptUiToEmpty(); else pollCgptStatus(); } catch (e) { alert(e.message); } }
function _resetCgptUiToEmpty() {
  cgptImages = []; cgptCustomOutDir = false; const oe = document.getElementById("cgptOutFolder"); if (oe) oe.value = ""; cgptTableKey = ""; cgptHasServerSession = false; cgptLastSucceeded = 0; cgptNextBatchNo = 1; cgptEditBatchNo = 0; updateCgptModeHintAndBatches(); renderCgptImages();
  const pf = document.getElementById("cgptProgFill"); if (pf) pf.style.width = "0%";
  const pt = document.getElementById("cgptProgTitle"); if (pt) pt.textContent = "Sẵn sàng";
  const ps = document.getElementById("cgptProgSub"); if (ps) ps.textContent = "";
  const lb = document.getElementById("cgptLogBox"); if (lb) lb.textContent = "Nhật ký tạo ảnh từng bước trên ChatGPT Plus sẽ hiện trực tiếp tại đây...";
  ["cgptRetryFailedBtn", "cgptClearDoneBtn", "cgptOpenOutBtn"].forEach(id => { const el = document.getElementById(id); if (el) el.classList.add("hidden"); });
}
async function clearCgptAllOld() { try { if (cgptHasServerSession) await api("/api/cgpt/clear", {}); _resetCgptUiToEmpty(); } catch (e) { alert(e.message); } }
async function trashCgptOldSources() {
  if (cgptLastSucceeded <= 0) return;
  if (!confirm(`Chuyển toàn bộ ${cgptLastSucceeded} ảnh GỐC đã tạo xong vào Thùng rác (vẫn khôi phục được)?\n\n✓ Ảnh 4K kết quả trong thư mục lưu vẫn GIỮ NGUYÊN.\n✓ Các tấm bị lỗi (nếu có) sẽ KHÔNG bị xoá.`)) return;
  try { const r = await api("/api/cgpt/trash_sources", {}); _resetCgptUiToEmpty(); alert(`✓ Đã chuyển ${r.trashed} ảnh gốc cũ vào Thùng rác và dọn sạch bảng!`); } catch (e) { alert(e.message); }
}
async function openCgptOutputFolder() { if (cgptLastOutDir) try { await api("/api/open_folder", { path: cgptLastOutDir }); } catch (e) {} }
function applyMiniMode(enabled) {
  document.body.classList.toggle("sv-compact", Boolean(enabled));
  const btn = document.getElementById("miniModeBtn");
  if (btn) { btn.classList.toggle("active", Boolean(enabled)); btn.textContent = enabled ? "🗖 Rộng" : "🗕 Gọn"; }
}
function toggleMiniMode() {
  const next = !document.body.classList.contains("sv-compact");
  applyMiniMode(next);
  try { localStorage.setItem("ghepclip_compact_mode", next ? "1" : "0"); } catch (e) {}
}
// TAB 3: TELEGRAM GROK VIDEO STUDIO (v8.4 UNIFIED TABLE + 3 PROMPT MODES)
let teleImages = [], telePollTimer = null, teleLastOutDir = "", teleLastPaused = false, teleWasRunning = false, teleRestoredPendingCount = 0, teleLastSucceeded = 0, teleTableKey = "", teleHasServerSession = false, teleExtConnected = false;
let telePromptMode = localStorage.getItem("ghepclip_tele_pmode") || "all", teleNextBatchNo = 1, teleEditBatchNo = 0;
let teleRotateRaw = _loadRotateRaw("ghepclip_tele_rotate_raw", "ghepclip_tele_rotate_prompts", localStorage.getItem("ghepclip_tele_prompt") || ""), _teleLastRotateCount = 0;
const TELE_PROMPTS_KEY = "ghepclip_tele_saved_prompts_v1";
function _getTeleRotateList() { return _parseRotatePromptBlock(teleRotateRaw); }
function _shortDisplayStem(fname, fallbackIdx) {
  const s = String(fname || "").replace(/\.[^.]+$/, "").trim();
  if (!s) return `anh_${String(fallbackIdx).padStart(2, "0")}`;
  if (s.length < 20 || /[^\x00-\x7F]/.test(s)) return s;
  const digits = (s.match(/\d/g) || []).length;
  const unders = (s.match(/_/g) || []).length;
  if (!s.includes(" ") && s.length >= 24 && unders >= 2 && digits >= 10) return `anh_${String(fallbackIdx).padStart(2, "0")}`;
  const tokens = s.split(/[\s_\-.]+/).filter(Boolean);
  for (const tok of tokens) {
    if (/^[0-9a-fA-F]+$/.test(tok) && (tok.length >= 6 || /^\d+$/.test(tok))) continue;
    if (/^[zg]\d{6,}$/i.test(tok)) continue;
    if (["n", "o", "s", "img", "image", "photo", "fb", "zalo", "tt"].includes(tok.toLowerCase())) continue;
    if (/[a-zA-Z]{3,}/.test(tok)) return s;
  }
  return `anh_${String(fallbackIdx).padStart(2, "0")}`;
}
let teleActivePackIdx = -1;
function _shortPackLabel(idx) {
  const p = BUILTIN_TELE_PROMPT_PACKS[idx];
  if (!p) return "";
  return String(p.name || "").replace(/\s*2\s*clip.*$/i, "").replace(/\s*\(.*$/, "").trim();
}
function _packBadgeHtml(packIdx, packSlot, batchNo, rotSlot, savedPresetName) {
  if (savedPresetName) {
    return `<span class="qt-batch-tag qt-batch-2">⭐ ${escapeHtml(savedPresetName)}${packSlot > 0 ? " • P" + packSlot : ""}</span>`;
  }
  if (typeof packIdx === "number" && packIdx >= 0 && BUILTIN_TELE_PROMPT_PACKS[packIdx]) {
    const cls = "qt-batch-" + ((packIdx % 4) + 1);
    const lbl = _shortPackLabel(packIdx);
    return `<span class="qt-batch-tag ${cls}">📦 ${escapeHtml(lbl)}${packSlot > 0 ? " • P" + packSlot : ""}</span>`;
  }
  return _batchBadgeHtml(batchNo, rotSlot);
}
function _rowPackSwitcherHtml(r) {
  if (r.clipIdx !== 0 || teleHasServerSession) return "";
  const rowNo = r.flatIdx + 1;
  const savedList = getTeleSavedPrompts();
  const fromOpts = BUILTIN_TELE_PROMPT_PACKS.map((p, idx) => {
    const lbl = _shortPackLabel(idx);
    return `<option value="from:${idx}">📦 ${escapeHtml(lbl)} (từ dòng #${rowNo} ↓)</option>`;
  }).join("") + savedList.map((s, sIdx) => {
    const tag = s.duration ? ` (${s.duration})` : "";
    return `<option value="from_saved:${sIdx}">⭐ ${escapeHtml(s.name)}${escapeHtml(tag)} (từ dòng #${rowNo} ↓)</option>`;
  }).join("");
  const oneOpts = BUILTIN_TELE_PROMPT_PACKS.map((p, idx) => {
    const lbl = _shortPackLabel(idx);
    return `<option value="one:${idx}">🎯 Chỉ Ảnh #${r.imgIdx + 1} → ${escapeHtml(lbl)}</option>`;
  }).join("") + savedList.map((s, sIdx) => {
    const tag = s.duration ? ` (${s.duration})` : "";
    return `<option value="one_saved:${sIdx}">🎯 Chỉ Ảnh #${r.imgIdx + 1} → ⭐ ${escapeHtml(s.name)}${escapeHtml(tag)}</option>`;
  }).join("");
  const opts = fromOpts + `<optgroup label="Chỉ đổi riêng 1 ảnh này">` + oneOpts + `</optgroup>`;
  return `<div style="margin-top:4px;"><select onchange="assignTelePackAtRow(${r.imgIdx}, this.value); this.value='';" style="padding:2px 6px; font-size:10.5px; max-width:175px; border-radius:6px; background:rgba(15,23,42,0.85); color:#93c5fd; border:1px solid rgba(147,197,253,0.3); cursor:pointer;" title="Tách / đổi gói Prompt từ dòng #${rowNo} trở xuống (các dòng phía trên giữ nguyên!)"><option value="">🔀 Đổi loại từ #${rowNo} ↓</option>${opts}</select></div>`;
}
function assignTelePackAtRow(startImgIdx, rawVal) {
  if (!rawVal) return;
  const [scope, idxStr] = String(rawVal).split(":");
  const idx = Number(idxStr);
  if (isNaN(idx)) return;
  if (scope === "from_saved" || scope === "one_saved") {
    const saved = getTeleSavedPrompts()[idx];
    if (!saved) return;
    const list = _splitPrompts(saved.text || "");
    if (!list.length) { alert(`Mẫu "${saved.name}" đang trống câu lệnh!`); return; }
    if (saved.clipsPerImg) { const sel = document.getElementById("teleClipsPerImg"); if (sel) sel.value = String(saved.clipsPerImg); }
    const durVal = saved.duration || (document.getElementById("teleDuration")?.value || "15s");
    const qualVal = saved.quality || (document.getElementById("teleQuality")?.value || "720p");
    const endIdx = scope === "one_saved" ? Math.min(teleImages.length, startImgIdx + 1) : teleImages.length;
    for (let i = startImgIdx; i < endIdx; i++) {
      teleImages[i].packIdx = -1;
      teleImages[i].savedPresetIdx = idx;
      teleImages[i].savedPresetName = saved.name;
      teleImages[i].duration = durVal;
      teleImages[i].quality = qualVal;
      teleImages[i].clipCustom = [];
      teleImages[i]._customPrompt = false;
    }
    updateTeleModeHintAndBatches();
    renderTeleImages();
    return;
  }
  const packIdx = idx;
  if (!BUILTIN_TELE_PROMPT_PACKS[packIdx]) return;
  const list = _splitPrompts(_getTelePackText(packIdx));
  if (!list.length) {
    alert(`Gói "${_shortPackLabel(packIdx)}" chưa có câu lệnh nào — hãy bấm nút gói ở trên để điền câu lệnh trước!`);
    return;
  }
  const p = BUILTIN_TELE_PROMPT_PACKS[packIdx];
  if (p.clipsPerImg) {
    const sel = document.getElementById("teleClipsPerImg");
    if (sel) sel.value = String(p.clipsPerImg);
  }
  if (telePromptMode !== "rotate") setTelePromptMode("rotate");
  const pDur = p.duration || "15s";
  const pQual = p.quality || "720p";
  const endIdx = scope === "one" ? Math.min(teleImages.length, startImgIdx + 1) : teleImages.length;
  for (let i = startImgIdx; i < endIdx; i++) {
    teleImages[i].packIdx = packIdx;
    teleImages[i].savedPresetIdx = -1;
    teleImages[i].savedPresetName = "";
    teleImages[i].duration = pDur;
    teleImages[i].quality = pQual;
    teleImages[i].clipCustom = [];
    teleImages[i]._customPrompt = false;
  }
  updateTeleModeHintAndBatches();
  renderTeleImages();
}
function _saveCurrentPopupEditsToPack(idx) {
  const pack = BUILTIN_TELE_PROMPT_PACKS[idx];
  if (!pack || !_packEdRoot) return true;
  const per = Math.max(1, Number(pack.clipsPerImg) || 2);
  const cur = _peCollect();
  for (let g = 0; g < cur.length; g++) {
    for (let c = 0; c < per; c++) {
      if (!cur[g][c]) {
        alert(`Cặp ${g + 1} còn trống ${_peClipLabel(per, c).replace("🎬 ", "")} — điền vào hoặc xoá cặp đó trước.`);
        return false;
      }
    }
  }
  const text = cur.flat().join("\n\n");
  try {
    if (text === String(pack.text || "").trim()) localStorage.removeItem(_telePackOverrideKey(idx));
    else localStorage.setItem(_telePackOverrideKey(idx), text);
  } catch (e) {}
  renderTeleSavedPrompts();
  return true;
}
function _activatePackSettingsOnly(idx) {
  const pack = BUILTIN_TELE_PROMPT_PACKS[idx];
  if (!pack) return;
  teleActivePackIdx = idx;
  if (pack.clipsPerImg) { const sel = document.getElementById("teleClipsPerImg"); if (sel) sel.value = String(pack.clipsPerImg); }
  if (pack.duration) { const durSel = document.getElementById("teleDuration"); if (durSel && Array.from(durSel.options).some(o => o.value === pack.duration)) durSel.value = pack.duration; }
  if (pack.quality) { const qSel = document.getElementById("teleQuality"); if (qSel && Array.from(qSel.options).some(o => o.value === pack.quality)) qSel.value = pack.quality; }
  onChangeTeleVideoOpts();
  if (telePromptMode !== "rotate") setTelePromptMode("rotate");
  const box = document.getElementById("telePrompt");
  if (box && !teleImages.length) {
    box.value = _getTelePackText(idx);
    teleRotateRaw = box.value;
    _saveRotateRaw("ghepclip_tele_rotate_raw", teleRotateRaw);
    updateTelePromptCounter();
  }
}
async function appendTeleImagesForPack(idx) {
  if (!_saveCurrentPopupEditsToPack(idx)) return;
  if (!(await _confirmDropTeleSession())) return;
  closeTelePackEditor();
  try {
    const lbl = _shortPackLabel(idx);
    const r = await api("/api/cgpt/pick_images", { prompt: `Chọn ảnh cho gói "${lbl}" (nối tiếp vào danh sách)` });
    if (!r.paths || !r.paths.length) return;
    if (teleHasServerSession) { try { await api("/api/tele_web/clear", {}); } catch (e) {} teleHasServerSession = false; teleTableKey = ""; teleImages = []; }
    _activatePackSettingsOnly(idx);
    const _d = (document.getElementById("teleDuration")?.value || "15s"), _q = (document.getElementById("teleQuality")?.value || "720p");
    for (const p of r.paths) {
      teleImages.push({ path: p, name: p.split(/[\\/]/).pop() || p, prompt: "", batch_no: 0, _customPrompt: false, packIdx: idx, duration: _d, quality: _q });
    }
    const outEl = document.getElementById("teleOutFolder");
    if (outEl && !outEl.value.trim() && defaultTeleOutDir) outEl.value = defaultTeleOutDir;
    updateTeleModeHintAndBatches();
    renderTeleImages();
  } catch (e) { alert(e.message); }
}
async function appendTeleFolderForPack(idx) {
  if (!_saveCurrentPopupEditsToPack(idx)) return;
  if (!(await _confirmDropTeleSession())) return;
  closeTelePackEditor();
  try {
    const lbl = _shortPackLabel(idx);
    const r = await api("/api/pick_folder", { prompt: `Chọn thư mục ảnh cho gói "${lbl}" (nối tiếp vào danh sách)` });
    if (!r.path) return;
    if (teleHasServerSession) { try { await api("/api/tele_web/clear", {}); } catch (e) {} teleHasServerSession = false; teleTableKey = ""; teleImages = []; }
    const res = await api("/api/cgpt/scan_images", { folder: r.path });
    if (!res.images || !res.images.length) return alert("Không tìm thấy file ảnh nào trong thư mục này.");
    _activatePackSettingsOnly(idx);
    const _d = (document.getElementById("teleDuration")?.value || "15s"), _q = (document.getElementById("teleQuality")?.value || "720p");
    res.images.forEach(x => {
      teleImages.push({ path: x.path, name: x.name, prompt: "", batch_no: 0, _customPrompt: false, packIdx: idx, duration: _d, quality: _q });
    });
    const outEl = document.getElementById("teleOutFolder");
    if (outEl && !outEl.value.trim() && defaultTeleOutDir) outEl.value = defaultTeleOutDir;
    updateTeleModeHintAndBatches();
    renderTeleImages();
  } catch (e) { alert(e.message); }
}
function _buildTeleDraftRows() {
  const mult = _getTeleClipsPerImg();
  const rotList = telePromptMode === "rotate" ? _getTeleRotateList() : [];
  const rotLen = rotList.length;
  const packLists = BUILTIN_TELE_PROMPT_PACKS.map((_, idx) => _splitPrompts(_getTelePackText(idx)));
  const savedPresets = getTeleSavedPrompts();
  const savedLists = savedPresets.map(s => _splitPrompts(s.text || ""));
  const packOffsets = {};
  const savedOffsets = {};
  let unpakOffset = 0;
  const rows = [];
  let flatIdx = 0;
  let shortSeq = 1;
  for (let i = 0; i < teleImages.length; i++) {
    const im = teleImages[i];
    if (!Array.isArray(im.clipPrompts)) im.clipPrompts = [im.prompt || ""];
    if (!Array.isArray(im.clipCustom)) im.clipCustom = [Boolean(im._customPrompt)];
    const rawStem = (im.name || "").replace(/\.[^.]+$/, "");
    const stem = _shortDisplayStem(im.name, shortSeq);
    if (stem !== rawStem) shortSeq++;
    const sIdx = (typeof im.savedPresetIdx === "number" && im.savedPresetIdx >= 0 && savedLists[im.savedPresetIdx] && savedLists[im.savedPresetIdx].length) ? im.savedPresetIdx : -1;
    const sName = sIdx >= 0 ? (savedPresets[sIdx].name || im.savedPresetName || "") : "";
    const pIdx = (sIdx < 0 && typeof im.packIdx === "number" && im.packIdx >= 0 && packLists[im.packIdx] && packLists[im.packIdx].length) ? im.packIdx : -1;
    for (let k = 0; k < mult; k++) {
      let pText = "";
      let rotSlot = 0;
      let packSlot = 0;
      if (sIdx >= 0) {
        const sList = savedLists[sIdx];
        const off = savedOffsets[sIdx] || 0;
        savedOffsets[sIdx] = off + 1;
        packSlot = (off % sList.length) + 1;
        rotSlot = packSlot;
        if (im.clipCustom[k] && typeof im.clipPrompts[k] === "string") pText = im.clipPrompts[k];
        else { pText = sList[off % sList.length]; im.clipPrompts[k] = pText; }
      } else if (pIdx >= 0) {
        const pList = packLists[pIdx];
        const off = packOffsets[pIdx] || 0;
        packOffsets[pIdx] = off + 1;
        packSlot = (off % pList.length) + 1;
        rotSlot = packSlot;
        if (im.clipCustom[k] && typeof im.clipPrompts[k] === "string") pText = im.clipPrompts[k];
        else { pText = pList[off % pList.length]; im.clipPrompts[k] = pText; }
      } else if (telePromptMode === "rotate" && rotLen) {
        const off = unpakOffset++;
        rotSlot = (off % rotLen) + 1;
        if (im.clipCustom[k] && typeof im.clipPrompts[k] === "string") pText = im.clipPrompts[k];
        else { pText = rotList[off % rotLen]; im.clipPrompts[k] = pText; }
      } else {
        if (typeof im.clipPrompts[k] === "string" && (im.clipCustom[k] || k === 0 || im.clipPrompts[k])) pText = im.clipPrompts[k];
        else { pText = im.prompt || ""; im.clipPrompts[k] = pText; }
      }
      if (k === 0) { im.prompt = pText; im.rotate_slot = rotSlot; }
      const outPreview = `${stem} (${k + 1}).mp4`;
      rows.push({ flatIdx, imgIdx: i, clipIdx: k, mult, img: im, prompt: pText, rotate_slot: rotSlot, packIdx: pIdx, packSlot, savedPresetName: sName, batch_no: im.batch_no || 0, outPreview });
      flatIdx++;
    }
  }
  return rows;
}
function onChangeTeleClipsPerImg() {
  if (!teleHasServerSession && telePromptMode === "rotate") teleImages.forEach(im => { im.clipCustom = []; im._customPrompt = false; });
  updateTeleModeHintAndBatches();
  if (!teleHasServerSession) renderTeleImages();
}
function _applyTeleRotateToDraftRows(reRender = false) {
  if (teleHasServerSession || !teleImages.length) return;
  const list = _getTeleRotateList(), n = list.length;
  teleImages.forEach(im => { im.batch_no = 0; if (reRender) { im.clipCustom = []; im._customPrompt = false; } });
  const rows = _buildTeleDraftRows();
  rows.forEach(r => { const ta = document.getElementById("teleRowPrompt_" + r.flatIdx); if (ta && document.activeElement !== ta) ta.value = r.prompt; });
  if (reRender || n !== _teleLastRotateCount) { _teleLastRotateCount = n; renderTeleImages(); }
}
function setTelePromptMode(mode) {
  if (!["all", "per_image", "per_batch", "rotate"].includes(mode)) mode = "all";
  const prevMode = telePromptMode; telePromptMode = mode;
  try { localStorage.setItem("ghepclip_tele_pmode", mode); } catch (e) {}
  ["all", "per_image", "per_batch", "rotate"].forEach(m => { const b = document.getElementById("teleModeBtn_" + m); if (b) b.classList.toggle("active", m === mode); });
  const tab = document.getElementById("tabTele"); if (tab) tab.classList.toggle("mode-per-image", mode === "per_image");
  const el = document.getElementById("telePrompt");
  if (mode === "per_batch") {
    if (prevMode === "rotate" && el) el.value = localStorage.getItem("ghepclip_tele_prompt") || "";
    let maxB = 0; teleImages.forEach(im => { im.rotate_slot = 0; if (im.batch_no > maxB) maxB = im.batch_no; });
    if (teleImages.length && maxB === 0) { teleImages.forEach(im => { im.batch_no = 1; }); maxB = 1; }
    teleNextBatchNo = maxB + 1; teleEditBatchNo = 0;
  } else if (mode === "rotate") {
    teleEditBatchNo = 0;
    if (el) {
      if (!teleRotateRaw.trim() && el.value.trim()) { teleRotateRaw = el.value; _saveRotateRaw("ghepclip_tele_rotate_raw", teleRotateRaw); }
      el.value = teleRotateRaw;
      el.placeholder = "Dán TẤT CẢ các Prompt vào đây — mỗi Prompt cách nhau 1 dòng trống (Enter 2 lần). Ví dụ dán 7 hoặc 10 Prompt cho 50 ảnh → tự tách và xoay vòng Ảnh 1→P1 ... Ảnh 10→P10 → lặp lại...";
      el.classList.add("expanded");
      const eb = document.getElementById("teleExpandPromptBtn"); if (eb) eb.textContent = "⤡ Thu gọn ô ghi";
    }
    updateTelePromptCounter();
    _applyTeleRotateToDraftRows(false);
  } else {
    if (prevMode === "rotate" && el) el.value = localStorage.getItem("ghepclip_tele_prompt") || "";
    teleEditBatchNo = 0; teleImages.forEach(im => { im.rotate_slot = 0; });
    updateTelePromptCounter();
  }
  updateTeleModeHintAndBatches();
  if (!teleHasServerSession) renderTeleImages();
}
function updateTeleModeHintAndBatches() {
  const hint = document.getElementById("telePromptModeHint"), strip = document.getElementById("teleBatchStrip");
  if (hint) {
    if (telePromptMode === "all") hint.textContent = "① Ghi 1 lần ở ô dưới → tự áp dụng cho tất cả ảnh";
    else if (telePromptMode === "per_image") hint.textContent = "② Viết / chỉnh Prompt trực tiếp ngay cạnh từng tấm ảnh trong bảng";
    else if (telePromptMode === "rotate") { const l = _getTeleRotateList(), mult = _getTeleClipsPerImg(), tot = teleImages.length * mult; hint.textContent = l.length >= 2 ? (mult > 1 && teleImages.length ? `④ Đã tách ${l.length} Prompt → chia đều từng clip #1→#${tot} (${teleImages.length} ảnh × ${mult} clip)!` : `④ Đã tách ${l.length} Prompt (cách nhau dòng trống) → tự xoay vòng cho ${teleImages.length || "tất cả"} ảnh!`) : "④ Dán nhiều Prompt vào 1 ô dưới — mỗi Prompt cách nhau 1 dòng trống (Enter 2 lần)"; }
    else if (teleEditBatchNo > 0) hint.textContent = `✏️ Đang sửa Prompt Đợt ${teleEditBatchNo} (${teleImages.filter(im => im.batch_no === teleEditBatchNo).length} ảnh)`;
    else hint.textContent = `③ Đang soạn Prompt cho Đợt ${teleNextBatchNo} — bấm + Chọn ảnh / + Thư mục để nạp Đợt ${teleNextBatchNo}`;
  }
  if (!strip) return;
  if (telePromptMode === "rotate") {
    strip.classList.remove("hidden");
    const list = _getTeleRotateList(), n = Math.max(1, list.length);
    const badge = `<span class="sv-batch-pill active" style="cursor:default;">✅ Đã tách: ${list.length} Prompt</span>`;
    const pills = list.slice(0, 12).map((t, i) => `<span class="sv-batch-pill" style="cursor:default;opacity:0.9;" title="${escapeHtml(t.slice(0,180))}">🔁 P${i + 1}</span>`).join("") + (list.length > 12 ? `<span style="font-size:11px;color:var(--muted);">+${list.length - 12} nữa</span>` : "");
    const mult = _getTeleClipsPerImg(), tot = teleImages.length * mult;
    const appBtn = teleImages.length ? `<button class="small soft-warm" style="padding:3px 9px; font-size:11px;" onclick="_applyTeleRotateToDraftRows(true)">🔀 Chia luân phiên cho ${mult > 1 ? `${tot} clip` : `${teleImages.length} ảnh`}</button>` : "";
    const seq = list.length >= 2 ? (mult > 1 ? `Ảnh 1: Clip 1→P1, Clip 2→P2 • Ảnh 2: Clip 1→P${Math.min(3, n)}, Clip 2→P${Math.min(4, n)}… (hiện đủ #1→#${tot || mult})` : `Ảnh 1→P1, Ảnh 2→P2${n > 2 ? ` … Ảnh ${n}→P${n}` : ""}, Ảnh ${n + 1}→P1…`) : "Dán nhiều Prompt cách nhau 1 dòng trống (Enter 2 lần)";
    strip.innerHTML = badge + pills + appBtn + `<span style="font-size:11px; color:var(--muted); margin-left:auto;">${seq}</span>`;
    return;
  }
  if (telePromptMode !== "per_batch") { strip.classList.add("hidden"); strip.innerHTML = ""; return; }
  strip.classList.remove("hidden");
  const counts = new Map(); teleImages.forEach(im => { const b = Number(im.batch_no || 1); counts.set(b, (counts.get(b) || 0) + 1); });
  const bNums = Array.from(counts.keys()).sort((a, b) => a - b);
  const pills = bNums.map(b => `<span class="sv-batch-pill ${teleEditBatchNo === b ? "active" : ""}" onclick="selectTeleEditBatch(${b})">📦 Đợt ${b} (${counts.get(b)} ảnh)</span>`).join("");
  const newPill = `<span class="sv-batch-pill ${teleEditBatchNo === 0 ? "active" : ""}" onclick="selectTeleEditBatch(0)">➕ Đợt mới (#${teleNextBatchNo})</span>`;
  const b1 = counts.get(1) || 0;
  const cloneBtn = b1 > 0 ? `<button class="small soft-warm" style="padding:3px 9px; font-size:11px;" onclick="cloneTeleBatch1ToNew()">🧬 Dùng lại ${b1} ảnh Đợt 1 → Đợt ${teleNextBatchNo}</button>` : "";
  const sum = bNums.length ? `<span style="font-size:11px; color:var(--muted); margin-left:auto;">Tổng: <b style="color:#f1f5f9;">${teleImages.length} video • ${bNums.length} đợt</b></span>` : `<span style="font-size:11px; color:var(--muted);">Nhập Prompt 1 → up 50 ảnh (Đợt 1) → đổi Prompt 2 → up tiếp 50 ảnh (Đợt 2)...</span>`;
  strip.innerHTML = pills + newPill + cloneBtn + sum;
}
function selectTeleEditBatch(bNo) {
  teleEditBatchNo = Number(bNo || 0);
  const el = document.getElementById("telePrompt");
  if (el && teleEditBatchNo > 0) { const first = teleImages.find(im => im.batch_no === teleEditBatchNo); if (first) el.value = first.prompt || ""; }
  updateTelePromptCounter(); updateTeleModeHintAndBatches();
  if (el) el.focus();
}
function cloneTeleBatch1ToNew() {
  const b1 = teleImages.filter(im => Number(im.batch_no || 1) === 1);
  if (!b1.length) return alert("Chưa có ảnh ở Đợt 1 để nhân đôi.");
  const promptTxt = (document.getElementById("telePrompt").value || "").trim();
  if (!promptTxt) return alert(`Hãy nhập Prompt cho Đợt ${teleNextBatchNo} ở ô phía dưới trước rồi bấm nút này!`);
  const bNo = teleNextBatchNo++; teleEditBatchNo = 0;
  const _d = (document.getElementById("teleDuration")?.value || "15s"), _q = (document.getElementById("teleQuality")?.value || "720p");
  b1.forEach(im => teleImages.push({ path: im.path, name: im.name, prompt: promptTxt, batch_no: bNo, _customPrompt: false, duration: _d, quality: _q }));
  updateTeleModeHintAndBatches(); renderTeleImages();
}
const TELE_BOT_SPECS = {
  grok_studio: { ratios: [["9:16","9:16"],["16:9","16:9"],["1:1","1:1"]], durations: [["3s","3s"],["5s","5s"],["6s","6s"],["7s","7s"],["8s","8s"],["10s","10s"],["12s","12s"],["15s","15s"]], qualities: [["720p","720p"],["1080p","1080p"]], defDur: "15s", defQual: "720p" },
  nsbot_grok: { ratios: [["9:16","9:16"],["16:9","16:9"]], durations: [["6s","6s"],["10s","10s"],["15s","15s"],["30s","30s"],["45s","45s"],["60s","60s"]], qualities: [["720p","720p"],["1080p","1080p HD"],["2K","2K"]], defDur: "15s", defQual: "720p" },
  nsbot_omni: { ratios: [["9:16","9:16"],["16:9","16:9"]], durations: [["10s","10s"],["15s","15s"],["30s","30s"]], qualities: [["720p","720p"],["1080p","1080p HD"],["2K","2K"]], defDur: "15s", defQual: "720p" },
};
TELE_BOT_SPECS.grok_custom = TELE_BOT_SPECS.grok_studio;
delete TELE_BOT_SPECS.nsbot_grok;
delete TELE_BOT_SPECS.nsbot_omni;
function _parseBotUsername(v) {
  const s = String(v || "").trim().replace(/\/+$/, "");
  const m = s.match(/([A-Za-z][A-Za-z0-9_]{3,})$/);
  return m ? m[1] : "";
}
function _getCustomBotUsername() {
  const el = document.getElementById("teleCustomBot");
  let v = el ? _parseBotUsername(el.value) : "";
  if (!v) { try { v = _parseBotUsername(localStorage.getItem("ghepclip_tele_custom_bot") || ""); } catch (e) {} }
  return v;
}
function _syncCustomBotUi(bp, skipFocus) {
  const el = document.getElementById("teleCustomBot");
  const bpEl = document.getElementById("teleBotProfile");
  let u = "";
  try { u = _parseBotUsername(localStorage.getItem("ghepclip_tele_custom_bot") || ""); } catch (e) {}
  if (el) {
    if (!el.value && u) el.value = "@" + u;
    el.classList.toggle("hidden", bp !== "grok_custom");
  }
  if (bpEl) {
    const op = Array.from(bpEl.options).find(o => o.value === "grok_custom");
    if (op) op.textContent = u ? `🤖 Bot 2 • Tài khoản 2 (@${u})` : "🤖 Bot 2 • Tài khoản 2";
  }
  try { api("/api/tele_web/set_bot", { bot_profile: bp, custom_bot_username: u }).catch(() => {}); } catch (e) {}
}
function onChangeTeleCustomBot() {
  const el = document.getElementById("teleCustomBot");
  const raw = el ? el.value.trim() : "";
  const u = _parseBotUsername(raw);
  if (raw && !u) { alert("Username Bot không hợp lệ — dán dạng @TenBot_bot hoặc link https://t.me/TenBot_bot"); return; }
  try { localStorage.setItem("ghepclip_tele_custom_bot", u); } catch (e) {}
  if (el) el.value = u ? "@" + u : "";
  const bpEl = document.getElementById("teleBotProfile");
  _syncCustomBotUi(bpEl ? bpEl.value : "grok_custom", true);
}
function onChangeTeleBotProfile(skipSave = false) {
  const bpEl = document.getElementById("teleBotProfile"), arEl = document.getElementById("teleAspectRatio"), durEl = document.getElementById("teleDuration"), qEl = document.getElementById("teleQuality");
  if (!bpEl) return;
  const bp = TELE_BOT_SPECS[bpEl.value] ? bpEl.value : "grok_studio";
  if (!skipSave) try { localStorage.setItem("ghepclip_tele_bot_profile", bp); } catch (e) {}
  const spec = TELE_BOT_SPECS[bp];
  const fillSel = (el, pairs, defVal) => { if (!el) return; const prev = el.value; el.innerHTML = pairs.map(([v, l]) => `<option value="${v}">${l}</option>`).join(""); el.value = pairs.some(([v]) => v === prev) ? prev : defVal; };
  fillSel(arEl, spec.ratios, "9:16"); fillSel(durEl, spec.durations, spec.defDur); fillSel(qEl, spec.qualities, spec.defQual);
  _syncCustomBotUi(bp, skipSave);
}
function onChangeTeleVideoOpts(skipServerSync = false) {
  const arEl = document.getElementById("teleAspectRatio"), durEl = document.getElementById("teleDuration"), qEl = document.getElementById("teleQuality");
  const payload = { aspect_ratio: arEl ? arEl.value : "9:16", duration: durEl ? durEl.value : "15s", quality: qEl ? qEl.value : "720p" };
  try { localStorage.setItem("ghepclip_tele_video_opts", JSON.stringify(payload)); } catch (e) {}
  if (!skipServerSync && !teleHasServerSession && teleImages.length) {
    if (telePromptMode === "per_batch") {
      if (teleEditBatchNo > 0) teleImages.forEach(im => { if (im.batch_no === teleEditBatchNo) { im.duration = payload.duration; im.quality = payload.quality; } });
    } else {
      teleImages.forEach(im => { im.duration = payload.duration; im.quality = payload.quality; });
    }
    if (typeof renderTeleImages === "function") renderTeleImages();
  }
  if (!skipServerSync && teleHasServerSession) { api("/api/tele_web/update_settings", payload).then(() => pollTeleStatus()).catch(() => {}); }
}
async function openTeleWeb() {
  const cb = document.getElementById("teleHideChrome"), hidden = cb ? Boolean(cb.checked) : false;
  const badge = document.getElementById("teleExtBadge");
  if (badge && !teleExtConnected) { badge.className = "pill warn"; badge.textContent = hidden ? "🟡 ⏳ Đang mở Telegram Ẩn (chờ 3–5s)..." : "🟡 ⏳ Đang mở cửa sổ Telegram Web K..."; }
  try { const st = await api("/api/tele_web/open_browser", { headless: hidden, force_relaunch: false }); updateTeleExtUi(st); startTeleStatusPolling(); }
  catch (e) { alert(e.message || "Không mở được Chrome Telegram Web K."); }
}
async function onToggleTeleHeadless(hidden) {
  try { localStorage.setItem("ghepclip_tele_headless", hidden ? "1" : "0"); } catch (e) {}
  const badge = document.getElementById("teleExtBadge");
  if (badge) { badge.className = "pill warn"; badge.textContent = hidden ? "🟡 ⏳ Đang chuyển sang chế độ Ẩn (chờ 3–5s)..." : "🟡 ⏳ Đang hiện cửa sổ Telegram Web K..."; }
  try { const st = await api("/api/tele_web/open_browser", { headless: Boolean(hidden), force_relaunch: true }); updateTeleExtUi(st); startTeleStatusPolling(); } catch (e) {}
}
function loadTelePromptLocal() { try { const s = localStorage.getItem("ghepclip_tele_prompt"); const b = document.getElementById("telePrompt"); if (s && b && !b.value) b.value = s; const sh = localStorage.getItem("ghepclip_tele_headless"), hc = document.getElementById("teleHideChrome"); if (hc && sh !== null) hc.checked = (sh === "1"); } catch (e) {} updateTelePromptCounter(); renderTeleSavedPrompts(); setTelePromptMode(telePromptMode); try { const savedBp = localStorage.getItem("ghepclip_tele_bot_profile"); const bpEl = document.getElementById("teleBotProfile"); if (savedBp && bpEl && TELE_BOT_SPECS[savedBp]) bpEl.value = savedBp; } catch (e) {} onChangeTeleBotProfile(true); try { const o = JSON.parse(localStorage.getItem("ghepclip_tele_video_opts") || "null"); if (o && typeof o === "object") { const arEl = document.getElementById("teleAspectRatio"), durEl = document.getElementById("teleDuration"), qEl = document.getElementById("teleQuality"); if (arEl && o.aspect_ratio && Array.from(arEl.options).some(x => x.value === o.aspect_ratio)) arEl.value = o.aspect_ratio; if (durEl && o.duration && Array.from(durEl.options).some(x => x.value === o.duration)) durEl.value = o.duration; if (qEl && o.quality && Array.from(qEl.options).some(x => x.value === o.quality)) qEl.value = o.quality; } } catch (e) {} }
function saveTelePromptLocal() { try { const b = document.getElementById("telePrompt"); if (b) localStorage.setItem("ghepclip_tele_prompt", b.value || ""); } catch (e) {} updateTelePromptCounter(); }
function onTeleSharedPromptInput() {
  if (teleActivePackIdx >= 0) { teleImages.forEach(im => { if (im.packIdx === teleActivePackIdx) im.packIdx = -1; }); teleActivePackIdx = -1; }
  const shared = (document.getElementById("telePrompt").value || "");
  if (telePromptMode === "rotate") { teleRotateRaw = shared; _saveRotateRaw("ghepclip_tele_rotate_raw", teleRotateRaw); updateTelePromptCounter(); _applyTeleRotateToDraftRows(false); updateTeleModeHintAndBatches(); return; }
  saveTelePromptLocal();
  if (teleHasServerSession || !teleImages.length) return;
  const mult = _getTeleClipsPerImg();
  if (telePromptMode === "all") {
    teleImages.forEach((im, idx) => {
      if (!Array.isArray(im.clipPrompts)) im.clipPrompts = [im.prompt || ""];
      if (!Array.isArray(im.clipCustom)) im.clipCustom = [Boolean(im._customPrompt)];
      if (!im._customPrompt) im.prompt = shared;
      for (let k = 0; k < mult; k++) { if (!im.clipCustom[k]) { im.clipPrompts[k] = shared; const ta = document.getElementById("teleRowPrompt_" + (idx * mult + k)); if (ta && document.activeElement !== ta) ta.value = shared; } }
    });
  } else if (telePromptMode === "per_batch" && teleEditBatchNo > 0) {
    teleImages.forEach((im, idx) => {
      if (Number(im.batch_no || 0) === teleEditBatchNo) {
        if (!Array.isArray(im.clipPrompts)) im.clipPrompts = [im.prompt || ""];
        if (!Array.isArray(im.clipCustom)) im.clipCustom = [];
        im.prompt = shared;
        for (let k = 0; k < mult; k++) { im.clipPrompts[k] = shared; im.clipCustom[k] = false; const ta = document.getElementById("teleRowPrompt_" + (idx * mult + k)); if (ta && document.activeElement !== ta) ta.value = shared; }
      }
    });
  }
}
function applyTeleSharedPromptToAllRows() {
  if (telePromptMode === "rotate" && !teleHasServerSession) {
    teleRotateRaw = document.getElementById("telePrompt").value || ""; _saveRotateRaw("ghepclip_tele_rotate_raw", teleRotateRaw);
    if (!_getTeleRotateList().length) { alert("Hãy dán các Prompt luân phiên (cách nhau 1 dòng trống) vào ô phía trên trước."); return; }
    teleActivePackIdx = -1; teleImages.forEach(im => { im.packIdx = -1; im._customPrompt = false; im.clipCustom = []; });
    _applyTeleRotateToDraftRows(true);
    return;
  }
  const shared = (document.getElementById("telePrompt").value || "").trim();
  if (!shared) return alert("Hãy nhập câu lệnh Prompt ở ô phía trên trước.");
  saveTelePromptLocal();
  if (teleHasServerSession) {
    api("/api/tele_web/update_prompt", { prompt: shared }).then(() => {
      document.querySelectorAll("#teleTableBody textarea.qt-prompt").forEach(ta => { if (ta.dataset.status === "pending" || ta.dataset.status === "error") ta.value = shared; });
      pollTeleStatus();
    }).catch(e => alert(e.message));
    return;
  }
  const mult = _getTeleClipsPerImg();
  teleImages.forEach((im, idx) => { im.prompt = shared; im._customPrompt = false; im.clipPrompts = Array(mult).fill(shared); im.clipCustom = Array(mult).fill(false); for (let k = 0; k < mult; k++) { const ta = document.getElementById("teleRowPrompt_" + (idx * mult + k)); if (ta) ta.value = shared; } });
}
function onTeleDraftPromptChange(imgIdx, clipIdx, val) { const im = teleImages[imgIdx]; if (!im) return; if (!Array.isArray(im.clipPrompts)) im.clipPrompts = [im.prompt || ""]; if (!Array.isArray(im.clipCustom)) im.clipCustom = [Boolean(im._customPrompt)]; im.clipPrompts[clipIdx] = val; im.clipCustom[clipIdx] = true; if (clipIdx === 0) { im.prompt = val; im._customPrompt = true; } }
async function onTeleServerPromptBlur(taskId, val) { try { await api("/api/tele_web/update_item_prompt", { task_id: taskId, prompt: val }); } catch (e) {} }
function updateTelePromptCounter() { const b = document.getElementById("telePrompt"), el = document.getElementById("telePromptLen"); if (!b || !el) return; if (telePromptMode === "rotate") { const list = _parseRotatePromptBlock(b.value || ""), mx = list.reduce((a, p) => Math.max(a, p.length), 0); el.textContent = `${list.length} Prompt (cách nhau dòng trống) • dài nhất ${mx} / 1024 ký tự` + (mx > 1024 ? " (sẽ tự cắt gọn)" : ""); el.style.color = mx > 1024 ? "var(--warm)" : "#6ee7b7"; return; } const n = (b.value || "").length; el.textContent = `${n} / 1024 ký tự` + (n > 1024 ? " (sẽ tự cắt gọn 1020 ký tự!)" : ""); el.style.color = n > 1024 ? "var(--warm)" : "var(--muted)"; }
const _LOCK_OUTFIT_TAIL = "Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên";
const _DOBO_OPENERS = [
  `người mẫu vừa đi vừa nói giọng miền nam \"quá trời cái bộ này đẹp dữ thần luôn á mấy bà! em nghe giá mà giật mình luôn á, vừa rẻ vừa xịn xò nữa, bửa tình cờ thấy bộ này em đặt thử mà ai dè đâu mặc dô thấy ưng ghê luôn,Mấy chị coi chất vải nè, mềm, mát, mặc lên nhẹ người lắm. Nhìn thì sang, nền nã mà giá nhỏ xíu à mấy bà, tính ra quá được luôn!.\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, ${_LOCK_OUTFIT_TAIL}`,
  `người mẫu vừa đi vừa nói giọng miền nam \"Mấy chị ơi, bộ này đẹp dữ thần luôn á chèn! Em nghe giá mà giật mình, vừa rẻ vừa xịn xò. Bữa em tình cờ đặt thử, ai dè mặc dô mê quá trời. Form đứng dáng, màu sắc sang chảnh, ai gặp cũng hỏi em mua ở đâu, Mặc lên trẻ hẳn mà giá nghe xong chỉ muốn chốt thêm màu nữa, Vừa tôn dáng mà mặc lại quá trời dễ chịu!\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, ${_LOCK_OUTFIT_TAIL}`,
  `người mẫu vừa đi vừa nói giọng miền nam \"Mấy chế ơi, nhìn cái bộ này nè, đẹp muốn xỉu luôn á trời! Em coi giá mà hết hồn, rẻ gì đâu mà nhìn sang xịn mịn dữ thần. Bữa tình cờ đặt thử, ai dè mặc lên ưng ghê, form đứng dáng, màu sắc sang chảnh hết sảy, nhìn gọn dáng mà vẫn sang xịn mịn, đúng kiểu mua một lần là muốn mua thêm mấy màu nữa!\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, ${_LOCK_OUTFIT_TAIL}`,
  `người mẫu vừa đi vừa nói giọng miền nam \"Ủa mấy bà thấy bộ này chưa? Nhìn cái là biết sang rồi đó! Em nói giá ra chắc mấy bà cũng hết hồn như em, Vừa tôn dáng, vừa thoải mái, chị em bigsize mặc dô nhìn vẫn gọn gàng, Mấy chị coi chất vải nè, mềm, mát, mặc lên nhẹ người lắm. Nhìn thì sang, nền nã mà giá nhỏ xíu à mấy bà, tính ra quá được luôn\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, ${_LOCK_OUTFIT_TAIL}`,
  `người mẫu vừa đi vừa nói giọng miền nam \"Mấy bà biết cảm giác mua đồ online mà nhận về đẹp hơn tưởng tượng hông? Em đang mê mẩn cái bộ này luôn nè! Mặc lên nhìn trẻ hẳn, vừa sang vừa có gu, mà giá nghe xong chỉ muốn chốt thêm màu nữa. Công nhận lâu rồi em mới gặp bộ đồ mặc lên thấy tự tin dữ vậy á chèn, màu thì tôn da phôm thì tôn dáng\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, ${_LOCK_OUTFIT_TAIL}`,
];
const _LOCK_OUTFIT_TAIL_SHORT = "Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Trang phục đồng nhất tuyệt đối khi xoay người, cầm áo và zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên";
const _DOBO_CLOSERS = [
  `người mẫu vừa nói giọng miền nam \"Bộ này được đánh giá 5 sao liên tục, mấy chị bigsize cũng khen đáng mua lắm. Mặc nhà hay đi dạo cũng đều xinh, vừa đẹp vừa thoải mái dữ thần nha ai mê đồ sang xịn mịn mà giá còn hợp túi tiền thì hốt liền bộ này cho em nha! Giỏ hàng góc trái kìa, bấm lẹ trước khi hết hàng nghen mấy chế ơi!\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, ${_LOCK_OUTFIT_TAIL_SHORT}`,
  `người mẫu vừa nói giọng miền nam \"Nói thiệt luôn nha em thấy hiếm có bộ nào vừa đẹp vừa thoải mái như vầy lắm nghe. Mặc đi nhiều dịp, vừa mát mẻ, dễ chịu mà nhìn vẫn sang xịn quá trời, Nhìn đơn giản vậy thôi chứ mặc lên đẹp dữ lắm, mặc cả ngày cũng thoải mái. Có size cho mấy chị đầy đặn, thích thì bấm giỏ hàng bên trái nha mấy chế!\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, ${_LOCK_OUTFIT_TAIL_SHORT}`,
  `người mẫu vừa nói giọng miền nam \"Hiếm có bộ nào vừa đẹp vừa thoải mái như vầy, em mặc mà ai cũng hỏi mua ở đâu hết trơn. Đi ra ngoài thì mát, mặc ở nhà thì bao dễ chịu, Chốt lại là em này vừa đẹp, vừa thoải mái, Chị em bigsize mặc vô nhìn gọn người mà vẫn tự nhiên, không bị ôm khó chịu đâu! hốt lẹ về mặc cho kịp tết nha mấy chế ơi\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, ${_LOCK_OUTFIT_TAIL_SHORT}`,
  `người mẫu vừa nói giọng miền nam \"Hiếm có bộ nào vừa đẹp vừa thoải mái như vầy, em mặc mà ai cũng hỏi mua ở đâu hết trơn. Đi ra ngoài thì mát, mặc ở nhà thì bao dễ chịu. Tóm lại em này rất đáng có mặt trong tủ đồ nha, vừa dễ mặc, thoải mái mà lên dáng vẫn sang. Mấy chị em đầy đặn mặc vô nhìn cũng gọn người lắm chôt 1 bộ mặc thử hén\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, ${_LOCK_OUTFIT_TAIL_SHORT}`,
  `người mẫu vừa nói giọng miền nam \"Bộ này mặc ở nhà thì xinh, ra ngoài lại càng nổi bật, vừa mát mẻ vừa dễ chịu, diện được nhiều dịp lắm nghen! Có bigsize cho chị em mình tha hồ tự tin diện đẹp. Thiệt chớ bộ này đáng mua lắm luôn á, mặc ở nhà thì thoải mái mà đi chơi vẫn xinh xắn, lịch sự. Chị em bigsize mặc vô vẫn tự tin nha mấy chế\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, ${_LOCK_OUTFIT_TAIL_SHORT}`,
];
const _DONGU_OPENERS = [
  `người mẫu vừa đi vừa nói giọng miền nam \"Mấy bà biết cảm giác mua đồ online mà nhận về đẹp hơn tưởng tượng hông? Em đang mê mẩn cái bộ này luôn nè! đồ mặc nhà mà xinh quá trời luôn á. từ khi mặc dô là thấy dễ chịu liền, nằm ngủ hông bị bí hông hầm nóng gì hết trơn, ra ngoài hay đi qua đi lại trong nhà đều thoải mái lắm nha!\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, ${_LOCK_OUTFIT_TAIL}`,
  `người mẫu vừa đi vừa nói giọng miền nam \"Quá trời cái bộ này đẹp dữ thần luôn á mấy bà! Em nghe giá mà giật mình, vừa rẻ vừa xịn xò. Bữa tình cờ đặt thử, ai dè mặc dô ưng ghê luôn! Từ ngày có bộ này là em cứ muốn lấy ra mặc quài luôn á , ai mà mê đồ mặc thoải mái là phải thử bộ này nha, mặc nhẹ tênh luôn không bó khó chịu gì hết trơn á\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, ${_LOCK_OUTFIT_TAIL}`,
  `người mẫu vừa đi vừa nói giọng miền nam \"Trời ơi, mấy bữa nay nóng dữ thần, tối nằm xuống là lưng ướt nhẹp, trằn trọc hoài ngủ hông được đúng hông mấy chị? Em hồi trước cũng y chang vậy đó! Từ khi mặc bộ này là khác liền, mềm mát, nằm ngủ hông bị bí nóng gì hết trơn, Chất vải nhẹ, mặc không bí người mà nhìn gọn gàng dễ thương lắm nha mấy chế!\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, ${_LOCK_OUTFIT_TAIL}`,
  `người mẫu vừa đi vừa nói giọng miền nam \"Em kiếm đồ ngủ lâu lắm mới gặp đồ mặc đã vậy luôn á! Chất vải nhẹ, mặc không bí người mà nhìn gọn gàng dễ thương lắm nha mấy chế , Em công nhận bộ này mặc dễ chịu thiệt luôn á mấy bà! Vải mềm mịn, nhẹ tênh, mát người, nằm ngủ cũng thoải mái lắm nha. Nhìn đơn giản vậy thôi chứ mặc lên xinh dữ thần!!\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, ${_LOCK_OUTFIT_TAIL}`,
  `người mẫu vừa đi vừa nói giọng miền nam \"Em kiếm đồ ngủ lâu lắm mới gặp bộ mặc đã vậy luôn á! Chất vải nhẹ, hông bí người mà nhìn vẫn gọn gàng, dễ thương lắm nha mấy chế. Trời nóng mặc cũng dễ chịu, nằm máy lạnh thì càng thích, mặc từ sáng tới tối vẫn thoải mái, Mấy chị coi chất vải nè, mềm, mát, mặc lên nhẹ người lắm mà giá nhỏ xíu à mấy bà!\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, ${_LOCK_OUTFIT_TAIL}`,
];
const _DONGU_CLOSERS = [
  `người mẫu vừa nói giọng miền nam \"Phải nói là bộ này mặc ưng cái bụng ghê luôn á, trời nóng cũng thấy dễ chịu, nằm máy lạnh thì càng thích, mặc từ sáng tới tối vẫn thoải mái hết sức luôn, mặc ở nhà thì xinh, đi ngủ nằm thoải mác cực kì luôn, vừa mát mẻ vừa dễ chịu! Có size cho chị em bigsize luôn, giỏ hàng góc trái đang chờ mấy bà đó!\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, ${_LOCK_OUTFIT_TAIL_SHORT}`,
  `người mẫu vừa nói giọng miền nam \"Mặc dô dễ chịu hết sức mấy chị ơi, đi đứng hay ngồi nằm kiểu nào cũng thoải mái. Vải mát, nằm ngủ hông bí, hông hầm nóng gì hết trơn. Form rộng vừa phải, mặc ở nhà hay ra ngoài đều xinh, thích gì đâu luôn á, ai bigsize cũng gật gù “đáng mua lắm”. mặc nhà hay đi ngủ cũng đều xinh chốt lẹ mấy chế ơi.\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, ${_LOCK_OUTFIT_TAIL_SHORT}`,
  `người mẫu vừa nói giọng miền nam \"phôm rộng vừa phải, đi đứng hay nằm ngồi đều thoải mái lắm nghe. Mặc thử rồi mới thấy bộ này ưng thiệt sự luôn á, vải thì mềm nịnh tay , mặc dễ chịu mà mát lắm nghe, Đánh giá 5 sao liên tục, chị em bigsize cũng khen đáng mua lắm. Giỏ hàng góc trái kìa, bấm lẹ trước khi hết hàng nghen mấy chế ơi\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, ${_LOCK_OUTFIT_TAIL_SHORT}`,
  `người mẫu vừa nói giọng miền nam \"Mấy chế mê đồ thoải mái thì phải thử bộ này nha! Đi tới đi lui hay nằm nghỉ cả ngày cũng hông thấy vướng víu gì hết.,Mấy chị coi chất vải nè, mềm, mát, mặc lên nhẹ người lắm mà giá nhỏ xíu à, mua rồi mới biết ưng cỡ nào, có size cho chị em bigsize luôn! Giỏ hàng góc trái kìa, chốt lẹ mấy bà ơi!\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, ${_LOCK_OUTFIT_TAIL_SHORT}`,
  `người mẫu vừa nói giọng miền nam \"Phải nói là bộ này mặc ưng cái bụng ghê luôn á! Đánh giá 5 sao liên tục, chị em bigsize cũng khen đáng mua lắm,Thiệt chớ bộ này đáng mua lắm luôn á, đi ngủ thì mát mà mặc ở nhà thì bao thoải mái luôn! Mặc ở nhà hay đi ngủ đều xinh hết trơn nha! Giỏ hàng góc trái kìa, bấm lẹ trước khi hết hàng nghen\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, ${_LOCK_OUTFIT_TAIL_SHORT}`,
];
const BUILTIN_TELE_PROMPT_PACKS = [
  { name: "Đồ bộ 2 clip (6 cặp • 1 lần up)", clipsPerImg: 2, duration: "15s", quality: "720p", mode: "rotate", text: "người mẫu vừa đi vừa nói giọng miền nam \"quá trời cái bộ này đẹp dữ thần luôn á mấy bà! em nghe giá mà giật mình luôn á, vừa rẻ vừa xịn xò nữa, bửa tình cờ thấy bộ này em đặt thử mà ai dè đâu mặc dô thấy ưng ghê luôn,Mấy chị coi chất vải nè, mềm, mát, mặc lên nhẹ người lắm. Nhìn thì sang, nền nã mà giá nhỏ xíu à mấy bà, tính ra quá được luôn!.\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Bộ này được đánh giá 5 sao liên tục, mấy chị bigsize cũng khen đáng mua lắm. Mặc nhà hay đi dạo cũng đều xinh, vừa đẹp vừa thoải mái dữ thần nha ai mê đồ sang xịn mịn mà giá còn hợp túi tiền thì hốt liền bộ này cho em nha! Giỏ hàng góc trái kìa, bấm lẹ trước khi hết hàng nghen mấy chế ơi!\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Trang phục đồng nhất tuyệt đối khi xoay người, cầm áo và zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam \"Mấy chị ơi, bộ này đẹp dữ thần luôn á chèn! Em nghe giá mà giật mình, vừa rẻ vừa xịn xò. Bữa em tình cờ đặt thử, ai dè mặc dô mê quá trời. Form đứng dáng, màu sắc sang chảnh, ai gặp cũng hỏi em mua ở đâu, Mặc lên trẻ hẳn mà giá nghe xong chỉ muốn chốt thêm màu nữa, Vừa tôn dáng mà mặc lại quá trời dễ chịu!\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Nói thiệt luôn nha em thấy hiếm có bộ nào vừa đẹp vừa thoải mái như vầy lắm nghe. Mặc đi nhiều dịp, vừa mát mẻ, dễ chịu mà nhìn vẫn sang xịn quá trời, Nhìn đơn giản vậy thôi chứ mặc lên đẹp dữ lắm, mặc cả ngày cũng thoải mái. Có size cho mấy chị đầy đặn, thích thì bấm giỏ hàng bên trái nha mấy chế!\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Trang phục đồng nhất tuyệt đối khi xoay người, cầm áo và zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam \"Mấy chế ơi, nhìn cái bộ này nè, đẹp muốn xỉu luôn á trời! Em coi giá mà hết hồn, rẻ gì đâu mà nhìn sang xịn mịn dữ thần. Bữa tình cờ đặt thử, ai dè mặc lên ưng ghê, form đứng dáng, màu sắc sang chảnh hết sảy, nhìn gọn dáng mà vẫn sang xịn mịn, đúng kiểu mua một lần là muốn mua thêm mấy màu nữa!\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Hiếm có bộ nào vừa đẹp vừa thoải mái như vầy, em mặc mà ai cũng hỏi mua ở đâu hết trơn. Đi ra ngoài thì mát, mặc ở nhà thì bao dễ chịu, Chốt lại là em này vừa đẹp, vừa thoải mái, Chị em bigsize mặc vô nhìn gọn người mà vẫn tự nhiên, không bị ôm khó chịu đâu! hốt lẹ về mặc cho kịp tết nha mấy chế ơi\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Trang phục đồng nhất tuyệt đối khi xoay người, cầm áo và zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam \"Ủa mấy bà thấy bộ này chưa? Nhìn cái là biết sang rồi đó! Em nói giá ra chắc mấy bà cũng hết hồn như em, Vừa tôn dáng, vừa thoải mái, chị em bigsize mặc dô nhìn vẫn gọn gàng, Mấy chị coi chất vải nè, mềm, mát, mặc lên nhẹ người lắm. Nhìn thì sang, nền nã mà giá nhỏ xíu à mấy bà, tính ra quá được luôn\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Hiếm có bộ nào vừa đẹp vừa thoải mái như vầy, em mặc mà ai cũng hỏi mua ở đâu hết trơn. Đi ra ngoài thì mát, mặc ở nhà thì bao dễ chịu. Tóm lại em này rất đáng có mặt trong tủ đồ nha, vừa dễ mặc, thoải mái mà lên dáng vẫn sang. Mấy chị em đầy đặn mặc vô nhìn cũng gọn người lắm chôt 1 bộ mặc thử hén\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Trang phục đồng nhất tuyệt đối khi xoay người, cầm áo và zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam \"Mấy bà biết cảm giác mua đồ online mà nhận về đẹp hơn tưởng tượng hông? Em đang mê mẩn cái bộ này luôn nè! Mặc lên nhìn trẻ hẳn, vừa sang vừa có gu, mà giá nghe xong chỉ muốn chốt thêm màu nữa. Công nhận lâu rồi em mới gặp bộ đồ mặc lên thấy tự tin dữ vậy á chèn, màu thì tôn da phôm thì tôn dáng\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Bộ này mặc ở nhà thì xinh, ra ngoài lại càng nổi bật, vừa mát mẻ vừa dễ chịu, diện được nhiều dịp lắm nghen! Có bigsize cho chị em mình tha hồ tự tin diện đẹp. Thiệt chớ bộ này đáng mua lắm luôn á, mặc ở nhà thì thoải mái mà đi chơi vẫn xinh xắn, lịch sự. Chị em bigsize mặc vô vẫn tự tin nha mấy chế\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Trang phục đồng nhất tuyệt đối khi xoay người, cầm áo và zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam  \"Cái bộ kiểu này nó đẹp nhưng mà hơi đắt, chị em có điều kiện, có kinh tế một chút mới mua được bộ đồ kiểu này nha. Trời ơi cầm lên nó đẹp, đẹp điên luôn á chị em ơi. Phải có điều kiện mới mua cơ. Nhưng đó là mức giá ngày xưa, chứ bây giờ giá hời quá trời rồi, bấm vào giỏ hàng là thấy bất ngờ luôn\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc , Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Bộ này mặc ở nhà thì xinh, ra ngoài lại càng nổi bật, vừa mát mẻ vừa dễ chịu, diện được nhiều dịp lắm nghen! Có bigsize cho chị em mình tha hồ tự tin diện đẹp. Thiệt chớ bộ này đáng mua lắm luôn á, mặc ở nhà thì thoải mái mà đi chơi vẫn xinh xắn, lịch sự.  tuổi nào mặc vô vẫn tự tin nha mấy chế” vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên" },
  { name: "Đồ ngủ 2 clip (6 cặp • 1 lần up)", clipsPerImg: 2, duration: "15s", quality: "720p", mode: "rotate", text: "người mẫu vừa đi vừa nói giọng miền nam \"Mấy bà biết cảm giác mua đồ online mà nhận về đẹp hơn tưởng tượng hông? Em đang mê mẩn cái bộ này luôn nè! đồ mặc nhà mà xinh quá trời luôn á. từ khi mặc dô là thấy dễ chịu liền, nằm ngủ hông bị bí hông hầm nóng gì hết trơn, ra ngoài hay đi qua đi lại trong nhà đều thoải mái lắm nha!\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Phải nói là bộ này mặc ưng cái bụng ghê luôn á, trời nóng cũng thấy dễ chịu, nằm máy lạnh thì càng thích, mặc từ sáng tới tối vẫn thoải mái hết sức luôn, mặc ở nhà thì xinh, đi ngủ nằm thoải mác cực kì luôn, vừa mát mẻ vừa dễ chịu! Có size cho chị em bigsize luôn, giỏ hàng góc trái đang chờ mấy bà đó!\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Trang phục đồng nhất tuyệt đối khi xoay người, cầm áo và zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam \"Quá trời cái bộ này đẹp dữ thần luôn á mấy bà! Em nghe giá mà giật mình, vừa rẻ vừa xịn xò. Bữa tình cờ đặt thử, ai dè mặc dô ưng ghê luôn! Từ ngày có bộ này là em cứ muốn lấy ra mặc quài luôn á , ai mà mê đồ mặc thoải mái là phải thử bộ này nha, mặc nhẹ tênh luôn không bó khó chịu gì hết trơn á\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Mặc dô dễ chịu hết sức mấy chị ơi, đi đứng hay ngồi nằm kiểu nào cũng thoải mái. Vải mát, nằm ngủ hông bí, hông hầm nóng gì hết trơn. Form rộng vừa phải, mặc ở nhà hay ra ngoài đều xinh, thích gì đâu luôn á, ai bigsize cũng gật gù “đáng mua lắm”. mặc nhà hay đi ngủ cũng đều xinh chốt lẹ mấy chế ơi.\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Trang phục đồng nhất tuyệt đối khi xoay người, cầm áo và zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam \"Trời ơi, mấy bữa nay nóng dữ thần, tối nằm xuống là lưng ướt nhẹp, trằn trọc hoài ngủ hông được đúng hông mấy chị? Em hồi trước cũng y chang vậy đó! Từ khi mặc bộ này là khác liền, mềm mát, nằm ngủ hông bị bí nóng gì hết trơn, Chất vải nhẹ, mặc không bí người mà nhìn gọn gàng dễ thương lắm nha mấy chế!\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"phôm rộng vừa phải, đi đứng hay nằm ngồi đều thoải mái lắm nghe. Mặc thử rồi mới thấy bộ này ưng thiệt sự luôn á, vải thì mềm nịnh tay , mặc dễ chịu mà mát lắm nghe, Đánh giá 5 sao liên tục, chị em bigsize cũng khen đáng mua lắm. Giỏ hàng góc trái kìa, bấm lẹ trước khi hết hàng nghen mấy chế ơi\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Trang phục đồng nhất tuyệt đối khi xoay người, cầm áo và zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam \"Em kiếm đồ ngủ lâu lắm mới gặp đồ mặc đã vậy luôn á! Chất vải nhẹ, mặc không bí người mà nhìn gọn gàng dễ thương lắm nha mấy chế , Em công nhận bộ này mặc dễ chịu thiệt luôn á mấy bà! Vải mềm mịn, nhẹ tênh, mát người, nằm ngủ cũng thoải mái lắm nha. Nhìn đơn giản vậy thôi chứ mặc lên xinh dữ thần!!\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Mấy chế mê đồ thoải mái thì phải thử bộ này nha! Đi tới đi lui hay nằm nghỉ cả ngày cũng hông thấy vướng víu gì hết.,Mấy chị coi chất vải nè, mềm, mát, mặc lên nhẹ người lắm mà giá nhỏ xíu à, mua rồi mới biết ưng cỡ nào, có size cho chị em bigsize luôn! Giỏ hàng góc trái kìa, chốt lẹ mấy bà ơi!\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Trang phục đồng nhất tuyệt đối khi xoay người, cầm áo và zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam \"Em kiếm đồ ngủ lâu lắm mới gặp bộ mặc đã vậy luôn á! Chất vải nhẹ, hông bí người mà nhìn vẫn gọn gàng, dễ thương lắm nha mấy chế. Trời nóng mặc cũng dễ chịu, nằm máy lạnh thì càng thích, mặc từ sáng tới tối vẫn thoải mái, Mấy chị coi chất vải nè, mềm, mát, mặc lên nhẹ người lắm mà giá nhỏ xíu à mấy bà!\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Phải nói là bộ này mặc ưng cái bụng ghê luôn á! Đánh giá 5 sao liên tục, chị em bigsize cũng khen đáng mua lắm,Thiệt chớ bộ này đáng mua lắm luôn á, đi ngủ thì mát mà mặc ở nhà thì bao thoải mái luôn! Mặc ở nhà hay đi ngủ đều xinh hết trơn nha! Giỏ hàng góc trái kìa, bấm lẹ trước khi hết hàng nghen\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Trang phục đồng nhất tuyệt đối khi xoay người, cầm áo và zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam  \"Cái bộ kiểu này nó đẹp nhưng mà hơi đắt, chị em có điều kiện, có kinh tế một chút mới mua được bộ đồ kiểu này nha. Trời ơi cầm lên nó đẹp, đẹp điên luôn á chị em ơi. Phải có điều kiện mới mua cơ. Nhưng đó là mức giá ngày xưa, chứ bây giờ giá hời quá trời rồi, bấm vào giỏ hàng là thấy bất ngờ luôn\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc , Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"bộ này mặc ở nhà thì xinh, mà đi ngủ là bao mát luôn khỏi cần mở máy lạnh cũng được luôn á mấy chế, Thiệt chớ bộ này đáng mua lắm luôn á, được cái màu sắc đa dạng quá chừng tuổi nào mặc vô vẫn tự tin nha mấy chế, đủ size đủ số luôn! giỏ hàng em để sẳn góc trái chị em thích thì tham khảo thử nghe!” vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo đường may, form dáng, kiểu quần và chất liệu Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận.Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên" },
  { name: "Áo lẻ 2 clip (3 cặp • 1 lần up)", clipsPerImg: 2, duration: "15s", quality: "720p", mode: "rotate", text: "người mẫu vừa đi vừa nói giọng miền nam  \"quá trời cái áo này đẹp dữ thần luôn á mấy bà! em nghe giá mà giật mình luôn á, vừa rẻ vừa xịn xò nữa, bửa tình cờ thấy áo này em đặt thử mà ai dè đâu mặc dô thấy ưng ghê luôn,Mấy chị coi chất vải nè, mềm, mát, mặc lên nhẹ người lắm. Nhìn thì sang, nền nã mà giá nhỏ xíu à mấy bà, tính ra quá được luôn!.\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc , Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Thiết kế nhìn đơn giản vậy chớ lên dáng sang dữ thần à nghen, phần cổ với vai may gọn gàng nên nhìn người thanh thoát lắm! cỡ mấy bà bigsize là mặc đẹp điên luôn! mà ta nói dịp nào mặc cũng được đi cà phê hay ăn uống cuối tuần, sinh nhật hay đi du lịch là em nó cân hết nha! bà nào mê thì tham khảo thử nha!\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận, Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam  \"Cái áo kiểu này nó đẹp nhưng mà hơi đắt, chị em có điều kiện, có kinh tế một chút mới mua được bộ đồ kiểu này nha. Trời ơi cầm lên nó đẹp, đẹp điên luôn á chị em ơi. Phải có điều kiện mới mua cơ. Nhưng đó là mức giá ngày xưa, chứ bây giờ giá hời quá trời rồi, bấm vào giỏ hàng là thấy bất ngờ luôn.\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc , Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"mà mấy chị coi chất vải nè ta nói mát rượi luôn, thiết kế thì form chuẩn, rũ nhẹ vừa che khuyết điểm tinh tế vừa tôn nét sang trọng tự nhiên dễ phối đồ lắm nghe quần hay váy đều cân được hết, phơm đứng dáng nên đi làm đi chơi hay gặp bạn bè đều quá chừng ưng! bà nào tìm áo dễ mặc dễ phối thì tham khảo nha” vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Ưu tiên giữ nguyên sản phẩm hơn chuyển động., ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam  \"hời ơi chị em ơi, có ai giống em hông, mở tủ đồ ra mà toàn áo mặc lên là lộ dáng, nhăn nhúm nhìn muốn buồn ngang hông luôn. Kiếm quài mới gặp được cái áo này đúng kiểu chân ái, Mấy chị coi chất vải nè, mềm, mát, mặc lên nhẹ người lắm. Nhìn thì sang, nền nã mà giá nhỏ xíu à mấy bà, tính ra quá được luôn!\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc , Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"mà mấy chị coi chất vải nè ta nói mát rượi luôn, thiết kế thì form chuẩn, rũ nhẹ vừa che khuyết điểm tinh tế vừa tôn nét sang trọng tự nhiên dễ phối đồ lắm nghe quần hay váy đều cân được hết, phơm đứng dáng nên đi làm đi chơi hay gặp bạn bè đều quá chừng ưng! bà nào tìm áo dễ mặc dễ phối thì tham khảo nha” vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên" },
  { name: "Đầm tiệc 2 clip (2 cặp • 1 lần up)", clipsPerImg: 2, duration: "15s", quality: "720p", mode: "rotate", text: "người mẫu vừa đi vừa nói giọng miền nam  \"quá trời cái đầm này đẹp dữ thần luôn á mấy bà! em nghe giá mà giật mình luôn á, vừa rẻ vừa xịn xò nữa, bửa tình cờ thấy đầm này em đặt thử mà ai dè đâu mặc dô thấy ưng ghê luôn,Mấy chị coi chất vải nè, mềm, mát, mặc lên nhẹ người lắm. Nhìn thì sang, nền nã mà giá nhỏ xíu à mấy bà, tính ra quá được luôn!.\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc , Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Thiết kế nhìn đơn giản vậy chớ lên dáng sang dữ thần à nghen, phần cổ với vai may gọn gàng nên nhìn người thanh thoát lắm! cỡ mấy bà bigsize là mặc đẹp điên luôn! mà ta nói dịp nào mặc cũng được đi hội họp hay ăn uống cuối tuần, đám cưới đám tiệc là em nó cân hết nha! bà nào mê thì tham khảo thử nha!\" vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận.. Ưu tiên giữ nguyên sản phẩm hơn chuyển động, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa đi vừa nói giọng miền nam  \"Cái đầm kiểu này nó đẹp nhưng mà hơi đắt, chị em có điều kiện, có kinh tế một chút mới mua được bộ đồ kiểu này nha. Trời ơi cầm lên nó đẹp, đẹp điên luôn á chị em ơi. Phải có điều kiện mới mua cơ. Nhưng đó là mức giá ngày xưa, chứ bây giờ giá hời quá trời rồi, bấm vào giỏ hàng là thấy bất ngờ luôn.\" vừa thay đổi tư thế: người mẫu đi tới tay vuốt nhẹ áo trên móc , Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới. Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Chiếc áo trên móc phải có thiết kế giống hệt áo tham chiếu. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. Video dọc 9:16, ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên\n\nngười mẫu vừa nói giọng miền nam \"Mấy chị coi chất vải nè, mềm, mát, mặc lên nhẹ người lắm, dáng đứng phôm nhìn sang mà vẫn thoải mái, lên người vừa sang vừa trẻ, đi ra ngoài hay đi dự tiệc đều nỗi bật lắm luôn! nhất là với mấy chị em bigsize như mình nè! màu sắc thì cơ bản dễ phối phụ kiện, chị nào mà còn đang loay hoay kiếm đồ đi tiệc thì tham khảo thử nha!” vừa thay đổi tư thế: ban đầu đứng toàn thân, sau đó chuyển sang góc cận, đưa chiếc áo trên móc vào trước ngực rồi ôm áo vào lòng không lỗi cơ thể, Khóa cố định 100% chi tiết quần áo theo ảnh gốc trong tất cả khung hình. Không thay đổi hay làm biến mất bất kỳ chi tiết nhỏ nào: màu sắc, hoa văn, họa tiết, nơ, ren, nút, cổ áo, tay áo, viền áo, đường may, form dáng, kiểu quần và chất liệu. Không tự tạo thêm chi tiết mới.Trang phục phải đồng nhất tuyệt đối khi người mẫu đi, xoay người, cầm áo và camera zoom cận. Ưu tiên giữ nguyên sản phẩm hơn chuyển động. ánh sáng trong trẻo, không ám vàng, khẩu hình miệng khớp 100% lời thoại, giọng nữ miền Nam tự nhiên" },
];
function _telePackOverrideKey(idx) { return "ghepclip_tele_pack_override_" + idx; }
function _isTelePackEdited(idx) {
  try { return Boolean((localStorage.getItem(_telePackOverrideKey(idx)) || "").trim()); } catch (e) { return false; }
}
function _getTelePackText(idx) {
  try { const v = localStorage.getItem(_telePackOverrideKey(idx)); if (v && v.trim()) return v; } catch (e) {}
  const p = BUILTIN_TELE_PROMPT_PACKS[idx];
  return p ? p.text : "";
}
function saveTelePackOverride(idx) {
  const p = BUILTIN_TELE_PROMPT_PACKS[idx];
  if (!p) return;
  const txt = (document.getElementById("telePrompt").value || "").trim();
  if (!txt) { alert("Ô Prompt đang trống — bấm nút gói để nạp câu lệnh ra ô, sửa xong rồi mới bấm ✏️ Lưu."); return; }
  const nPrompts = txt.split(/\n\s*\n/).filter(x => x.trim()).length;
  const longest = Math.max(...txt.split(/\n\s*\n/).map(x => x.trim().length));
  let msg = `Lưu toàn bộ nội dung ô Prompt hiện tại (${nPrompts} prompt) làm câu lệnh MỚI cho gói "${p.name}"?\n\n(Bấm ↺ Gốc cạnh gói bất cứ lúc nào để quay về câu lệnh ban đầu.)`;
  if (longest > 1020) msg += `\n\n⚠ Có prompt dài ${longest} ký tự (> 1020) — Telegram sẽ cắt mất phần cuối. Nên rút gọn bớt!`;
  if (!confirm(msg)) return;
  try { localStorage.setItem(_telePackOverrideKey(idx), txt); } catch (e) { alert("Không lưu được: " + e.message); return; }
  renderTeleSavedPrompts();
  alert(`✓ Đã lưu câu lệnh mới cho "${p.name}"! Từ giờ bấm gói này sẽ nạp câu lệnh bạn vừa sửa.`);
}
function resetTelePackOverride(idx) {
  const p = BUILTIN_TELE_PROMPT_PACKS[idx];
  if (!p) return;
  if (!confirm(`Quay gói "${p.name}" về câu lệnh GỐC ban đầu? (Câu lệnh bạn đã sửa sẽ bị xoá)`)) return;
  try { localStorage.removeItem(_telePackOverrideKey(idx)); } catch (e) {}
  renderTeleSavedPrompts();
}
function _splitPrompts(txt) {
  return String(txt || "").split(/\n\s*\n/).map(x => x.trim()).filter(Boolean);
}
let _packEdIdx = -1;
let _packEdRoot = null;
function _peClipLabel(per, c) {
  if (per === 2 && _packEdIdx >= 2) return c === 0 ? "🎬 Clip 1 (mở đầu)" : "🎬 Clip 2 (kết / chốt đơn)";
  if (per === 2) return c === 0 ? "🎬 Clip 1 — đi tới, vuốt áo trên móc" : "🎬 Clip 2 — đứng toàn thân → cận, ôm áo";
  return `🎬 Clip ${c + 1}`;
}
function _peCntHtml(len) {
  const bad = len > 1020;
  return `<span class="pe-cnt" style="font-size:11px; font-weight:700; color:${bad ? "#f87171" : "#94a3b8"};">${len} / 1020 ký tự${bad ? " ⚠ quá dài, Telegram sẽ cắt mất phần cuối" : ""}</span>`;
}
function _peCollect() {
  if (!_packEdRoot) return [];
  return Array.from(_packEdRoot.querySelectorAll(".pe-group")).map(g =>
    Array.from(g.querySelectorAll("textarea.pe-ta")).map(t => t.value.replace(/\n\s*\n+/g, "\n").trim())
  );
}
function _peRender(groups, per) {
  if (!_packEdRoot) return;
  const list = _packEdRoot.querySelector(".pe-list");
  list.innerHTML = groups.map((g, gi) => `
    <div class="pe-group" style="border:1px solid rgba(148,163,184,0.22); border-radius:12px; padding:10px 12px; margin-bottom:10px; background:rgba(15,23,42,0.6);">
      <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:6px;">
        <b style="color:#6ee7b7; font-size:13px;">Cặp ${gi + 1}</b>
        <div style="display:flex; gap:6px;">
          <button class="small" data-pe-act="up" data-g="${gi}" title="Đưa cặp này lên trên" ${gi === 0 ? "disabled" : ""}>↑</button>
          <button class="small" data-pe-act="down" data-g="${gi}" title="Đưa cặp này xuống dưới" ${gi === groups.length - 1 ? "disabled" : ""}>↓</button>
          <button class="small soft-matcha" data-pe-act="dup" data-g="${gi}" title="Nhân bản cặp này để sửa lời thoại">⧉ Nhân bản</button>
          <button class="small danger" data-pe-act="del" data-g="${gi}" title="Xoá cặp này">🗑 Xoá</button>
        </div>
      </div>
      ${Array.from({ length: per }, (_, c) => {
        const v = g[c] || "";
        return `<div style="margin-top:6px;">
          <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:3px;">
            <span style="font-size:11.5px; color:#cbd5e1; font-weight:600;">${_peClipLabel(per, c)}</span>${_peCntHtml(v.length)}
          </div>
          <textarea class="pe-ta" rows="5" style="width:100%; box-sizing:border-box; font-size:12.5px; line-height:1.45; resize:vertical;" placeholder="Nhập Prompt cho clip ${c + 1}...">${escapeHtml(v)}</textarea>
        </div>`;
      }).join("")}
    </div>`).join("");
  const sub = _packEdRoot.querySelector(".pe-sub");
  if (sub) sub.textContent = `${groups.length} cặp × ${per} clip = ${groups.length * per} Prompt • Mỗi ảnh lấy lần lượt 1 cặp (Ảnh 1 → Cặp 1, Ảnh 2 → Cặp 2... hết thì quay lại Cặp 1)`;
}
function closeTelePackEditor() {
  if (_packEdRoot) { _packEdRoot.remove(); _packEdRoot = null; }
  _packEdIdx = -1;
}
function openTelePackEditor(idx) {
  const pack = BUILTIN_TELE_PROMPT_PACKS[idx];
  if (!pack) return;
  closeTelePackEditor();
  _packEdIdx = idx;
  const per = Math.max(1, Number(pack.clipsPerImg) || 2);
  const list = _splitPrompts(_getTelePackText(idx));
  const groups = [];
  for (let i = 0; i < list.length; i += per) groups.push(list.slice(i, i + per));
  if (!groups.length) groups.push(Array(per).fill(""));
  const root = document.createElement("div");
  root.style.cssText = "position:fixed; inset:0; z-index:99999; background:rgba(3,7,18,0.74); display:flex; align-items:center; justify-content:center; padding:18px;";
  root.innerHTML = `
    <div style="width:min(1000px, 96vw); max-height:92vh; display:flex; flex-direction:column; background:#0b1220; border:1px solid rgba(110,231,183,0.35); border-radius:16px; box-shadow:0 24px 80px rgba(0,0,0,0.6);">
      <div style="padding:14px 18px 10px; border-bottom:1px solid rgba(148,163,184,0.18); display:flex; justify-content:space-between; align-items:flex-start; gap:10px;">
        <div>
          <div style="font-size:16px; font-weight:800; color:#e2e8f0;">✏️ Sửa gói: ${escapeHtml(pack.name.replace(/\s*\(.*\)\s*$/, ""))}${_isTelePackEdited(idx) ? ' <span style="font-size:11px; color:#fbbf24;">(đang dùng bản bạn đã sửa)</span>' : ""}</div>
          <div class="pe-sub" style="font-size:11.5px; color:#94a3b8; margin-top:3px;"></div>
        </div>
        <button class="small" data-pe-act="close" title="Đóng (không lưu)">✕</button>
      </div>
      <div class="pe-list" style="padding:12px 18px; overflow:auto; flex:1;"></div>
      <div style="padding:10px 18px 14px; border-top:1px solid rgba(148,163,184,0.18); display:flex; justify-content:space-between; align-items:center; gap:8px; flex-wrap:wrap;">
        <div style="display:flex; gap:6px; flex-wrap:wrap;">
          <button class="small soft-matcha" data-pe-act="add" title="Thêm 1 cặp mới (copy cặp cuối để bạn chỉ cần sửa lời thoại)">＋ Thêm cặp</button>
          <button class="small soft-warm" data-pe-act="reset" title="Bỏ hết chỉnh sửa, quay về câu lệnh gốc ban đầu">↺ Về câu lệnh gốc</button>
        </div>
        <div style="display:flex; gap:6px; flex-wrap:wrap;">
          <button class="small soft-matcha" onclick="appendTeleImagesForPack(${idx})" title="Lưu &amp; chọn ảnh nối tiếp vào danh sách đang có bằng riêng gói này (chạy chung nhiều loại 1 đêm!)">➕ Nối thêm ảnh</button>
          <button class="small soft-matcha" onclick="appendTeleFolderForPack(${idx})" title="Lưu &amp; chọn nguyên thư mục ảnh nối tiếp vào danh sách đang có bằng riêng gói này (chạy chung Đồ bộ + Đồ ngủ + Áo lẻ 1 đêm!)">📁 Nối thêm thư mục</button>
          <button class="small" data-pe-act="close">Huỷ</button>
          <button class="small soft-matcha" data-pe-act="save" title="Lưu lại câu lệnh">💾 Lưu</button>
          <button class="sv-cta-inline" data-pe-act="use" style="padding:6px 14px;" title="Lưu + áp gói này cho toàn bộ danh sách">✅ Lưu &amp; dùng gói này</button>
        </div>
      </div>
    </div>`;
  document.body.appendChild(root);
  _packEdRoot = root;
  root.addEventListener("mousedown", e => { if (e.target === root) closeTelePackEditor(); });
  root.addEventListener("input", e => {
    const ta = e.target;
    if (!ta.classList || !ta.classList.contains("pe-ta")) return;
    const cnt = ta.parentElement.querySelector(".pe-cnt");
    if (cnt) cnt.outerHTML = _peCntHtml(ta.value.length);
  });
  root.addEventListener("click", e => {
    const btn = e.target.closest("[data-pe-act]");
    if (!btn) return;
    const act = btn.getAttribute("data-pe-act");
    const gi = Number(btn.getAttribute("data-g"));
    const cur = _peCollect();
    if (act === "close") return closeTelePackEditor();
    if (act === "add") { cur.push(cur.length ? cur[cur.length - 1].slice() : Array(per).fill("")); _peRender(cur, per); const l = root.querySelector(".pe-list"); l.scrollTop = l.scrollHeight; return; }
    if (act === "dup") { cur.splice(gi + 1, 0, cur[gi].slice()); return _peRender(cur, per); }
    if (act === "del") {
      if (cur.length <= 1) return alert("Gói phải còn ít nhất 1 cặp.");
      if (!confirm(`Xoá Cặp ${gi + 1}?`)) return;
      cur.splice(gi, 1); return _peRender(cur, per);
    }
    if (act === "up" && gi > 0) { [cur[gi - 1], cur[gi]] = [cur[gi], cur[gi - 1]]; return _peRender(cur, per); }
    if (act === "down" && gi < cur.length - 1) { [cur[gi + 1], cur[gi]] = [cur[gi], cur[gi + 1]]; return _peRender(cur, per); }
    if (act === "reset") {
      if (!confirm("Bỏ hết chỉnh sửa và quay gói này về câu lệnh GỐC ban đầu?")) return;
      try { localStorage.removeItem(_telePackOverrideKey(idx)); } catch (err) {}
      renderTeleSavedPrompts();
      const base = _splitPrompts(pack.text), g2 = [];
      for (let i = 0; i < base.length; i += per) g2.push(base.slice(i, i + per));
      if (!g2.length) g2.push(Array(per).fill(""));
      return _peRender(g2, per);
    }
    if (act === "save" || act === "use") {
      for (let g = 0; g < cur.length; g++) {
        for (let c = 0; c < per; c++) {
          if (!cur[g][c]) return alert(`Cặp ${g + 1} còn trống ${_peClipLabel(per, c).replace("🎬 ", "")} — điền vào hoặc xoá cặp đó.`);
        }
      }
      const longest = Math.max(...cur.flat().map(x => x.length));
      if (longest > 1020 && !confirm(`Có Prompt dài ${longest} ký tự (> 1020) — Telegram sẽ cắt mất phần cuối (thường là câu khẩu hình / giọng miền Nam).\n\nVẫn lưu?`)) return;
      const text = cur.flat().join("\n\n");
      try {
        if (text === String(pack.text || "").trim()) localStorage.removeItem(_telePackOverrideKey(idx));
        else localStorage.setItem(_telePackOverrideKey(idx), text);
      } catch (err) { return alert("Không lưu được: " + err.message); }
      renderTeleSavedPrompts();
      closeTelePackEditor();
      if (act === "use") applyBuiltinTelePack(idx);
    }
  });
  _peRender(groups, per);
}
function applyBuiltinTelePack(i) {
  const p = BUILTIN_TELE_PROMPT_PACKS[i];
  if (!p) return;
  if (p.clipsPerImg) { const sel = document.getElementById("teleClipsPerImg"); if (sel) sel.value = String(p.clipsPerImg); }
  if (p.duration) { const durSel = document.getElementById("teleDuration"); if (durSel && Array.from(durSel.options).some(o => o.value === p.duration)) durSel.value = p.duration; }
  if (p.quality) { const qSel = document.getElementById("teleQuality"); if (qSel && Array.from(qSel.options).some(o => o.value === p.quality)) qSel.value = p.quality; }
  onChangeTeleVideoOpts();
  if (p.mode === "rotate" && telePromptMode !== "rotate") setTelePromptMode("rotate");
  const hasOtherPack = teleImages.some(im => typeof im.packIdx === "number" && im.packIdx >= 0 && im.packIdx !== i);
  if (hasOtherPack && !confirm(`Danh sách đang trộn nhiều loại gói khác nhau.\n\nBấm OK để đổi TẤT CẢ ${teleImages.length} ảnh sang "${_shortPackLabel(i)}", hoặc bấm Huỷ để giữ nguyên các loại đã chia ở dưới.`)) return;
  teleActivePackIdx = i;
  const box = document.getElementById("telePrompt"); if (box) box.value = _getTelePackText(i);
  teleRotateRaw = box ? box.value : ""; _saveRotateRaw("ghepclip_tele_rotate_raw", teleRotateRaw); updateTelePromptCounter();
  teleImages.forEach(im => { im.packIdx = i; im.clipCustom = []; im._customPrompt = false; });
  updateTeleModeHintAndBatches(); renderTeleImages();
}
function getTeleSavedPrompts() { try { return JSON.parse(localStorage.getItem(TELE_PROMPTS_KEY) || "[]") || []; } catch (e) { return []; } }
function saveCurrentTelePromptPreset() {
  const t = (document.getElementById("telePrompt").value || "").trim();
  if (!t) return alert("Hãy nhập Prompt trước.");
  const mult = _getTeleClipsPerImg(), durEl = document.getElementById("teleDuration"), qEl = document.getElementById("teleQuality"), duration = durEl ? (durEl.value || "15s") : "15s", quality = qEl ? (qEl.value || "720p") : "720p";
  const mode = (/\n\s*\n/.test(t) || telePromptMode === "rotate") ? "rotate" : telePromptMode;
  const defName = mult > 1 ? `Bộ ${mult} clip (${duration} ${quality})` : `Thoại miền Nam (${duration} ${quality})`;
  const nm = prompt(`Đặt tên gợi nhớ (tự nhớ luôn ×${mult} clip/ảnh • ${duration} • ${quality} • ${mode === "rotate" ? "Luân phiên" : "1 Prompt"}):`, defName);
  if (!nm || !nm.trim()) return;
  const list = getTeleSavedPrompts().filter(x => x.name !== nm.trim());
  list.push({ name: nm.trim(), text: t, clipsPerImg: mult, duration, quality, mode });
  try { localStorage.setItem(TELE_PROMPTS_KEY, JSON.stringify(list)); } catch (e) {}
  renderTeleSavedPrompts();
}
function applyTeleSavedPrompt(i) {
  const list = getTeleSavedPrompts(), item = list[i];
  if (!item) return;
  const txt = item.text || "";
  if (item.clipsPerImg) { const sel = document.getElementById("teleClipsPerImg"); if (sel) sel.value = String(item.clipsPerImg); }
  if (item.duration) { const durSel = document.getElementById("teleDuration"); if (durSel && Array.from(durSel.options).some(o => o.value === item.duration)) durSel.value = item.duration; }
  if (item.quality) { const qSel = document.getElementById("teleQuality"); if (qSel && Array.from(qSel.options).some(o => o.value === item.quality)) qSel.value = item.quality; }
  if (telePromptMode === "per_batch" && teleImages.length > 0 && teleEditBatchNo === 0) {
    onChangeTeleVideoOpts(true);
    document.getElementById("telePrompt").value = txt;
    updateTelePromptCounter(); updateTeleModeHintAndBatches(); renderTeleImages();
    return;
  }
  onChangeTeleVideoOpts();
  const wantMode = item.mode || (/\n\s*\n/.test(txt) ? "rotate" : "all");
  if (telePromptMode !== "per_batch" && wantMode && telePromptMode !== wantMode) setTelePromptMode(wantMode);
  const _d = (document.getElementById("teleDuration")?.value || "15s"), _q = (document.getElementById("teleQuality")?.value || "720p");
  if (telePromptMode === "per_batch" && teleEditBatchNo > 0) {
    teleImages.forEach(im => { if (im.batch_no === teleEditBatchNo) { im.duration = _d; im.quality = _q; im.clipCustom = []; im._customPrompt = false; } });
  } else {
    teleImages.forEach(im => { im.duration = _d; im.quality = _q; im.clipCustom = []; im._customPrompt = false; });
  }
  document.getElementById("telePrompt").value = txt;
  onTeleSharedPromptInput(); renderTeleImages();
}
function deleteTeleSavedPrompt(ev, i) { ev.stopPropagation(); const list = getTeleSavedPrompts(); list.splice(i, 1); try { localStorage.setItem(TELE_PROMPTS_KEY, JSON.stringify(list)); } catch (e) {} renderTeleSavedPrompts(); }
function renderTeleSavedPrompts() {
  const bar = document.getElementById("teleSavedPromptsBar"); if (!bar) return;
  const bHtml = BUILTIN_TELE_PROMPT_PACKS.map((p, i) => { const nPairs = Math.ceil(_splitPrompts(_getTelePackText(i)).length / Math.max(1, Number(p.clipsPerImg) || 2)); const nm = String(p.name).replace(/\(\d+ cặp/, "(" + nPairs + " cặp"); return `<button class="small soft-matcha" style="padding:3px 9px; font-size:11.5px; font-weight:700;" onclick="openTelePackEditor(${i})" title="Bấm để mở bảng xem / sửa / thêm bớt từng cặp Prompt, rồi bấm ✅ Lưu &amp; dùng gói này">📦 ${escapeHtml(nm)}${_isTelePackEdited(i) ? " ✏️" : ""}</button>`; }).join("");
  const list = getTeleSavedPrompts();
  const uHtml = list.map((it, i) => {
    const meta = [it.clipsPerImg ? `×${it.clipsPerImg}` : "", it.duration || "", it.quality || ""].filter(Boolean).join(" • ");
    const tag = meta ? ` <span style="opacity:0.75;font-size:10.5px;">(${escapeHtml(meta)})</span>` : "";
    return `<button class="small soft-warm" style="padding:3px 8px; font-size:11.5px;" onclick="applyTeleSavedPrompt(${i})" title="Bấm 1 cái tự bật ${escapeHtml(meta || "bộ Prompt đã lưu")} + nạp Prompt!">⭐ ${escapeHtml(it.name)}${tag} <span onclick="deleteTeleSavedPrompt(event,${i})" style="margin-left:4px;opacity:0.75;">×</span></button>`;
  }).join("");
  bar.innerHTML = bHtml + uHtml;
}
async function copyTelePromptOnly() { const t = (document.getElementById("telePrompt").value || "").trim(); if (t) try { await navigator.clipboard.writeText(t); } catch (e) {} }
function clearTelePromptBox() { document.getElementById("telePrompt").value = ""; saveTelePromptLocal(); }
async function applyTelePromptLive() { const t = (document.getElementById("telePrompt").value || "").trim(); if (!t) return alert("Prompt không được để trống."); try { await api("/api/tele_web/update_prompt", { prompt: t }); pollTeleStatus(); } catch (e) { alert(e.message); } }
function initTeleTab() { const ib = document.getElementById("teleImportCgptBtn"); if (ib) ib.classList.toggle("hidden", !cgptLastOutDir); startTeleStatusPolling(); }
function updateTeleExtUi(st) {
  teleExtConnected = Boolean(st.extension_connected);
  const bar = document.getElementById("teleExtBar"), badge = document.getElementById("teleExtBadge");
  if (!bar || !badge) return;
  bar.classList.toggle("connected", teleExtConnected);
  if (st.browser_error) { badge.className = "pill danger"; badge.textContent = "⚠ " + String(st.browser_error).slice(0, 42); return; }
  if (st.browser_launching) { badge.className = "pill warn"; badge.textContent = st.headless_pref ? "🟡 ⏳ Đang mở Telegram chế độ Ẩn (chờ vài giây)..." : "🟡 ⏳ Đang mở cửa sổ Telegram Web K..."; return; }
  if (teleExtConnected) {
    badge.className = "pill ok";
    const cn = st.chat_title ? ` (${st.chat_title})` : "";
    const mt = st.headless ? " • 👻 Ẩn" : "";
    badge.textContent = `🟢 Đã nối Telegram Web K${cn}${mt}`;
  } else if (st.browser_open && !st.logged_in) {
    badge.className = "pill warn"; badge.textContent = "🟡 Đang mở Telegram — hãy quét mã QR";
  } else {
    badge.className = "pill warn"; badge.textContent = "⚪ Chưa mở Telegram Web K";
  }
}
function _getTeleClipsPerImg() { const el = document.getElementById("teleClipsPerImg"); return Math.max(1, Math.min(3, el ? Number(el.value || 1) : 1)); }
function duplicateTeleImage(i) { const src = teleImages[i]; if (!src) return; teleImages.splice(i + 1, 0, { ...src, clipPrompts: Array.isArray(src.clipPrompts) ? [...src.clipPrompts] : [src.prompt || ""], clipCustom: telePromptMode === "rotate" ? [] : (Array.isArray(src.clipCustom) ? [...src.clipCustom] : []) }); if (telePromptMode === "rotate") _applyTeleRotateToDraftRows(false); updateTeleModeHintAndBatches(); renderTeleImages(); }
function renderTeleImages() {
  const tbody = document.getElementById("teleTableBody"), c = document.getElementById("teleImgCount"), b = document.getElementById("startTeleBtn");
  const mult = _getTeleClipsPerImg(), totalVids = teleImages.length * mult;
  if (!teleImages.length) {
    if (c) { c.textContent = "0 ảnh"; c.className = "pill"; }
    if (b && !teleWasRunning) { b.classList.remove("btn-running-red"); b.disabled = false; b.textContent = "▶ Bắt đầu tạo video"; }
    if (tbody) tbody.innerHTML = `<tr><td colspan="7" style="text-align:center; padding:54px 16px; color:var(--muted);"><div style="font-size:26px; margin-bottom:6px;">⚡</div>Bấm <b>+ Chọn ảnh</b> hoặc <b>+ Chọn thư mục</b> — mỗi ảnh kèm câu lệnh &amp; video trả về từ Bot Grok sẽ hiển thị trực tiếp từng dòng tại đây!</td></tr>`;
    return;
  }
  if (c) { c.textContent = mult > 1 ? `${teleImages.length} ảnh × ${mult} = ${totalVids} clip` : `${teleImages.length} ảnh`; c.className = "pill ok"; }
  if (b && !teleWasRunning) { b.classList.remove("btn-running-red"); b.disabled = false; b.textContent = mult > 1 ? `▶ Tạo ${totalVids} video Grok (×${mult})` : `▶ Tạo ${totalVids} video Grok`; }
  if (!tbody) return;
  const rows = _buildTeleDraftRows();
  tbody.innerHTML = rows.map(r => {
    const img = r.img;
    const clipTag = r.mult > 1 ? `<span style="display:inline-block; padding:1px 6px; border-radius:999px; font-size:10.5px; font-weight:700; margin-left:4px; background:${r.clipIdx === 0 ? 'rgba(52,211,153,0.16); color:#6ee7b7; border:1px solid rgba(52,211,153,0.35)' : 'rgba(251,191,36,0.16); color:#fcd34d; border:1px solid rgba(251,191,36,0.35)'};">Clip ${r.clipIdx + 1}/${r.mult}</span>` : "";
    const rowDur = img.duration || (document.getElementById("teleDuration")?.value || "15s");
    const rowQual = img.quality || (document.getElementById("teleQuality")?.value || "720p");
    const durTag = `<span style="display:inline-block; padding:1px 6px; border-radius:999px; font-size:10px; font-weight:700; margin-left:4px; background:rgba(251,191,36,0.14); color:#fcd34d; border:1px solid rgba(251,191,36,0.32);">⏱ ${escapeHtml(rowDur)} • ${escapeHtml(rowQual)}</span>`;
    return `<tr><td class="qt-idx">${r.flatIdx + 1}</td><td><img class="qt-thumb" loading="lazy" src="/api/image?path=${encodeURIComponent(img.path)}" alt="" onclick="previewFullImage('${encodeURIComponent(img.path)}','${encodeURIComponent(img.name)}')" /></td><td><div class="qt-fname" title="${escapeHtml(img.name)}">${escapeHtml(img.name)}</div><div class="qt-sub">Ảnh #${r.imgIdx + 1}${clipTag}${durTag}</div>${r.mult > 1 ? `<div class="qt-sub" style="opacity:0.78; font-size:11px;">→ ${escapeHtml(r.outPreview)}</div>` : ""}${_packBadgeHtml(r.packIdx, r.packSlot, r.batch_no, r.rotate_slot, r.savedPresetName)}${_rowPackSwitcherHtml(r)}</td><td><textarea id="teleRowPrompt_${r.flatIdx}" class="qt-prompt" rows="3" oninput="onTeleDraftPromptChange(${r.imgIdx}, ${r.clipIdx}, this.value)">${escapeHtml(r.prompt || "")}</textarea></td><td><span class="qt-status-pill st-pending">⏳ Chờ chạy</span></td><td style="color:var(--muted); font-size:12px;">Chưa tạo</td><td><div class="qt-act-btns"><button class="qt-act-btn retry" title="Nhân bản ảnh này để tạo thêm clip" onclick="duplicateTeleImage(${r.imgIdx})">+1</button><button class="qt-act-btn del" title="${r.mult > 1 ? `Bỏ ảnh #${r.imgIdx + 1} (cả ${r.mult} clip)` : 'Bỏ dòng này'}" onclick="removeTeleImage(${r.imgIdx})">✕</button></div></td></tr>`;
  }).join("");
}
function removeTeleImage(i) { teleImages.splice(i, 1); if (telePromptMode === "rotate") _applyTeleRotateToDraftRows(false); updateTeleModeHintAndBatches(); renderTeleImages(); }
function clearTeleImages() { teleImages = []; teleTableKey = ""; teleNextBatchNo = 1; teleEditBatchNo = 0; updateTeleModeHintAndBatches(); renderTeleImages(); }
async function _confirmDropTeleSession() {
  if (!teleHasServerSession) return true;
  let s = null;
  try { s = await api("/api/tele_web/status"); } catch (e) { return true; }
  if (!s || !s.total) return true;
  const items = s.items || [];
  const left = items.filter(it => it.status !== "done" && it.status !== "skipped").length;
  if (left <= 0) return true;
  if (s.running && !s.paused) {
    alert(`Đang chạy dở mẻ ${s.completed}/${s.total} clip.\n\nHãy bấm ⏸ Tạm dừng hoặc ✕ Dừng trước khi chọn ảnh mới.`);
    return false;
  }
  const doneN = items.length - left;
  return confirm(
    `⚠ Mẻ cũ còn dở: ${doneN}/${items.length} clip xong, còn ${left} clip CHƯA tạo${s.paused ? " (đang tạm dừng)" : ""}.\n\n` +
    `Chọn ảnh mới sẽ BỎ mẻ cũ khỏi danh sách (video đã tạo vẫn nằm trong thư mục lưu).\n\n` +
    `• Bấm Huỷ → giữ mẻ cũ, bấm ▶ Tiếp tục để chạy nốt.\n` +
    `• Bấm OK → bỏ mẻ cũ, nạp ảnh mới.`
  );
}
function _teleSkipExisting() {
  const el = document.getElementById("teleSkipExisting");
  return el ? Boolean(el.checked) : false;
}
function onToggleTeleSkipExisting(el) {
  try { localStorage.setItem("ghepclip_tele_skip_same_v953", el && el.checked ? "1" : "0"); } catch (e) {}
}
(function _restoreTeleSkipExisting() {
  const run = () => {
    const el = document.getElementById("teleSkipExisting");
    if (!el) return;
    try {
      const v = localStorage.getItem("ghepclip_tele_skip_same_v953");
      el.checked = (v === "1");
    } catch (e) { el.checked = false; }
  };
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", run); else run();
})();
async function pickTeleImages() {
  if (!(await _confirmDropTeleSession())) return;
  try {
    const r = await api("/api/cgpt/pick_images", { prompt: "Chọn 1 hoặc nhiều ảnh gửi Bot Grok" });
    if (!r.paths || !r.paths.length) return;
    if (teleHasServerSession) { try { await api("/api/tele_web/clear", {}); } catch (e) {} teleHasServerSession = false; teleTableKey = ""; }
    const shared = (document.getElementById("telePrompt").value || "");
    const _d = (document.getElementById("teleDuration")?.value || "15s"), _q = (document.getElementById("teleQuality")?.value || "720p");
    if (telePromptMode === "per_batch") {
      const bNo = teleNextBatchNo++; teleEditBatchNo = 0;
      for (const p of r.paths) teleImages.push({ path: p, name: baseName(p), prompt: shared, batch_no: bNo, _customPrompt: false, duration: _d, quality: _q });
    } else {
      for (const p of r.paths) teleImages.push({ path: p, name: baseName(p), prompt: telePromptMode === "per_image" ? "" : shared, batch_no: 0, _customPrompt: telePromptMode === "per_image", packIdx: telePromptMode === "rotate" ? teleActivePackIdx : -1, duration: _d, quality: _q });
    }
    if (telePromptMode === "rotate") _applyTeleRotateToDraftRows(false);
    const outEl = document.getElementById("teleOutFolder");
    if (outEl && !outEl.value.trim() && defaultTeleOutDir) outEl.value = defaultTeleOutDir;
    updateTeleModeHintAndBatches(); renderTeleImages();
  } catch (e) { alert(e.message); }
}
async function pickTeleImageFolder() { try { const r = await api("/api/pick_folder", { prompt: "Chọn thư mục ảnh gửi Bot Grok" }); if (r.path) await _loadTeleFolder(r.path); } catch (e) { alert(e.message); } }
async function importCgptFolderToTele() { if (cgptLastOutDir) await _loadTeleFolder(cgptLastOutDir); }
async function _loadTeleFolder(folderPath) {
  if (!(await _confirmDropTeleSession())) return;
  if (teleHasServerSession) { try { await api("/api/tele_web/clear", {}); } catch (e) {} teleHasServerSession = false; teleTableKey = ""; }
  const res = await api("/api/cgpt/scan_images", { folder: folderPath });
  if (!res.images || !res.images.length) return alert("Không tìm thấy ảnh nào trong thư mục này.");
  const shared = (document.getElementById("telePrompt").value || "");
  const _d = (document.getElementById("teleDuration")?.value || "15s"), _q = (document.getElementById("teleQuality")?.value || "720p");
  if (telePromptMode === "per_batch") {
    const bNo = teleNextBatchNo++; teleEditBatchNo = 0;
    res.images.forEach(x => teleImages.push({ path: x.path, name: x.name, prompt: shared, batch_no: bNo, _customPrompt: false, duration: _d, quality: _q }));
  } else {
    teleImages = res.images.map(x => ({ path: x.path, name: x.name, prompt: telePromptMode === "per_image" ? "" : shared, batch_no: 0, _customPrompt: telePromptMode === "per_image", packIdx: telePromptMode === "rotate" ? teleActivePackIdx : -1, duration: _d, quality: _q }));
  }
  if (telePromptMode === "rotate") _applyTeleRotateToDraftRows(false);
  const outEl = document.getElementById("teleOutFolder");
  if (outEl && !outEl.value.trim() && defaultTeleOutDir) outEl.value = defaultTeleOutDir;
  updateTeleModeHintAndBatches(); renderTeleImages();
}
async function browseTeleOutFolder() { try { const r = await api("/api/pick_folder", { prompt: "Chọn thư mục lưu video Grok" }); if (r.path) document.getElementById("teleOutFolder").value = r.path; } catch (e) { alert(e.message); } }
async function startTeleBatch() {
  if (teleHasServerSession && !teleWasRunning && teleRestoredPendingCount > 0 && !teleImages.length) {
    try {
      const arEl = document.getElementById("teleAspectRatio"), durEl = document.getElementById("teleDuration"), qualEl = document.getElementById("teleQuality");
      await api("/api/tele_web/resume_pending", { aspect_ratio: arEl ? arEl.value : "9:16", duration: durEl ? durEl.value : "15s", quality: qualEl ? qualEl.value : "720p" });
      startTeleStatusPolling(); return;
    } catch (e) { alert(e.message); return; }
  }
  if (!teleImages.length) return alert("Hãy bấm + Chọn ảnh hoặc + Chọn thư mục trước.");
  if (telePromptMode === "rotate") { teleRotateRaw = document.getElementById("telePrompt").value || ""; _saveRotateRaw("ghepclip_tele_rotate_raw", teleRotateRaw); _applyTeleRotateToDraftRows(false); }
  const rotList = telePromptMode === "rotate" ? _getTeleRotateList() : [];
  const promptText = telePromptMode === "rotate" ? (rotList[0] || "") : (document.getElementById("telePrompt").value || "").trim();
  const hasRowPrompt = teleImages.some(im => (im.prompt || "").trim());
  if (!promptText && !hasRowPrompt) return alert("Hãy nhập câu lệnh Prompt trước.");
  const outDir = (document.getElementById("teleOutFolder").value || "").trim();
  if (!outDir) return alert("Hãy chọn thư mục lưu video.");
  if (telePromptMode !== "rotate") saveTelePromptLocal();
  try {
    teleTableKey = "";
    const ar = document.getElementById("teleAutoRetryEnd");
    const hideEl = document.getElementById("teleHideChrome");
    const arEl = document.getElementById("teleAspectRatio");
    const durEl = document.getElementById("teleDuration");
    const qualEl = document.getElementById("teleQuality");
    const bpEl = document.getElementById("teleBotProfile");
    const draftRows = _buildTeleDraftRows();
    const expandedImages = draftRows.map(r => ({ path: r.img.path, name: r.img.name, prompt: (r.prompt || "").trim() || promptText, batch_no: r.batch_no || 0, duration: r.img.duration || (durEl ? durEl.value : "15s"), quality: r.img.quality || (qualEl ? qualEl.value : "720p") }));
    await api("/api/tele_web/start", { images: expandedImages, prompt: promptText, output_dir: outDir, delay_sec: Number(document.getElementById("teleDelaySec").value || 4), timeout_sec: Number(document.getElementById("teleTimeoutSec").value || 300), skip_existing: _teleSkipExisting(), auto_retry_end: ar ? Boolean(ar.checked) : true, aspect_ratio: arEl ? arEl.value : "9:16", duration: durEl ? durEl.value : "15s", quality: qualEl ? qualEl.value : "720p", bot_profile: bpEl ? bpEl.value : "grok_studio", custom_bot_username: _getCustomBotUsername(), headless: hideEl ? Boolean(hideEl.checked) : false });
    startTeleStatusPolling();
  } catch (e) { alert(e.message); }
}
function startTeleStatusPolling() { if (telePollTimer) clearInterval(telePollTimer); pollTeleStatus(); telePollTimer = setInterval(pollTeleStatus, 1800); }
function _renderTeleOutputCell(it) {
  if ((it.status === "done" || it.status === "skipped") && it.output_path) {
    return `<div class="qt-out-wrap"><div class="qt-out-thumb-box"><img loading="lazy" src="/api/thumb?path=${encodeURIComponent(it.output_path)}" alt="" onclick="previewSingleClipPath('${encodeURIComponent(it.output_path)}','${encodeURIComponent(it.output_name)}')" style="cursor:pointer;" /><button class="qt-play-mini" onclick="previewSingleClipPath('${encodeURIComponent(it.output_path)}','${encodeURIComponent(it.output_name)}')">▶</button></div><div style="min-width:0;"><div class="qt-fname" style="max-width:105px; color:#6ee7b7;" title="${escapeHtml(it.output_name)}">${escapeHtml(it.output_name)}</div><div class="qt-sub" style="max-width:105px;">${it.size_mb || 0} MB • bấm xem</div></div></div>`;
  }
  if (it.status === "running") return `<span style="font-size:11px; color:#5eead4;">⚡ Đang render MP4...</span>`;
  return `<span style="font-size:11px; color:var(--muted);">—</span>`;
}
function _syncTeleTable(items) {
  const tbody = document.getElementById("teleTableBody");
  if (!tbody) return;
  const structKey = items.map(it => it.task_id).join("|");
  if (structKey !== teleTableKey) {
    teleTableKey = structKey;
    tbody.innerHTML = items.map(it => `<tr data-task-id="${escapeHtml(it.task_id)}" class="row-${escapeHtml(it.status)}"><td class="qt-idx">${it.index+1}</td><td><img class="qt-thumb" loading="lazy" src="/api/image?path=${encodeURIComponent(it.image_path)}" alt="" onclick="previewFullImage('${encodeURIComponent(it.image_path)}','${encodeURIComponent(it.image_name)}')" /></td><td><div class="qt-fname" title="${escapeHtml(it.image_name)}">${escapeHtml(it.image_name)}</div><div class="qt-sub">→ ${escapeHtml(it.output_name)}${it.duration ? ` <span style="display:inline-block; padding:0 5px; border-radius:999px; font-size:10px; font-weight:700; background:rgba(251,191,36,0.14); color:#fcd34d; border:1px solid rgba(251,191,36,0.32);">⏱ ${escapeHtml(it.duration)}${it.quality ? " • " + escapeHtml(it.quality) : ""}</span>` : ""}</div>${_batchBadgeHtml(it.batch_no)}</td><td><textarea class="qt-prompt" rows="3" data-task-id="${escapeHtml(it.task_id)}" data-status="${escapeHtml(it.status)}" onblur="onTeleServerPromptBlur('${escapeHtml(it.task_id)}', this.value)">${escapeHtml(it.prompt || "")}</textarea></td><td data-cell="status">${_formatStatusBadge(it.status, it.message)}</td><td data-cell="output" data-out-key="${escapeHtml(it.status + ":" + it.output_path)}">${_renderTeleOutputCell(it)}</td><td data-cell="actions"><div class="qt-act-btns"><button class="qt-act-btn retry" title="Tạo lại riêng video dòng này" onclick="retryTeleSingle('${escapeHtml(it.task_id)}')">↻</button><button class="qt-act-btn del" title="Xoá bỏ dòng ảnh này khỏi hàng đợi" onclick="deleteTeleServerItem('${escapeHtml(it.task_id)}')">✕</button></div></td></tr>`).join("");
    return;
  }
  items.forEach(it => {
    const tr = tbody.querySelector(`tr[data-task-id="${CSS.escape(it.task_id)}"]`);
    if (!tr) return;
    tr.className = "row-" + it.status;
    const stCell = tr.querySelector('[data-cell="status"]'), nextSt = _formatStatusBadge(it.status, it.message);
    if (stCell && stCell.innerHTML !== nextSt) stCell.innerHTML = nextSt;
    const outCell = tr.querySelector('[data-cell="output"]'), nextKey = it.status + ":" + it.output_path;
    if (outCell && outCell.getAttribute("data-out-key") !== nextKey) { outCell.setAttribute("data-out-key", nextKey); outCell.innerHTML = _renderTeleOutputCell(it); }
    const ta = tr.querySelector("textarea.qt-prompt");
    if (ta) { ta.dataset.status = it.status; if (document.activeElement !== ta && (it.prompt || "") && ta.value !== it.prompt) ta.value = it.prompt; }
  });
}
async function pollTeleStatus() {
  try {
    const s = await api("/api/tele_web/status");
    updateTeleExtUi(s);
    if (!s.total) { teleHasServerSession = false; return; }
    teleHasServerSession = true; teleLastOutDir = s.output_dir || teleLastOutDir; teleLastPaused = Boolean(s.paused); teleLastSucceeded = Number(s.succeeded || 0) + Number(s.skipped || 0);
    const pf = document.getElementById("teleProgFill"); if (pf) pf.style.width = `${s.overall_progress || 0}%`;
    const cntPill = document.getElementById("teleImgCount"), pb = document.getElementById("telePauseBtn"), sb = document.getElementById("teleSkipBtn"), ob = document.getElementById("teleOpenOutBtn"), cb = document.getElementById("teleCancelBtn"), ban = document.getElementById("telePauseBanner"), liveBtn = document.getElementById("teleApplyPromptLiveBtn"), retryBtn = document.getElementById("teleRetryFailedBtn"), clearDoneBtn = document.getElementById("teleClearDoneBtn"), mergeBtn = document.getElementById("teleSendToMergeBtn");
    if (cntPill) { cntPill.textContent = `${s.succeeded}/${s.total} xong` + (s.failed ? ` • ${s.failed} lỗi` : ""); cntPill.className = s.failed ? "pill warn" : "pill ok"; }
    if (liveBtn) liveBtn.classList.toggle("hidden", !s.running);
    if (retryBtn) { const sr = (s.failed > 0 && (!s.running || s.paused)); retryBtn.classList.toggle("hidden", !sr); if (s.failed > 0) retryBtn.textContent = `↻ Chạy lại lỗi (${s.failed})`; }
    const teleStartBtn = document.getElementById("startTeleBtn");
    if (s.running) {
      teleWasRunning = true;
      if (teleStartBtn) { teleStartBtn.classList.add("btn-running-red"); teleStartBtn.disabled = true; teleStartBtn.textContent = s.paused ? `🔴 Tạm dừng (${s.completed}/${s.total})` : `🔴 Đang tạo video (${s.completed}/${s.total})...`; }
      document.getElementById("teleProgTitle").textContent = s.paused ? `⏸ Tạm dừng (${s.completed}/${s.total})` : `⚡ Đang tạo (${s.completed}/${s.total} • ${s.overall_progress}%)`;
      document.getElementById("teleProgSub").textContent = _teleEtaText(s);
      if (pb) { pb.classList.remove("hidden"); pb.textContent = s.paused ? "▶ Tiếp tục" : "⏸ Tạm dừng"; }
      if (sb) sb.classList.remove("hidden"); if (cb) cb.classList.remove("hidden"); if (ob) ob.classList.toggle("hidden", !teleLastOutDir);
      if (mergeBtn) mergeBtn.classList.add("hidden"); if (clearDoneBtn) clearDoneBtn.classList.add("hidden");
      if (ban) { if (s.paused && s.pause_reason) { ban.innerHTML = `⏸ <b>${escapeHtml(s.pause_reason)}</b>${_renderErrorFixTip(s.pause_reason)}`; ban.classList.remove("hidden"); } else ban.classList.add("hidden"); }
      if (s.paused && _isFatalPauseReason(s.pause_reason)) { const ek = `${s.pause_reason}|${s.completed}|${s.failed}`; if (ek !== teleLastErrorAlertKey) { teleLastErrorAlertKey = ek; playErrorAlert(s.pause_reason); } } else if (!s.paused) { teleLastErrorAlertKey = ""; }
    } else {
      teleLastErrorAlertKey = "";
      if (teleWasRunning && !s.cancelled) { teleWasRunning = false; if ((s.succeeded || 0) === 0 && (s.failed || 0) > 0) playErrorAlert("Tất cả video Grok đều bị lỗi, không tạo được clip nào"); else playCompletionChime(); } else teleWasRunning = false;
      const pendingLeft = (s.items || []).filter(it => it.status === "pending" || it.status === "error").length;
      teleRestoredPendingCount = pendingLeft;
      if (teleStartBtn) { teleStartBtn.classList.remove("btn-running-red"); teleStartBtn.disabled = false; const m = _getTeleClipsPerImg(), tv = teleImages.length * m; teleStartBtn.textContent = (pendingLeft > 0 && !tv) ? `▶ Tiếp tục còn ${pendingLeft} clip` : (tv ? (m > 1 ? `▶ Tạo ${tv} video Grok (×${m})` : `▶ Tạo ${tv} video Grok`) : "▶ Bắt đầu tạo video"); }
      if (pb) pb.classList.add("hidden"); if (sb) sb.classList.add("hidden"); if (cb) cb.classList.add("hidden"); if (ban) ban.classList.add("hidden"); if (ob) ob.classList.toggle("hidden", !teleLastOutDir);
      if (mergeBtn) mergeBtn.classList.toggle("hidden", !teleLastOutDir || teleLastSucceeded <= 0);
      if (clearDoneBtn) clearDoneBtn.classList.toggle("hidden", teleLastSucceeded <= 0);
      document.getElementById("teleProgTitle").textContent = s.cancelled ? `⏹ Đã dừng (${s.succeeded}/${s.total})` : `🔔 Hoàn tất ${s.succeeded}/${s.total}` + (s.failed ? ` (${s.failed} lỗi)` : "");
      document.getElementById("teleProgSub").textContent = `⏱ Tổng thời gian: ${_fmtDurVi(s.elapsed_sec)}`;
    }
    _syncTeleTable(s.items || []);
    const lb = document.getElementById("teleLogBox");
    if (lb) { const nextLog = (s.logs || []).join("\n") || "Nhật ký chạy từng bước trên Telegram Web sẽ hiện trực tiếp tại đây..."; if (lb.textContent !== nextLog) { lb.textContent = nextLog; lb.scrollTop = lb.scrollHeight; } }
  } catch (e) {}
}
async function retryTeleSingle(taskId) {
  const ta = document.querySelector(`#teleTableBody textarea[data-task-id="${CSS.escape(taskId)}"]`);
  try { await api("/api/tele_web/retry_single", { task_id: taskId, prompt: ta ? ta.value.trim() : "" }); startTeleStatusPolling(); } catch (e) { alert(e.message); }
}
async function deleteTeleServerItem(taskId) {
  try {
    const s = await api("/api/tele_web/delete_item", { task_id: taskId });
    teleTableKey = "";
    if (!s.total) { teleHasServerSession = false; teleImages = []; renderTeleImages(); }
    else pollTeleStatus();
  } catch (e) { alert(e.message); }
}
async function togglePauseTele() { try { await api(teleLastPaused ? "/api/tele_web/resume" : "/api/tele_web/pause", {}); pollTeleStatus(); } catch (e) {} }
async function skipTeleCurrent() { try { await api("/api/tele_web/skip", {}); pollTeleStatus(); } catch (e) {} }
async function cancelTeleBatch() { try { await api("/api/tele_web/cancel", {}); pollTeleStatus(); } catch (e) {} }
async function retryTeleFailed() { try { await api("/api/tele_web/retry_failed", {}); startTeleStatusPolling(); } catch (e) { alert(e.message); } }
async function openTeleOutputFolder() { if (teleLastOutDir) try { await api("/api/open_folder", { path: teleLastOutDir }); } catch (e) {} }
async function clearTeleDoneRows() { try { const s = await api("/api/tele_web/clear_done", {}); teleTableKey = ""; if (!s.total) _resetTeleUiToEmpty(); else pollTeleStatus(); } catch (e) { alert(e.message); } }
function sendTeleOutToMerge() { if (!teleLastOutDir) return; document.getElementById("srcFolder").value = teleLastOutDir; document.getElementById("outFolder").value = ""; switchTab("batch"); scanSrcFolder(); }
function _resetTeleUiToEmpty() {
  teleImages = []; teleTableKey = ""; teleHasServerSession = false; teleLastSucceeded = 0; teleNextBatchNo = 1; teleEditBatchNo = 0; updateTeleModeHintAndBatches(); renderTeleImages();
  const pf = document.getElementById("teleProgFill"); if (pf) pf.style.width = "0%";
  const pt = document.getElementById("teleProgTitle"); if (pt) pt.textContent = "Sẵn sàng";
  const ps = document.getElementById("teleProgSub"); if (ps) ps.textContent = "";
  const lb = document.getElementById("teleLogBox"); if (lb) lb.textContent = "Nhật ký chạy từng bước trên Telegram Web sẽ hiện trực tiếp tại đây...";
  ["teleRetryFailedBtn", "teleClearDoneBtn", "teleOpenOutBtn", "teleSendToMergeBtn"].forEach(id => { const el = document.getElementById(id); if (el) el.classList.add("hidden"); });
}
async function clearTeleAllOld() { if (teleHasServerSession || teleImages.length > 0) { if (!confirm("Xoá sạch danh sách ảnh & tiến độ hiện tại trên Tab Tạo Video Grok?\n(Các video .mp4 đã tải về máy vẫn giữ nguyên.)")) return; } try { if (teleHasServerSession) await api("/api/tele_web/clear", {}); _resetTeleUiToEmpty(); } catch (e) { alert(e.message); } }
async function trashTeleOldSources() {
  if (teleLastSucceeded <= 0) return;
  if (!confirm(`Chuyển toàn bộ ${teleLastSucceeded} ảnh GỐC đã tạo xong video vào Thùng rác (vẫn khôi phục được)?\n\n✓ Toàn bộ video .mp4 kết quả vẫn GIỮ NGUYÊN.\n✓ Các tấm bị lỗi sẽ KHÔNG bị xoá.`)) return;
  try { const r = await api("/api/tele_web/trash_sources", {}); _resetTeleUiToEmpty(); alert(`✓ Đã chuyển ${r.trashed} ảnh gốc cũ vào Thùng rác!`); } catch (e) { alert(e.message); }
}

let _latestUpdateInfo = null;
async function silentCheckUpdate() {
  try {
    const r = await api("/api/update/check");
    _latestUpdateInfo = r;
    const btn = document.getElementById("updateBtn");
    if (btn && r && r.ok && r.has_update) {
      btn.classList.add("has-update");
      btn.textContent = `✨ Có v${r.latest_version}`;
      btn.title = `Có bản mới v${r.latest_version} (~${r.total_kb || 100} KB) — bấm để cập nhật trong 3 giây!`;
    }
  } catch (e) {}
}
function openUpdateModal() {
  const m = document.getElementById("updateModal");
  if (m) m.classList.remove("hidden");
  refreshUpdateStatus();
}
function closeUpdateModal() {
  const m = document.getElementById("updateModal");
  if (m) m.classList.add("hidden");
}
async function refreshUpdateStatus() {
  const sum = document.getElementById("updSummary");
  const notes = document.getElementById("updNotes");
  const st = document.getElementById("updStatus");
  const applyBtn = document.getElementById("updApplyBtn");
  const forceBtn = document.getElementById("updForceBtn");
  if (sum) sum.innerHTML = "⏳ Đang kiểm tra bản mới trên máy chủ...";
  if (notes) notes.classList.add("hidden");
  if (st) st.textContent = "";
  if (applyBtn) applyBtn.style.display = "none";
  if (forceBtn) forceBtn.style.display = "none";
  try {
    const r = await api("/api/update/check");
    _latestUpdateInfo = r;
    if (!r.ok) {
      if (sum) sum.innerHTML = `<span style="color:#fca5a5;">⚠ ${escapeHtml(r.error || "Không kiểm tra được cập nhật")}</span>`;
      return;
    }
    if (r.notes && notes) {
      notes.textContent = r.notes;
      notes.classList.remove("hidden");
    }
    const btn = document.getElementById("updateBtn");
    if (r.has_update) {
      if (btn) { btn.classList.add("has-update"); btn.textContent = `✨ Có v${r.latest_version}`; }
      if (sum) sum.innerHTML = `✨ Có bản mới: <b style="color:#6ee7b7;">v${escapeHtml(r.current_version)} → v${escapeHtml(r.latest_version)}</b> <span style="color:#94a3b8;">(${r.file_count} file • chỉ ~${r.total_kb} KB)</span><br><span style="font-size:12px;color:#94a3b8;">Giữ nguyên 100% đăng nhập Telegram, ChatGPT, mẫu Prompt & cài đặt.</span>`;
      if (applyBtn) { applyBtn.style.display = "inline-flex"; applyBtn.disabled = false; applyBtn.textContent = `🚀 Cập nhật lên v${r.latest_version} (3 giây)`; }
    } else {
      if (btn) { btn.classList.remove("has-update"); btn.textContent = "🔄 Cập nhật"; }
      if (sum) sum.innerHTML = `✅ Bạn đang dùng bản mới nhất <b style="color:#6ee7b7;">v${escapeHtml(r.current_version)}</b>!`;
      if (forceBtn) { forceBtn.style.display = "inline-flex"; forceBtn.disabled = false; }
    }
  } catch (e) {
    if (sum) sum.innerHTML = `<span style="color:#fca5a5;">⚠ ${escapeHtml(e.message)}</span>`;
  }
}
async function runOneClickUpdate(force) {
  const st = document.getElementById("updStatus");
  const applyBtn = document.getElementById("updApplyBtn");
  const forceBtn = document.getElementById("updForceBtn");
  const recheckBtn = document.getElementById("updRecheckBtn");
  if (applyBtn) applyBtn.disabled = true;
  if (forceBtn) forceBtn.disabled = true;
  if (recheckBtn) recheckBtn.disabled = true;
  if (st) st.innerHTML = `<span style="color:#5eead4;">⏳ Đang tải bản cập nhật (~100 KB) & kiểm tra toàn vẹn file...</span>`;
  try {
    const r = await api("/api/update/apply", { force: !!force });
    if (r.restarting) {
      if (st) st.innerHTML = `<span style="color:#6ee7b7;">✅ Đã cập nhật lên <b>v${escapeHtml(r.new_version || "")}</b>! Đang tự khởi động lại app (chờ 3 giây)...</span>`;
      setTimeout(async () => {
        for (let i = 0; i < 40; i++) {
          try {
            const resp = await fetch(`/api/env?t=${Date.now()}`, { cache: "no-store" });
            if (resp.ok) {
              window.location.reload();
              return;
            }
          } catch (e) {}
          await new Promise(res => setTimeout(res, 550));
        }
        if (st) st.innerHTML = `<span style="color:#fcd34d;">⚠ Đã cập nhật xong! Nếu trang chưa tự tải lại, hãy bấm F5.</span>`;
      }, 1700);
      return;
    }
    if (st) st.innerHTML = `<span style="color:#6ee7b7;">✅ ${escapeHtml(r.message || "Hoàn tất!")}</span>`;
    if (recheckBtn) recheckBtn.disabled = false;
  } catch (e) {
    if (st) st.innerHTML = `<span style="color:#fca5a5;">✕ ${escapeHtml(e.message)}</span>`;
    if (applyBtn) applyBtn.disabled = false;
    if (forceBtn) forceBtn.disabled = false;
    if (recheckBtn) recheckBtn.disabled = false;
  }
}

updateChimeBtnUi();
applyMiniMode(localStorage.getItem("ghepclip_compact_mode") === "1");
loadSavedMusic();
loadCgptPromptLocal();
loadTelePromptLocal();
checkEnv();
pollStatus();
if (typeof pollCgptStatus === "function") pollCgptStatus();
if (typeof pollTeleStatus === "function") pollTeleStatus();
setTimeout(() => silentCheckUpdate(), 2500);
</script>
</body>
</html>
"""


class GhepClipHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send_json(self, payload: Dict[str, Any], status: int = HTTPStatus.OK) -> None:
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.end_headers()
        self.wfile.write(raw)

    def do_OPTIONS(self) -> None:
        self.send_response(HTTPStatus.NO_CONTENT)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.end_headers()

    def _read_json(self) -> Dict[str, Any]:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        return json.loads(self.rfile.read(length).decode("utf-8"))

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/":
            raw = HTML_PAGE.encode("utf-8")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
            return

        if parsed.path == "/api/alert_voice":
            if DEFAULT_ALERT_VOICE_FILE.is_file():
                raw = DEFAULT_ALERT_VOICE_FILE.read_bytes()
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "audio/mpeg")
                self.send_header("Content-Length", str(len(raw)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(raw)
                return
            self.send_error(HTTPStatus.NOT_FOUND)
            return

        if parsed.path == "/api/env":
            ffmpeg_path = find_binary("ffmpeg")
            gpu_label = ""
            if ffmpeg_path:
                gpu = detect_windows_gpu_encoder(ffmpeg_path)
                if gpu:
                    gpu_label = gpu[1]
            tele_def = Path.home() / "Desktop" / "tool grok"
            try:
                tele_def.mkdir(parents=True, exist_ok=True)
            except Exception:
                pass
            free_gb = -1.0
            try:
                import shutil as _sh
                free_gb = round(_sh.disk_usage(str(Path.home())).free / (1024 ** 3), 1)
            except Exception:
                pass
            self._send_json(
                {
                    "version": APP_VERSION,
                    "ffmpeg": bool(ffmpeg_path),
                    "ffprobe": bool(find_binary("ffprobe")),
                    "gpu": gpu_label,
                    "default_music": str(DEFAULT_MUSIC_FILE) if DEFAULT_MUSIC_FILE.is_file() else "",
                    "default_tele_out": str(tele_def),
                    "free_disk_gb": free_gb,
                }
            )
            return

        if parsed.path == "/api/update/check":
            self._send_json(check_for_update(APP_VERSION, "win"))
            return

        if parsed.path == "/api/status":
            self._send_json(JOB_MANAGER.snapshot())
            return

        if parsed.path == "/api/thumb":
            qs = urllib.parse.parse_qs(parsed.query)
            video_path = (qs.get("path") or [""])[0]
            thumb_file = generate_thumbnail(video_path, height=340) if video_path else None
            if thumb_file and os.path.isfile(thumb_file):
                raw = Path(thumb_file).read_bytes()
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "image/jpeg")
                self.send_header("Content-Length", str(len(raw)))
                self.send_header("Cache-Control", "no-store, no-cache, must-revalidate")
                self.end_headers()
                self.wfile.write(raw)
                return
            self.send_response(HTTPStatus.NOT_FOUND)
            self.end_headers()
            return

        if parsed.path == "/api/media":
            qs = urllib.parse.parse_qs(parsed.query)
            raw_path = (qs.get("path") or [""])[0]
            self._serve_media_file(raw_path)
            return

        if parsed.path == "/api/image":
            qs = urllib.parse.parse_qs(parsed.query)
            raw_path = (qs.get("path") or [""])[0]
            self._serve_image_file(raw_path)
            return

        if parsed.path == "/api/cgpt/status":
            qs = urllib.parse.parse_qs(parsed.query)
            eng = str((qs.get("engine") or ["chatgpt"])[0]).strip().lower()
            q = FLOW_QUEUE if eng == "flow" else CGPT_QUEUE
            snap = q.snapshot()
            snap["engine"] = "flow" if eng == "flow" else "chatgpt"
            snap["extension_connected"] = CGPT_QUEUE.is_extension_connected()
            snap["flow_connected"] = FLOW_QUEUE.is_flow_connected()
            snap["chatgpt_running"] = bool(CGPT_QUEUE._running)
            snap["flow_running"] = bool(FLOW_QUEUE._running)
            c_tot = len(CGPT_QUEUE._items)
            c_done = sum(1 for x in CGPT_QUEUE._items if x["status"] in ("done", "skipped", "error"))
            f_tot = len(FLOW_QUEUE._items)
            f_done = sum(1 for x in FLOW_QUEUE._items if x["status"] in ("done", "skipped", "error"))
            snap["chatgpt_progress"] = f"{c_done}/{c_tot}" if c_tot else ""
            snap["flow_progress"] = f"{f_done}/{f_tot}" if f_tot else ""
            self._send_json(snap)
            return

        if parsed.path == "/api/tele_web/status":
            self._send_json(TELE_PW.snapshot())
            return

        self._send_json({"error": "Not found"}, HTTPStatus.NOT_FOUND)

    def _serve_image_file(self, raw_path: str) -> None:
        if not raw_path:
            self.send_response(HTTPStatus.BAD_REQUEST)
            self.end_headers()
            return
        try:
            p = Path(raw_path).expanduser().resolve()
        except Exception:
            self.send_response(HTTPStatus.BAD_REQUEST)
            self.end_headers()
            return
        img_mimes = {".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".png": "image/png", ".webp": "image/webp"}
        ext = p.suffix.lower()
        if ext not in img_mimes or not p.is_file():
            self.send_response(HTTPStatus.NOT_FOUND)
            self.end_headers()
            return
        raw = p.read_bytes()
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", img_mimes[ext])
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(raw)

    def _serve_media_file(self, raw_path: str) -> None:
        if not raw_path:
            self.send_response(HTTPStatus.BAD_REQUEST)
            self.end_headers()
            return
        try:
            p = Path(raw_path).expanduser().resolve()
        except Exception:
            self.send_response(HTTPStatus.BAD_REQUEST)
            self.end_headers()
            return
        mime_map = {
            ".mp4": "video/mp4",
            ".m4v": "video/mp4",
            ".mov": "video/quicktime",
            ".mkv": "video/x-matroska",
            ".mp3": "audio/mpeg",
            ".m4a": "audio/mp4",
            ".aac": "audio/aac",
            ".wav": "audio/wav",
            ".flac": "audio/flac",
            ".ogg": "audio/ogg",
        }
        ext = p.suffix.lower()
        if ext not in mime_map or not p.is_file():
            self.send_response(HTTPStatus.NOT_FOUND)
            self.end_headers()
            return
        file_size = p.stat().st_size
        start, end, status = 0, file_size - 1, HTTPStatus.OK
        range_hdr = self.headers.get("Range")
        if range_hdr and range_hdr.startswith("bytes="):
            try:
                spec = range_hdr[6:].split(",")[0].strip()
                r_start, r_end = spec.split("-", 1)
                if r_start:
                    start = int(r_start)
                    end = int(r_end) if r_end else file_size - 1
                elif r_end:
                    start = max(0, file_size - int(r_end))
                    end = file_size - 1
                if start >= file_size or start > end:
                    self.send_response(HTTPStatus.REQUESTED_RANGE_NOT_SATISFIABLE)
                    self.send_header("Content-Range", f"bytes */{file_size}")
                    self.end_headers()
                    return
                end = min(end, file_size - 1)
                status = HTTPStatus.PARTIAL_CONTENT
            except Exception:
                start, end, status = 0, file_size - 1, HTTPStatus.OK
        length = max(0, end - start + 1)
        self.send_response(status)
        self.send_header("Content-Type", mime_map[ext])
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Content-Length", str(length))
        if status == HTTPStatus.PARTIAL_CONTENT:
            self.send_header("Content-Range", f"bytes {start}-{end}/{file_size}")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            with p.open("rb") as fh:
                fh.seek(start)
                remaining = length
                while remaining > 0:
                    chunk = fh.read(min(262144, remaining))
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    remaining -= len(chunk)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_POST(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        try:
            body = self._read_json()

            if parsed.path == "/api/picker/start":
                ep = str(body.get("endpoint") or "")
                pr = str(body.get("prompt") or "")
                self._send_json({"job_id": _start_async_picker(ep, pr)})
                return

            if parsed.path == "/api/picker/poll":
                self._send_json(_poll_async_picker(str(body.get("job_id") or "")))
                return

            if parsed.path == "/api/pick_folder":
                path = pick_folder(str(body.get("prompt") or "Chọn thư mục"))
                self._send_json({"path": path or ""})
                return

            if parsed.path == "/api/pick_file":
                path = pick_file(str(body.get("prompt") or "Chọn file video"))
                self._send_json({"path": path or ""})
                return

            if parsed.path == "/api/pick_videos":
                self._send_json({"paths": pick_videos(str(body.get("prompt") or "Chọn 1 hoặc nhiều clip cần ghép"))})
                return

            if parsed.path == "/api/stage_clips":
                self._send_json(stage_selected_clips(list(body.get("paths") or []), bool(body.get("append", False))))
                return

            if parsed.path == "/api/job_clear":
                with JOB_MANAGER._lock:
                    if JOB_MANAGER.state.get("running"):
                        raise ValueError("Đang ghép dở — hãy bấm Dừng hoặc chờ xong rồi mới Xoá tất cả.")
                    JOB_MANAGER.state.update({
                        "done": False, "cancelled": False, "output_dir": "", "started_at": 0.0, "finished_at": 0.0,
                        "total": 0, "completed": 0, "succeeded": 0, "failed": 0, "skipped": 0,
                        "current_index": -1, "current_id": "", "current_progress": 0.0, "current_stage": "",
                        "overall_progress": 0.0, "items": [], "logs": [],
                    })
                if bool(body.get("clear_staged")):
                    clear_staged_clips()
                self._send_json({"ok": True})
                return

            if parsed.path == "/api/pick_audio":
                path = pick_audio(str(body.get("prompt") or "Chọn file nhạc nền"))
                self._send_json({"path": path or ""})
                return

            if parsed.path == "/api/scan":
                folder = str(body.get("folder") or "").strip()
                output_dir = body.get("output_dir")
                sort_by = str(body.get("sort_by") or "time")
                group_by = str(body.get("group_by") or "name")
                threshold = float(body.get("similarity_threshold", 0.68))
                expected_clips = int(body.get("expected_clips", 3))
                focus_zone = str(body.get("focus_zone") or "full")
                food_keywords = str(body.get("food_keywords") or "")
                self._send_json(
                    scan_folder(
                        folder,
                        str(output_dir) if output_dir else None,
                        sort_by=sort_by,
                        group_by=group_by,
                        similarity_threshold=threshold,
                        expected_clips=expected_clips,
                        focus_zone=focus_zone,
                        food_keywords=food_keywords,
                    )
                )
                return

            if parsed.path == "/api/start":
                JOB_MANAGER.start_batch(
                    items=list(body.get("items") or []),
                    output_dir=str(body.get("output_dir") or ""),
                    mode=str(body.get("mode") or "auto"),
                    low_priority=bool(body.get("low_priority", True)),
                    skip_existing=bool(body.get("skip_existing", True)),
                    music_path=str(body.get("music_path") or "").strip(),
                    music_volume=float(body.get("music_volume", 0.05)),
                    speed=float(body.get("speed", 1.0)),
                    mute_original=bool(body.get("mute_original", False)),
                    best_hook_first=False,
                    trim_tail=bool(body.get("trim_tail", False)),
                )
                self._send_json({"ok": True})
                return

            if parsed.path == "/api/cancel":
                JOB_MANAGER.cancel()
                self._send_json({"ok": True})
                return

            if parsed.path == "/api/cgpt/pick_images":
                self._send_json({"paths": pick_images(str(body.get("prompt") or "Chọn nhiều ảnh sản phẩm"))})
                return

            if parsed.path == "/api/cgpt/scan_images":
                self._send_json({"images": scan_image_folder(str(body.get("folder") or "").strip())})
                return

            if parsed.path == "/api/cgpt/open_ext_folder":
                if CGPT_EXT_DIR.is_dir():
                    open_in_explorer(str(CGPT_EXT_DIR))
                self._send_json({"ok": True, "path": str(CGPT_EXT_DIR)})
                return

            if parsed.path == "/api/alert_speak":
                self._send_json({"ok": False, "use_browser_tts": True})
                return

            if parsed.path == "/api/alert_error_speak":
                reason = str(body.get("reason") or "").strip()[:200]
                force = bool(body.get("force", False))
                spoken = play_error_alert_os(reason, force=force)
                self._send_json({"ok": False, "use_browser_tts": True, "spoken": spoken})
                return

            _img_q = FLOW_QUEUE if (
                str(body.get("engine") or "").strip().lower() == "flow"
                or str(body.get("worker_id") or "").startswith("flow_")
                or "flow.google.com" in str(body.get("url") or "").lower()
            ) else CGPT_QUEUE

            if parsed.path == "/api/cgpt/start":
                snap = _img_q.start(
                    images=list(body.get("images") or []),
                    prompt=str(body.get("prompt") or ""),
                    output_dir=str(body.get("output_dir") or ""),
                    delay_sec=int(body.get("delay_sec", 10)),
                    new_chat_every=int(body.get("new_chat_every", 8)),
                    skip_existing=bool(body.get("skip_existing", False)),
                    auto_retry_end=bool(body.get("auto_retry_end", True)),
                    engine=str(body.get("engine") or "chatgpt"),
                )
                self._send_json(snap)
                return

            if parsed.path == "/api/cgpt/heartbeat":
                self._send_json(
                    _img_q.heartbeat(
                        str(body.get("url") or ""),
                        worker_id=str(body.get("worker_id") or ""),
                        visible=bool(body.get("visible", True)),
                        engine=str(body.get("engine") or "chatgpt"),
                    )
                )
                return

            if parsed.path == "/api/cgpt/takeover":
                self._send_json(_img_q.takeover_worker(worker_id=str(body.get("worker_id") or "")))
                return

            if parsed.path == "/api/cgpt/release":
                self._send_json(_img_q.release_worker(worker_id=str(body.get("worker_id") or "")))
                return

            if parsed.path == "/api/cgpt/claim":
                self._send_json(
                    _img_q.claim_next(
                        worker_id=str(body.get("worker_id") or ""),
                        visible=bool(body.get("visible", True)),
                        engine=str(body.get("engine") or "chatgpt"),
                    )
                )
                return

            if parsed.path == "/api/cgpt/stage":
                self._send_json(_img_q.update_stage(str(body.get("task_id") or ""), str(body.get("message") or "")))
                return

            if parsed.path == "/api/cgpt/claim_download":
                res = _img_q.claim_downloaded_image(
                    task_id=str(body.get("task_id") or ""),
                    since_ts=float(body.get("since_ts") or 0.0),
                )
                self._send_json(res)
                return

            if parsed.path == "/api/cgpt/submit":
                res = _img_q.submit_result(
                    task_id=str(body.get("task_id") or ""),
                    data_b64=str(body.get("data_b64") or ""),
                    mime=str(body.get("mime") or "image/png"),
                    diag=str(body.get("diag") or ""),
                )
                self._send_json(res)
                return

            if parsed.path == "/api/cgpt/error":
                res = _img_q.report_error(
                    task_id=str(body.get("task_id") or ""),
                    error_msg=str(body.get("error") or "Lỗi không xác định"),
                    pause_queue=bool(body.get("pause_queue", False)),
                    worker_id=str(body.get("worker_id") or ""),
                )
                self._send_json(res)
                return

            if parsed.path == "/api/cgpt/recover":
                self._send_json(_img_q.recover_stuck(worker_id=str(body.get("worker_id") or "")))
                return

            if parsed.path == "/api/cgpt/update_prompt":
                self._send_json(_img_q.update_prompt(str(body.get("prompt") or "")))
                return

            if parsed.path == "/api/cgpt/pause":
                self._send_json(_img_q.pause(str(body.get("reason") or "Người dùng tạm dừng")))
                return

            if parsed.path == "/api/cgpt/resume":
                self._send_json(_img_q.resume())
                return

            if parsed.path == "/api/cgpt/resume_pending":
                self._send_json(_img_q.resume_pending())
                return

            if parsed.path == "/api/cgpt/skip":
                self._send_json(_img_q.skip_current())
                return

            if parsed.path == "/api/cgpt/retry_failed":
                self._send_json(_img_q.retry_failed())
                return

            if parsed.path == "/api/cgpt/retry_single":
                self._send_json(_img_q.retry_single(task_id=str(body.get("task_id") or ""), new_prompt=str(body.get("prompt") or "")))
                return

            if parsed.path == "/api/cgpt/delete_item":
                self._send_json(_img_q.delete_item(task_id=str(body.get("task_id") or "")))
                return

            if parsed.path == "/api/cgpt/update_item_prompt":
                self._send_json(_img_q.update_item_prompt(task_id=str(body.get("task_id") or ""), prompt=str(body.get("prompt") or "")))
                return

            if parsed.path == "/api/cgpt/clear_done":
                self._send_json(_img_q.clear_done())
                return

            if parsed.path == "/api/cgpt/clear":
                self._send_json(_img_q.clear_session())
                return

            if parsed.path == "/api/cgpt/trash_sources":
                self._send_json(_img_q.trash_completed_sources())
                return

            if parsed.path == "/api/tele_web/open_browser":
                self._send_json(TELE_PW.open_browser(headless=bool(body.get("headless", False)), force_relaunch=bool(body.get("force_relaunch", False))))
                return

            if parsed.path == "/api/tele_web/set_bot":
                self._send_json(TELE_PW.set_bot(bot_profile=str(body.get("bot_profile") or "grok_studio"), custom_bot_username=str(body.get("custom_bot_username") or "")))
                return

            if parsed.path == "/api/tele_web/start":
                self._send_json(TELE_PW.start(images=list(body.get("images") or []), prompt=str(body.get("prompt") or ""), output_dir=str(body.get("output_dir") or ""), delay_sec=int(body.get("delay_sec", 4)), timeout_sec=int(body.get("timeout_sec", 300)), skip_existing=bool(body.get("skip_existing", False)), auto_retry_end=bool(body.get("auto_retry_end", True)), aspect_ratio=str(body.get("aspect_ratio") or "9:16"), duration=str(body.get("duration") or "10s"), quality=str(body.get("quality") or "1080p"), bot_profile=str(body.get("bot_profile") or "grok_studio"), custom_bot_username=str(body.get("custom_bot_username") or ""), headless=bool(body.get("headless", False))))
                return

            if parsed.path == "/api/tele_web/heartbeat":
                self._send_json(TELE_WEB.heartbeat(tab_url=str(body.get("url") or ""), chat_title=str(body.get("chat_title") or ""), has_chat=body.get("has_chat") if "has_chat" in body else None))
                return

            if parsed.path == "/api/tele_web/claim":
                self._send_json(TELE_WEB.claim_next())
                return

            if parsed.path == "/api/tele_web/stage":
                self._send_json(TELE_WEB.update_stage(str(body.get("task_id") or ""), str(body.get("message") or "")))
                return

            if parsed.path == "/api/tele_web/submit":
                self._send_json(TELE_WEB.submit_result(str(body.get("task_id") or ""), str(body.get("data_b64") or "")))
                return

            if parsed.path == "/api/tele_web/claim_download":
                self._send_json(TELE_WEB.claim_downloaded_file(str(body.get("task_id") or ""), float(body.get("since_ts") or 0.0)))
                return

            if parsed.path == "/api/tele_web/error":
                self._send_json(TELE_WEB.report_error(task_id=str(body.get("task_id") or ""), error_msg=str(body.get("error") or "Lỗi không xác định"), pause_queue=bool(body.get("pause_queue", False))))
                return

            if parsed.path == "/api/tele_web/recover":
                self._send_json(TELE_WEB.recover_stuck())
                return

            if parsed.path == "/api/tele_web/update_prompt":
                self._send_json(TELE_PW.update_prompt(str(body.get("prompt") or "")))
                return

            if parsed.path == "/api/tele_web/update_settings":
                self._send_json(
                    TELE_PW.update_settings(
                        aspect_ratio=body.get("aspect_ratio"),
                        duration=body.get("duration"),
                        quality=body.get("quality"),
                    )
                )
                return

            if parsed.path == "/api/tele_web/pause":
                self._send_json(TELE_PW.pause(str(body.get("reason") or "Người dùng tạm dừng")))
                return

            if parsed.path == "/api/tele_web/resume":
                self._send_json(TELE_PW.resume())
                return

            if parsed.path == "/api/tele_web/skip":
                self._send_json(TELE_PW.skip_current())
                return

            if parsed.path == "/api/tele_web/cancel":
                self._send_json(TELE_PW.cancel())
                return

            if parsed.path == "/api/tele_web/retry_failed":
                self._send_json(TELE_PW.retry_failed())
                return

            if parsed.path == "/api/tele_web/resume_pending":
                self._send_json(
                    TELE_PW.resume_pending(
                        aspect_ratio=body.get("aspect_ratio"),
                        duration=body.get("duration"),
                        quality=body.get("quality"),
                    )
                )
                return

            if parsed.path == "/api/tele_web/retry_single":
                self._send_json(TELE_PW.retry_single(task_id=str(body.get("task_id") or ""), new_prompt=str(body.get("prompt") or "")))
                return

            if parsed.path == "/api/tele_web/delete_item":
                self._send_json(TELE_PW.delete_item(task_id=str(body.get("task_id") or "")))
                return

            if parsed.path == "/api/tele_web/update_item_prompt":
                self._send_json(TELE_PW.update_item_prompt(task_id=str(body.get("task_id") or ""), new_prompt=str(body.get("prompt") or "")))
                return

            if parsed.path == "/api/tele_web/clear_done":
                self._send_json(TELE_PW.clear_done())
                return

            if parsed.path == "/api/tele_web/clear":
                self._send_json(TELE_PW.clear_session())
                return

            if parsed.path == "/api/tele_web/trash_sources":
                self._send_json(TELE_PW.trash_completed_sources())
                return

            if parsed.path == "/api/cgpt/cancel":
                self._send_json(_img_q.cancel())
                return

            if parsed.path == "/api/open_folder":
                path = str(body.get("path") or "").strip()
                if path:
                    open_in_explorer(path)
                self._send_json({"ok": True})
                return

            if parsed.path == "/api/worker_window/open":
                self._send_json(open_worker_window(str(body.get("service") or "chatgpt"), hidden=bool(body.get("hidden", True))))
                return

            if parsed.path == "/api/worker_window/visibility":
                self._send_json(set_worker_window_hidden(str(body.get("service") or "chatgpt"), hidden=bool(body.get("hidden", True))))
                return

            if parsed.path == "/api/update/apply":
                if JOB_MANAGER.snapshot().get("running"):
                    raise RuntimeError("Đang ghép video FFmpeg — hãy đợi vài giây cho xong rồi bấm Cập nhật!")
                res = apply_update(APP_DIR, APP_VERSION, "win", force=bool(body.get("force", False)))
                if res.get("updated"):
                    CGPT_QUEUE.prepare_for_restart()
                    FLOW_QUEUE.prepare_for_restart()
                    TELE_PW.prepare_for_restart()
                    res["restarting"] = True
                    schedule_self_restart(APP_DIR, STATE_FILE, SERVER_REF, [TELE_PW.shutdown])
                self._send_json(res)
                return

            if parsed.path == "/api/shutdown":
                self._send_json({"ok": True})
                threading.Thread(target=TELE_PW.shutdown, daemon=True).start()
                if SERVER_REF:
                    threading.Thread(target=SERVER_REF[0].shutdown, daemon=True).start()
                return

            self._send_json({"error": "Not found"}, HTTPStatus.NOT_FOUND)
        except Exception as exc:
            self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)


class ReuseThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True


def find_free_port(preferred: int = DEFAULT_PORT) -> int:
    for attempt in range(8):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                s.bind(("127.0.0.1", preferred))
                return preferred
            except OSError:
                if attempt < 7:
                    time.sleep(0.15)
    for port in range(preferred + 1, preferred + 30):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                s.bind(("127.0.0.1", port))
                return port
            except OSError:
                continue
    return 0


def check_existing_server() -> Optional[int]:
    if not STATE_FILE.is_file():
        return None
    try:
        info = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        port = int(info.get("port", 0))
        if port > 0:
            with socket.create_connection(("127.0.0.1", port), timeout=0.4):
                return port
    except Exception:
        pass
    return None


def _has_pywebview() -> bool:
    try:
        import webview  # type: ignore  # noqa: F401
        return True
    except Exception:
        return False


def open_app_window(url: str) -> None:
    """Open GhepClip in a clean chromeless desktop app window (Edge/Chrome --app mode), or fallback to default browser."""
    if IS_WINDOWS:
        pf = os.environ.get("ProgramFiles", r"C:\Program Files")
        pf86 = os.environ.get("ProgramFiles(x86)", r"C:\Program Files (x86)")
        lad = os.environ.get("LOCALAPPDATA", "")
        candidates = [
            os.path.join(pf, r"Google\Chrome\Application\chrome.exe"),
            os.path.join(pf86, r"Google\Chrome\Application\chrome.exe"),
            os.path.join(lad, r"Google\Chrome\Application\chrome.exe"),
            os.path.join(pf86, r"Microsoft\Edge\Application\msedge.exe"),
            os.path.join(pf, r"Microsoft\Edge\Application\msedge.exe"),
        ]
        for exe in candidates:
            if exe and os.path.isfile(exe):
                try:
                    subprocess.Popen(
                        [exe, f"--app={url}", "--start-maximized"],
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                    )
                    return
                except Exception:
                    pass
    webbrowser.open(url)


def main() -> int:
    no_open = "--no-open" in sys.argv
    existing_port = check_existing_server()
    if existing_port:
        url = f"http://127.0.0.1:{existing_port}"
        if not no_open:
            open_app_window(url)
        return 0

    use_native_ui = (not no_open) and _has_pywebview() and os.environ.get("GHEPCLIP_FORCE_CHROME") != "1"

    port = find_free_port(DEFAULT_PORT)
    server = ReuseThreadingHTTPServer(("127.0.0.1", port), GhepClipHandler)
    SERVER_REF.append(server)
    actual_port = server.server_address[1]
    url = f"http://127.0.0.1:{actual_port}"

    try:
        STATE_FILE.write_text(json.dumps({"pid": os.getpid(), "port": actual_port, "native": use_native_ui}), encoding="utf-8")
    except OSError:
        pass

    def _cleanup(*_args: Any) -> None:
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _cleanup)
    signal.signal(signal.SIGINT, _cleanup)

    if not no_open and not use_native_ui:
        threading.Timer(0.35, lambda: open_app_window(url)).start()

    sleep_stop = threading.Event()
    def _sleep_guard_loop() -> None:
        was_active = False
        try:
            while not sleep_stop.wait(3.0):
                try:
                    j_run = bool(JOB_MANAGER.snapshot().get("running"))
                    c_st = CGPT_QUEUE.status()
                    c_run = bool(c_st.get("running") and not c_st.get("paused"))
                    t_st = TELE_WEB_QUEUE.status()
                    t_run = bool(t_st.get("running") and not t_st.get("paused"))
                    any_active = j_run or c_run or t_run
                except Exception:
                    any_active = False
                if any_active != was_active and sys.platform == "win32":
                    try:
                        import ctypes
                        # ES_CONTINUOUS (0x80000000) | ES_SYSTEM_REQUIRED (0x00000001)
                        flags = 0x80000001 if any_active else 0x80000000
                        ctypes.windll.kernel32.SetThreadExecutionState(flags)
                    except Exception:
                        pass
                    was_active = any_active
        finally:
            if was_active and sys.platform == "win32":
                try:
                    import ctypes
                    ctypes.windll.kernel32.SetThreadExecutionState(0x80000000)
                except Exception:
                    pass

    threading.Thread(target=_sleep_guard_loop, name="ghepclip-sleep-guard", daemon=True).start()

    try:
        if use_native_ui:
            os.environ["GHEPCLIP_NATIVE_WINDOW"] = "1"
            threading.Thread(target=server.serve_forever, name="ghepclip-http", daemon=True).start()
            import webview  # type: ignore

            storage_dir = str(Path.home() / ".ghepclip_webview_data")
            os.makedirs(storage_dir, exist_ok=True)
            webview.create_window(
                "GhepClip Studio — Ghép Clip & AI",
                url,
                width=1400,
                height=880,
                min_size=(1020, 660),
                background_color="#0b101b",
                text_select=True,
            )
            webview.start(private_mode=False, storage_path=storage_dir)
            server.shutdown()
        else:
            server.serve_forever()
    finally:
        sleep_stop.set()
        try:
            TELE_WEB_QUEUE.shutdown()
        except Exception:
            pass
        server.server_close()
        try:
            if STATE_FILE.is_file():
                info = json.loads(STATE_FILE.read_text(encoding="utf-8"))
                if info.get("pid") == os.getpid():
                    STATE_FILE.unlink()
        except Exception:
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
