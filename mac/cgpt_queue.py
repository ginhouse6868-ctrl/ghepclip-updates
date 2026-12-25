#!/usr/bin/env python3
"""
ChatGPT Plus Batch Image Queue Manager for GhepClip (Mac & Windows).
Works together with the local Chrome Extension (GhepClip-ChatGPT-Extension)
running inside the user's own logged-in chatgpt.com tab — $0 API cost.
"""

from __future__ import annotations

import base64
import hashlib
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png", ".webp", ".bmp", ".heic", ".avif"}


def _natural_key(name: str) -> List[Any]:
    return [int(p) if p.isdigit() else p.lower() for p in re.split(r"(\d+)", name)]


def scan_image_folder(folder_path: str) -> List[Dict[str, str]]:
    folder = Path(folder_path).expanduser().resolve()
    if not folder.is_dir():
        raise FileNotFoundError(f"Không tìm thấy thư mục ảnh: {folder}")
    items: List[Path] = []
    for entry in folder.iterdir():
        if not entry.is_file() or entry.name.startswith("."):
            continue
        if entry.suffix.lower() not in IMAGE_EXTENSIONS:
            continue
        items.append(entry)
    items.sort(key=lambda p: _natural_key(p.name))
    return [{"path": str(p), "name": p.name, "stem": p.stem} for p in items]


class ChatGPTImageQueue:
    def __init__(self, notify_fn: Optional[Callable[[str, str], None]] = None) -> None:
        self._lock = threading.Lock()
        self._notify_fn = notify_fn
        self._last_ext_ping: float = 0.0
        self._ext_url: str = ""
        self._last_flow_ping: float = 0.0
        self._flow_url: str = ""
        self._reset_state()

    def _reset_state(self) -> None:
        self._running = False
        self._paused = False
        self._done = False
        self._cancelled = False
        self._pause_reason = ""
        self._prompt = ""
        self._output_dir = ""
        self._delay_sec = 10
        self._new_chat_every = 8
        self._auto_retry_end = True
        self._started_at = 0.0
        self._finished_at = 0.0
        self._current_idx = -1
        self._items: List[Dict[str, Any]] = []
        self._logs: List[str] = []
        self._saved_hashes: Dict[str, str] = {}
        self._force_new_chat_next = False
        self._active_worker_id = ""
        self._active_worker_seen = 0.0
        self._active_worker_visible = True
        self._consec_errors = 0
        self._engine = "chatgpt"

    def _log(self, msg: str) -> None:
        ts = time.strftime("%H:%M:%S")
        self._logs.append(f"[{ts}] {msg}")
        if len(self._logs) > 250:
            self._logs = self._logs[-250:]

    def heartbeat(self, tab_url: str = "", worker_id: str = "", visible: bool = True, engine: str = "chatgpt") -> Dict[str, Any]:
        with self._lock:
            now = time.time()
            eng = "flow" if str(engine or "").strip().lower() == "flow" or "flow.google.com" in str(tab_url or "").lower() else "chatgpt"
            if eng == "flow":
                self._last_flow_ping = now
                if tab_url:
                    self._flow_url = tab_url
            else:
                self._last_ext_ping = now
                if tab_url:
                    self._ext_url = tab_url
            wid = str(worker_id or "").strip()
            if wid and wid == self._active_worker_id:
                self._active_worker_seen = now
                self._active_worker_visible = bool(visible)
            return self._snapshot_locked()

    def is_extension_connected(self) -> bool:
        return (time.time() - self._last_ext_ping) <= 12.0

    def is_flow_connected(self) -> bool:
        return (time.time() - self._last_flow_ping) <= 12.0

    def start(
        self,
        images: List[Dict[str, str]],
        prompt: str,
        output_dir: str,
        delay_sec: int = 10,
        new_chat_every: int = 8,
        skip_existing: bool = True,
        auto_retry_end: bool = True,
        engine: str = "chatgpt",
    ) -> Dict[str, Any]:
        clean_prompt = (prompt or "").strip()
        if not images:
            raise ValueError("Hãy chọn ít nhất 1 ảnh sản phẩm.")
        if not clean_prompt and not any(str(im.get("prompt") or "").strip() for im in images):
            raise ValueError("Hãy nhập Prompt trước khi bắt đầu.")
        out_dir = Path(output_dir).expanduser().resolve()
        out_dir.mkdir(parents=True, exist_ok=True)

        with self._lock:
            self._reset_state()
            self._running = True
            self._engine = "flow" if str(engine or "").strip().lower() == "flow" else "chatgpt"
            self._prompt = clean_prompt
            self._output_dir = str(out_dir)
            self._delay_sec = max(3, min(120, int(delay_sec or 10)))
            self._new_chat_every = max(0, min(50, int(new_chat_every if new_chat_every is not None else 8)))
            self._auto_retry_end = bool(auto_retry_end)
            self._started_at = time.time()

            def _is_ugly_machine_stem(stem: str) -> bool:
                s = (stem or "").strip()
                if len(s) < 20:
                    return False
                if any(ord(ch) > 127 for ch in s):
                    return False
                if " " not in s and len(s) >= 24 and s.count("_") >= 2 and sum(ch.isdigit() for ch in s) >= 10:
                    return True
                tokens = [t for t in re.split(r"[\s_\-.]+", s) if t]
                for tok in tokens:
                    if re.fullmatch(r"[0-9a-fA-F]+", tok) and (len(tok) >= 6 or tok.isdigit()):
                        continue
                    if re.fullmatch(r"[zg]\d{6,}", tok, re.IGNORECASE):
                        continue
                    if tok.lower() in ("n", "o", "s", "img", "image", "photo", "fb", "zalo", "tt"):
                        continue
                    if re.search(r"[a-zA-Z]{3,}", tok):
                        return False
                return True

            used: Dict[str, int] = {}
            used_paths: set = set()
            short_seq = 1
            for idx, img in enumerate(images):
                src_path = str(img.get("path") or "").strip()
                if not src_path or not os.path.isfile(src_path):
                    continue
                item_prompt = str(img.get("prompt") or "").strip() or clean_prompt
                p = Path(src_path)
                raw_base = re.sub(r'[\\/:*?"<>|]+', "_", p.stem).strip() or f"anh_{idx + 1:02d}"
                if _is_ugly_machine_stem(raw_base):
                    while True:
                        cand_stem = f"anh_{short_seq:02d}"
                        cand_path = out_dir / f"{cand_stem}.png"
                        cand_key = str(cand_path).lower()
                        short_seq += 1
                        if skip_existing or (cand_key not in used_paths and not (cand_path.is_file() and cand_path.stat().st_size > 1024)):
                            base = cand_stem
                            break
                else:
                    base = raw_base
                kl = base.lower()
                if skip_existing:
                    if kl in used:
                        used[kl] += 1
                        out_stem = f"{base}_{used[kl]}"
                    else:
                        used[kl] = 1
                        out_stem = base
                    out_name = f"{out_stem}.png"
                    out_path = out_dir / out_name
                else:
                    seq = max(1, used.get(kl, 0) + 1)
                    while True:
                        cand_stem = base if seq == 1 else f"{base}_{seq}"
                        cand_name = f"{cand_stem}.png"
                        cand_path = out_dir / cand_name
                        cand_key = str(cand_path).lower()
                        if cand_key not in used_paths and not (cand_path.is_file() and cand_path.stat().st_size > 1024):
                            out_name = cand_name
                            out_path = cand_path
                            used[kl] = seq
                            used_paths.add(cand_key)
                            break
                        seq += 1
                already = skip_existing and out_path.is_file() and out_path.stat().st_size > 1024
                self._items.append(
                    {
                        "task_id": f"cgpt_{int(self._started_at * 1000)}_{idx}",
                        "index": idx,
                        "image_path": str(p),
                        "image_name": p.name,
                        "prompt": item_prompt,
                        "batch_no": int(img.get("batch_no") or 0),
                        "output_name": out_name,
                        "output_path": str(out_path),
                        "status": "skipped" if already else "pending",
                        "message": "Đã tạo sẵn (bỏ qua)" if already else "Đang chờ...",
                        "started_at": 0.0,
                        "elapsed_sec": 0.0,
                        "retries": 0,
                        "force_new_chat": False,
                    }
                )

            if not self._items:
                self._running = False
                raise ValueError("Không tìm thấy file ảnh hợp lệ nào.")

            if all(it["status"] == "skipped" for it in self._items):
                self._running = False
                self._done = True
                self._finished_at = time.time()
                self._log("Tất cả ảnh đã được tạo sẵn trong thư mục lưu!")
            else:
                eng_label = "Google Flow" if self._engine == "flow" else "ChatGPT Plus"
                extra = "" if self._engine == "flow" else f", chat mới sau mỗi {self._new_chat_every or 'không đổi'} ảnh"
                self._log(
                    f"Bắt đầu hàng đợi {eng_label}: {len(self._items)} ảnh "
                    f"(giãn cách {self._delay_sec}s{extra})."
                )
            return self._snapshot_locked()

    def takeover_worker(self, worker_id: str = "") -> Dict[str, Any]:
        """Explicitly switch active ChatGPT generation to another Chrome profile/account smoothly."""
        with self._lock:
            now = time.time()
            wid = str(worker_id or "").strip()
            if not wid:
                return self._snapshot_locked()
            prev = self._active_worker_id
            self._active_worker_id = wid
            self._active_worker_seen = now
            self._active_worker_visible = True
            self._force_new_chat_next = True
            self._consec_errors = 0
            released = 0
            if prev and prev != wid:
                for it in self._items:
                    if it["status"] == "running":
                        it["status"] = "pending"
                        it["force_new_chat"] = True
                        it["message"] = "🔄 Đang chuyển sang tài khoản ChatGPT mới..."
                        released += 1
            self._log(
                f"⚡ Đã chuyển quyền tạo ảnh sang cửa sổ/tài khoản ChatGPT mới"
                + (f" (tự chạy tiếp {released} ảnh đang dở)!" if released else "!")
            )
            return self._snapshot_locked()

    def release_worker(self, worker_id: str = "") -> Dict[str, Any]:
        """Called when a Chrome tab closes so a 2nd Chrome account takes over immediately without waiting."""
        with self._lock:
            wid = str(worker_id or "").strip()
            if wid and wid == self._active_worker_id:
                self._active_worker_id = ""
                self._active_worker_seen = 0.0
                self._force_new_chat_next = True
                for it in self._items:
                    if it["status"] == "running":
                        it["status"] = "pending"
                        it["force_new_chat"] = True
                        it["message"] = "🔄 Tab cũ đã đóng — chờ tab/tài khoản khác nhận tiếp..."
            return {"ok": True}

    def claim_next(self, worker_id: str = "", visible: bool = True, engine: str = "chatgpt") -> Dict[str, Any]:
        with self._lock:
            now = time.time()
            eng = "flow" if str(engine or "").strip().lower() == "flow" else "chatgpt"
            if eng == "flow":
                self._last_flow_ping = now
            else:
                self._last_ext_ping = now
            if not self._running or self._paused or self._cancelled or eng != self._engine:
                return {"action": "idle", "paused": self._paused, "pause_reason": self._pause_reason}

            wid = str(worker_id or "").strip()
            has_running = any(it["status"] == "running" for it in self._items)
            if wid:
                if self._active_worker_id and self._active_worker_id != wid:
                    age = now - self._active_worker_seen
                    # Smooth 2-Chrome account switch:
                    # - If old Chrome closed/stopped pinging >= 12s -> take over & rescue any orphaned running item!
                    # - If idle (no item running) & old Chrome is hidden while new Chrome is visible >= 6s -> hand off!
                    can_takeover = (age >= 12.0) or (not has_running and bool(visible) and not self._active_worker_visible and age >= 6.0)
                    if not can_takeover:
                        return {"action": "standby", "owner": self._active_worker_id}
                    self._active_worker_id = wid
                    self._active_worker_seen = now
                    self._active_worker_visible = bool(visible)
                    self._force_new_chat_next = True
                    if has_running:
                        for it in self._items:
                            if it["status"] == "running":
                                it["status"] = "pending"
                                it["force_new_chat"] = True
                                it["message"] = "🔄 Đổi tài khoản ChatGPT — chạy lại ảnh đang dở..."
                        self._log("🔄 Tài khoản/cửa sổ ChatGPT trước đã đóng → tự chuyển sang cửa sổ hiện tại và chạy tiếp ngay!")
                else:
                    self._active_worker_id = wid
                    self._active_worker_seen = now
                    self._active_worker_visible = bool(visible)

            # If a task is already marked running on the SAME active worker, wait
            for it in self._items:
                if it["status"] == "running":
                    return {"action": "busy", "task_id": it["task_id"]}

            next_item = None
            done_or_err_cnt = 0
            for it in self._items:
                if it["status"] in ("done", "error"):
                    done_or_err_cnt += 1
                elif it["status"] == "pending" and next_item is None:
                    next_item = it

            if next_item is None:
                if self._maybe_trigger_end_retry_locked():
                    next_item = next((it for it in self._items if it["status"] == "pending"), None)
            if next_item is None:
                self._running = False
                self._done = True
                self._finished_at = time.time()
                self._current_idx = -1
                ok_cnt = sum(1 for x in self._items if x["status"] == "done")
                skip_cnt = sum(1 for x in self._items if x["status"] == "skipped")
                err_cnt = sum(1 for x in self._items if x["status"] == "error")
                summary = f"Đã tạo xong {ok_cnt} ảnh"
                if skip_cnt:
                    summary += f", bỏ qua {skip_cnt}"
                if err_cnt:
                    summary += f", {err_cnt} lỗi"
                self._log(f"✓ Hoàn tất hàng đợi ChatGPT! {summary}.")
                if self._notify_fn:
                    try:
                        self._notify_fn("GhepClip ChatGPT đã xong!", summary)
                    except Exception:
                        pass
                return {"action": "finished", "summary": summary}

            next_item["status"] = "running"
            next_item["started_at"] = time.time()
            is_retry = int(next_item.get("retries", 0)) > 0
            next_item["message"] = (
                f"↻ Đang tự thử lại trên chat mới (lần {next_item['retries']}/1)..."
                if is_retry
                else "Đang gửi ảnh & tạo trên ChatGPT..."
            )
            self._current_idx = next_item["index"]

            forced_new = bool(next_item.get("force_new_chat")) or bool(self._force_new_chat_next)
            next_item["force_new_chat"] = False
            self._force_new_chat_next = False
            need_new_chat = forced_new or bool(
                self._new_chat_every > 0 and done_or_err_cnt > 0 and (done_or_err_cnt % self._new_chat_every == 0)
            )
            self._log(
                f"[{next_item['index'] + 1}/{len(self._items)}] "
                + ("↻ Thử lại ảnh: " if is_retry else "Gửi ảnh: ")
                + f"{next_item['image_name']}"
                + (" (tự mở đoạn chat mới)" if need_new_chat else "")
            )
            return {
                "action": "run",
                "task_id": next_item["task_id"],
                "index": next_item["index"],
                "total": len(self._items),
                "image_path": next_item["image_path"],
                "image_name": next_item["image_name"],
                "output_name": next_item["output_name"],
                "prompt": str(next_item.get("prompt") or "").strip() or self._prompt,
                "delay_sec": self._delay_sec,
                "need_new_chat": need_new_chat,
            }

    def update_stage(self, task_id: str, message: str) -> Dict[str, Any]:
        with self._lock:
            self._last_ext_ping = time.time()
            for it in self._items:
                if it["task_id"] == task_id and it["status"] == "running":
                    it["message"] = message
                    break
            return {"ok": True}

    def submit_result(self, task_id: str, data_b64: str, mime: str = "image/png") -> Dict[str, Any]:
        if not data_b64:
            raise ValueError("Không nhận được dữ liệu ảnh từ ChatGPT.")
        if "," in data_b64[:80]:
            header, data_b64 = data_b64.split(",", 1)
            if "webp" in header.lower():
                mime = "image/webp"
            elif "jpeg" in header.lower() or "jpg" in header.lower():
                mime = "image/jpeg"
        raw = base64.b64decode(data_b64)
        if len(raw) < 1024:
            raise ValueError("Ảnh trả về quá nhỏ hoặc bị lỗi.")

        with self._lock:
            self._last_ext_ping = time.time()
            target = None
            for it in self._items:
                if it["task_id"] == task_id:
                    target = it
                    break
            if target is None:
                raise ValueError("Không tìm thấy tác vụ tương ứng.")
            if target["status"] == "done":
                return {"ok": True, "already_done": True, "output_path": str(target["output_path"]), "output_name": target["output_name"]}

            img_sha = hashlib.sha256(raw).hexdigest()
            prev_owner = self._saved_hashes.get(img_sha)
            if prev_owner and prev_owner != target["output_name"]:
                # Duplicate output detected (stale/shifted turn from ChatGPT) -> reject & force fresh chat!
                target["status"] = "error"
                target["force_new_chat"] = True
                self._force_new_chat_next = True
                target["message"] = f"Phát hiện ảnh trùng {prev_owner} — tự mở chat mới vẽ lại cuối lượt!"
                self._log(f"⚠ Chặn lưu nhầm {target['output_name']} (trùng dữ liệu với {prev_owner}) — sẽ vẽ lại ở chat mới!")
                return {"ok": False, "error": f"Ảnh trùng {prev_owner}, đã chặn lưu nhầm để vẽ lại ở chat mới."}

            out_path = Path(target["output_path"])
            ext = ".png"
            if "webp" in mime.lower() or raw[:4] == b"RIFF":
                ext = ".webp"
            elif "jpeg" in mime.lower() or "jpg" in mime.lower() or raw[:2] == b"\xff\xd8":
                ext = ".jpg"
            if out_path.suffix.lower() != ext:
                out_path = out_path.with_suffix(ext)
                target["output_path"] = str(out_path)
                target["output_name"] = out_path.name

            out_path.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = out_path.parent / f".tmp_{out_path.name}"
            tmp_path.write_bytes(raw)
            os.replace(tmp_path, out_path)
            self._saved_hashes[img_sha] = out_path.name

            elapsed = round(max(0.1, time.time() - (target["started_at"] or time.time())), 1)
            size_kb = round(len(raw) / 1024.0, 1)
            target["status"] = "done"
            self._consec_errors = 0
            target["elapsed_sec"] = elapsed
            target["message"] = f"Xong ({size_kb} KB • {elapsed}s)"
            self._log(f"✓ Đã lưu {out_path.name} ({size_kb} KB • {elapsed}s)")

            # Check if all items are finished now (or trigger end-of-batch auto-retry pass!)
            if not any(x["status"] in ("pending", "running") for x in self._items):
                if not self._maybe_trigger_end_retry_locked():
                    self._running = False
                    self._done = True
                    self._finished_at = time.time()
                    self._current_idx = -1
                    ok_cnt = sum(1 for x in self._items if x["status"] == "done")
                    err_cnt = sum(1 for x in self._items if x["status"] == "error")
                    summary = f"Hoàn tất tạo {ok_cnt}/{len(self._items)} ảnh ChatGPT" + (f" ({err_cnt} lỗi)" if err_cnt else "")
                    self._log(f"✓ {summary}!")
                    if self._notify_fn:
                        try:
                            self._notify_fn("GhepClip ChatGPT đã xong!", summary)
                        except Exception:
                            pass

            return {"ok": True, "output_path": str(out_path), "output_name": out_path.name}

    def _maybe_trigger_end_retry_locked(self) -> bool:
        """After Round 1 finishes all items, automatically requeue failed items ONCE on a fresh chat!"""
        if not self._auto_retry_end or self._cancelled:
            return False
        retryable = [it for it in self._items if it["status"] == "error" and int(it.get("retries", 0)) < 1]
        if not retryable:
            return False
        for it in retryable:
            it["retries"] = int(it.get("retries", 0)) + 1
            it["force_new_chat"] = True
            it["status"] = "pending"
            it["started_at"] = 0.0
            it["message"] = "↻ Tự tạo lại lượt 2 (chat mới)..."
        self._log(f"↻ Đã chạy hết lượt 1! Tự động tạo lại {len(retryable)} ảnh bị lỗi (tự mở đoạn chat mới)...")
        return True

    def report_error(self, task_id: str, error_msg: str, pause_queue: bool = False, worker_id: str = "") -> Dict[str, Any]:
        with self._lock:
            self._last_ext_ping = time.time()
            wid = str(worker_id or "").strip()
            if wid and self._active_worker_id and self._active_worker_id != wid:
                return self._snapshot_locked()
            for it in self._items:
                if it["task_id"] == task_id:
                    if pause_queue:
                        it["status"] = "pending"
                        it["message"] = f"Tạm dừng: {error_msg}"
                    else:
                        it["status"] = "error"
                        will_retry_end = self._auto_retry_end and not self._cancelled and int(it.get("retries", 0)) < 1
                        it["message"] = (
                            f"Lỗi ({error_msg}) • Sẽ tự tạo lại cuối lượt"
                            if will_retry_end
                            else f"Lỗi: {error_msg}"
                        )
                    break
            if pause_queue:
                self._paused = True
                self._pause_reason = error_msg
                self._log(f"⏸ Tạm dừng tự động: {error_msg}")
                if self._notify_fn:
                    try:
                        self._notify_fn("⚠️ GhepClip ChatGPT gặp lỗi — Đã dừng!", error_msg)
                    except Exception:
                        pass
            else:
                self._force_new_chat_next = True
                self._consec_errors = int(getattr(self, "_consec_errors", 0)) + 1
                self._log(f"✗ Tấm lỗi: {error_msg} (tấm kế sẽ tự mở chat mới để không bao giờ lệch mẫu!)")
                if self._consec_errors >= 3 and any(x["status"] == "pending" for x in self._items):
                    self._paused = True
                    self._pause_reason = "3 tấm liên tiếp bị lỗi — nick ChatGPT này có thể đã hết lượt tạm thời. Hãy bấm ⚡ trên Chrome nick 2 rồi bấm Tiếp tục!"
                    self._log(f"⏸ Tự tạm dừng: {self._pause_reason}")
                    if self._notify_fn:
                        try:
                            self._notify_fn("⚠️ GhepClip ChatGPT tạm dừng!", self._pause_reason)
                        except Exception:
                            pass
                if not any(x["status"] in ("pending", "running") for x in self._items):
                    if not self._maybe_trigger_end_retry_locked():
                        self._running = False
                        self._done = True
                        self._finished_at = time.time()
                        self._current_idx = -1
                        ok_cnt = sum(1 for x in self._items if x["status"] == "done")
                        err_cnt = sum(1 for x in self._items if x["status"] == "error")
                        summary = f"Hoàn tất {ok_cnt}/{len(self._items)} ảnh ChatGPT ({err_cnt} lỗi)"
                        self._log(f"✓ {summary} — bấm '↻ Chạy lại ảnh lỗi' nếu muốn thử tiếp.")
                        if self._notify_fn:
                            try:
                                self._notify_fn("GhepClip ChatGPT đã xong!", summary)
                            except Exception:
                                pass
            return self._snapshot_locked()

    def retry_single(self, task_id: str, new_prompt: str = "") -> Dict[str, Any]:
        with self._lock:
            target = next((it for it in self._items if it["task_id"] == task_id), None)
            if target is None:
                raise ValueError("Không tìm thấy dòng ảnh cần chạy lại.")
            if new_prompt.strip():
                target["prompt"] = new_prompt.strip()
            target["status"] = "pending"
            target["retries"] = 1
            target["force_new_chat"] = True
            target["started_at"] = 0.0
            target["message"] = "↻ Đang chờ tạo lại..."
            self._running = True
            self._paused = False
            self._pause_reason = ""
            self._consec_errors = 0
            self._done = False
            self._cancelled = False
            self._finished_at = 0.0
            self._log(f"↻ Chạy lại riêng tấm #{target['index'] + 1}: {target['image_name']}...")
            return self._snapshot_locked()

    def delete_item(self, task_id: str) -> Dict[str, Any]:
        with self._lock:
            target = next((it for it in self._items if it["task_id"] == task_id), None)
            if target is None:
                return self._snapshot_locked()
            self._items = [it for it in self._items if it["task_id"] != task_id]
            for idx, it in enumerate(self._items):
                it["index"] = idx
            if not self._items:
                self._running = False
                self._done = False
                self._paused = False
            self._log(f"🗑 Đã xoá bỏ tấm: {target['image_name']}")
            return self._snapshot_locked()

    def retry_failed(self) -> Dict[str, Any]:
        with self._lock:
            failed_items = [it for it in self._items if it["status"] == "error"]
            if not failed_items:
                return self._snapshot_locked()
            for it in failed_items:
                it["status"] = "pending"
                it["retries"] = 1
                it["force_new_chat"] = True
                it["started_at"] = 0.0
                it["message"] = "↻ Đang chờ chạy lại (chat mới)..."
            self._running = True
            self._paused = False
            self._pause_reason = ""
            self._consec_errors = 0
            self._done = False
            self._cancelled = False
            self._finished_at = 0.0
            self._log(f"↻ Đang chạy lại {len(failed_items)} tấm ảnh bị lỗi (tự mở đoạn chat mới)...")
            return self._snapshot_locked()

    def update_prompt(self, prompt: str) -> Dict[str, Any]:
        clean = (prompt or "").strip()
        if not clean:
            raise ValueError("Prompt không được để trống.")
        with self._lock:
            self._prompt = clean
            for it in self._items:
                if it["status"] in ("pending", "error"):
                    it["prompt"] = clean
            self._log("✎ Đã cập nhật Prompt mới (áp dụng ngay cho các ảnh chưa chạy).")
            return self._snapshot_locked()

    def recover_stuck(self, worker_id: str = "") -> Dict[str, Any]:
        with self._lock:
            now = time.time()
            self._last_ext_ping = now
            wid = str(worker_id or "").strip()
            if wid and self._active_worker_id and self._active_worker_id != wid and (now - self._active_worker_seen) < 12.0:
                return self._snapshot_locked()
            if self._running:
                for it in self._items:
                    if it["status"] == "running":
                        it["status"] = "pending"
                        it["message"] = "Tự động nối lại sau khi tải lại trang..."
            return self._snapshot_locked()

    def pause(self, reason: str = "Người dùng tạm dừng") -> Dict[str, Any]:
        with self._lock:
            if self._running:
                self._paused = True
                self._pause_reason = reason
                self._log(f"⏸ {reason}")
            return self._snapshot_locked()

    def resume(self) -> Dict[str, Any]:
        with self._lock:
            if self._running:
                self._paused = False
                self._pause_reason = ""
                # Reset any stuck running item back to pending so extension picks it cleanly
                for it in self._items:
                    if it["status"] == "running":
                        it["status"] = "pending"
                        it["message"] = "Đang chờ tiếp tục..."
                self._log("▶ Tiếp tục chạy hàng đợi ChatGPT...")
            return self._snapshot_locked()

    def skip_current(self) -> Dict[str, Any]:
        with self._lock:
            for it in self._items:
                if it["status"] == "running":
                    it["status"] = "skipped"
                    it["message"] = "Đã bỏ qua"
                    self._log(f"⏭ Bỏ qua: {it['image_name']}")
                    break
            return self._snapshot_locked()

    def cancel(self) -> Dict[str, Any]:
        with self._lock:
            if self._running:
                self._running = False
                self._paused = False
                self._cancelled = True
                self._finished_at = time.time()
                for it in self._items:
                    if it["status"] in ("pending", "running"):
                        it["status"] = "cancelled"
                        it["message"] = "Đã dừng"
                self._log("⏹ Đã dừng hàng đợi tạo ảnh ChatGPT.")
            return self._snapshot_locked()

    def update_item_prompt(self, task_id: str, prompt: str) -> Dict[str, Any]:
        clean = (prompt or "").strip()
        with self._lock:
            for it in self._items:
                if it["task_id"] == task_id:
                    it["prompt"] = clean
                    break
            return {"ok": True}

    def clear_done(self) -> Dict[str, Any]:
        """Remove completed/skipped rows from the visible queue when not running (never deletes files)."""
        with self._lock:
            if self._running:
                raise RuntimeError("Đang chạy tạo ảnh — hãy đợi xong hoặc bấm Dừng trước.")
            self._items = [it for it in self._items if it["status"] not in ("done", "skipped")]
            for i, it in enumerate(self._items):
                it["index"] = i
            if not self._items:
                self._reset_state()
            return self._snapshot_locked()

    def clear_session(self) -> Dict[str, Any]:
        """Clear completed queue history from UI without touching any files on disk."""
        with self._lock:
            if self._running:
                raise RuntimeError("Đang chạy tạo ảnh — hãy bấm Dừng trước khi dọn danh sách.")
            self._reset_state()
            return self._snapshot_locked()

    def trash_completed_sources(self) -> Dict[str, Any]:
        """Safely move ONLY completed source input images to OS Trash / Recycle Bin (never deletes outputs)."""
        with self._lock:
            if self._running:
                raise RuntimeError("Đang chạy tạo ảnh — hãy đợi xong hoặc bấm Dừng trước khi xoá ảnh cũ.")
            targets: List[str] = []
            seen: set[str] = set()
            for it in self._items:
                if it["status"] in ("done", "skipped"):
                    p = str(it.get("image_path") or "").strip()
                    out_p = str(it.get("output_path") or "").strip()
                    if p and p != out_p and p not in seen and os.path.isfile(p):
                        seen.add(p)
                        targets.append(p)

        trashed = 0
        failed = 0
        is_win = os.name == "nt" or sys.platform == "win32"
        if is_win and targets:
            # Batch-send all files to Windows Recycle Bin in one fast PowerShell call
            escaped = ",".join("'" + t.replace("'", "''") + "'" for t in targets)
            ps = (
                "Add-Type -AssemblyName Microsoft.VisualBasic; "
                f"$files = @({escaped}); "
                "foreach ($f in $files) { "
                "if (Test-Path -LiteralPath $f) { "
                "[Microsoft.VisualBasic.FileIO.FileSystem]::DeleteFile($f, 'OnlyErrorDialogs', 'SendToRecycleBin') "
                "} }"
            )
            try:
                cf = getattr(subprocess, "CREATE_NO_WINDOW", 0)
                subprocess.run(
                    ["powershell", "-NoProfile", "-Command", ps],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    creationflags=cf,
                    timeout=30,
                    check=False,
                )
            except Exception:
                pass
            for t in targets:
                if not os.path.exists(t):
                    trashed += 1
                else:
                    failed += 1
        elif targets:
            # macOS: move safely to ~/.Trash (collision-safe, zero permission popups, 100% recoverable!)
            trash_dir = Path.home() / ".Trash"
            trash_dir.mkdir(parents=True, exist_ok=True)
            for t in targets:
                try:
                    src = Path(t)
                    dst = trash_dir / src.name
                    if dst.exists():
                        stem, suf = src.stem, src.suffix
                        idx = 1
                        while (trash_dir / f"{stem}_{idx}{suf}").exists():
                            idx += 1
                        dst = trash_dir / f"{stem}_{idx}{suf}"
                    shutil.move(str(src), str(dst))
                    trashed += 1
                except Exception:
                    failed += 1

        with self._lock:
            self._reset_state()
            snap = self._snapshot_locked()
        return {"ok": True, "trashed": trashed, "failed": failed, "snapshot": snap}

    def _snapshot_locked(self) -> Dict[str, Any]:
        total = len(self._items)
        done = sum(1 for x in self._items if x["status"] == "done")
        skipped = sum(1 for x in self._items if x["status"] == "skipped")
        failed = sum(1 for x in self._items if x["status"] == "error")
        completed = done + skipped + failed
        pct = round((completed / total) * 100.0, 1) if total > 0 else 0.0
        elapsed = 0.0
        if self._started_at > 0:
            end_t = self._finished_at if self._finished_at > 0 else time.time()
            elapsed = round(max(0.0, end_t - self._started_at), 1)
        return {
            "engine": self._engine,
            "extension_connected": self.is_extension_connected(),
            "extension_url": self._ext_url,
            "flow_connected": self.is_flow_connected(),
            "flow_url": self._flow_url,
            "running": self._running,
            "paused": self._paused,
            "pause_reason": self._pause_reason,
            "done": self._done,
            "cancelled": self._cancelled,
            "output_dir": self._output_dir,
            "delay_sec": self._delay_sec,
            "new_chat_every": self._new_chat_every,
            "auto_retry_end": self._auto_retry_end,
            "total": total,
            "completed": completed,
            "succeeded": done,
            "skipped": skipped,
            "failed": failed,
            "overall_progress": pct,
            "elapsed_sec": elapsed,
            "items": [dict(x) for x in self._items],
            "logs": list(self._logs),
        }

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return self._snapshot_locked()

def _sync_bundled_extension_v154() -> None:
    try:
        candidates = [
            Path(__file__).resolve().parent / "GhepClip-ChatGPT-Extension",
            Path.home() / "Desktop" / "GhepClip-ChatGPT-Extension",
            Path.home() / "Downloads" / "GhepClip-ChatGPT-Extension",
        ]
        import base64 as _b64
        c_bytes = _b64.b64decode("Ly8gR2hlcENsaXAgQ2hhdEdQVCBQbHVzIEhlbHBlciDigJQgQ29udGVudCBTY3JpcHQgKHYxLjEpCi8vIFJ1bnMgT05MWSBpbnNpZGUgdGhlIHVzZXIncyBvd24gbG9nZ2VkLWluIGh0dHBzOi8vY2hhdGdwdC5jb20gdGFiLgovLyBCdWxsZXRwcm9vZiBnZW5lcmF0ZWQtaW1hZ2UgZGV0ZWN0aW9uICsgaW5kZXBlbmRlbnQga2VlcGFsaXZlIGhlYXJ0YmVhdCArIGZldGNoIHRpbWVvdXRzLgoKKGZ1bmN0aW9uICgpIHsKICBpZiAod2luZG93Ll9fZ2hlcGNsaXBDZ3B0SW5pdCkgcmV0dXJuOwogIHdpbmRvdy5fX2doZXBjbGlwQ2dwdEluaXQgPSB0cnVlOwoKICBsZXQgYnVzeSA9IGZhbHNlOwogIGxldCBjb25uZWN0ZWQgPSBmYWxzZTsKICBsZXQgbG9jYWxQYXVzZWQgPSBmYWxzZTsKICBsZXQgcGlsbEVsID0gbnVsbDsKICBsZXQgcGlsbFRleHRFbCA9IG51bGw7CiAgbGV0IHBpbGxCdG5FbCA9IG51bGw7CgogIGZ1bmN0aW9uIHNsZWVwKG1zKSB7CiAgICAvLyBVc2UgYmFja2dyb3VuZCBTZXJ2aWNlIFdvcmtlciB0aW1lciB3aGVuIHRhYi93aW5kb3cgaXMgaGlkZGVuIHNvIENocm9tZSBORVZFUiB0aHJvdHRsZXMgc2V0VGltZW91dCB0byA2MHMhCiAgICBpZiAoZG9jdW1lbnQuaGlkZGVuICYmIG1zID49IDEwMCAmJiBtcyA8PSAyNTAwMCkgewogICAgICByZXR1cm4gYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX1NMRUVQIiwgbXMgfSkudGhlbigoKSA9PiB1bmRlZmluZWQpOwogICAgfQogICAgcmV0dXJuIG5ldyBQcm9taXNlKChyZXNvbHZlKSA9PiBzZXRUaW1lb3V0KHJlc29sdmUsIG1zKSk7CiAgfQoKICBmdW5jdGlvbiBiZ1NlbmQocGF5bG9hZCkgewogICAgcmV0dXJuIG5ldyBQcm9taXNlKChyZXNvbHZlKSA9PiB7CiAgICAgIGxldCBzZXR0bGVkID0gZmFsc2U7CiAgICAgIGNvbnN0IHRpZCA9IHNldFRpbWVvdXQoKCkgPT4gewogICAgICAgIGlmICghc2V0dGxlZCkgewogICAgICAgICAgc2V0dGxlZCA9IHRydWU7CiAgICAgICAgICByZXNvbHZlKHsgb2s6IGZhbHNlLCBlcnJvcjogIkV4dGVuc2lvbiBtZXNzYWdlIHRpbWVvdXQiIH0pOwogICAgICAgIH0KICAgICAgfSwgMjgwMDApOwogICAgICB0cnkgewogICAgICAgIGNocm9tZS5ydW50aW1lLnNlbmRNZXNzYWdlKHBheWxvYWQsIChyZXNwKSA9PiB7CiAgICAgICAgICBpZiAoc2V0dGxlZCkgcmV0dXJuOwogICAgICAgICAgc2V0dGxlZCA9IHRydWU7CiAgICAgICAgICBjbGVhclRpbWVvdXQodGlkKTsKICAgICAgICAgIGlmIChjaHJvbWUucnVudGltZS5sYXN0RXJyb3IpIHsKICAgICAgICAgICAgcmVzb2x2ZSh7IG9rOiBmYWxzZSwgZXJyb3I6IGNocm9tZS5ydW50aW1lLmxhc3RFcnJvci5tZXNzYWdlIH0pOwogICAgICAgICAgfSBlbHNlIHsKICAgICAgICAgICAgcmVzb2x2ZShyZXNwIHx8IHsgb2s6IGZhbHNlLCBlcnJvcjogIkVtcHR5IHJlc3BvbnNlIiB9KTsKICAgICAgICAgIH0KICAgICAgICB9KTsKICAgICAgfSBjYXRjaCAoZSkgewogICAgICAgIGlmICghc2V0dGxlZCkgewogICAgICAgICAgc2V0dGxlZCA9IHRydWU7CiAgICAgICAgICBjbGVhclRpbWVvdXQodGlkKTsKICAgICAgICAgIHJlc29sdmUoeyBvazogZmFsc2UsIGVycm9yOiBTdHJpbmcoZSkgfSk7CiAgICAgICAgfQogICAgICB9CiAgICB9KTsKICB9CgogIGZ1bmN0aW9uIGVuc3VyZVBpbGwoKSB7CiAgICBpZiAocGlsbEVsICYmIGRvY3VtZW50LmJvZHkgJiYgZG9jdW1lbnQuYm9keS5jb250YWlucyhwaWxsRWwpKSByZXR1cm47CiAgICBpZiAoIWRvY3VtZW50LmJvZHkpIHJldHVybjsKICAgIHBpbGxFbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoImRpdiIpOwogICAgcGlsbEVsLmlkID0gImdoZXBjbGlwLWNncHQtcGlsbCI7CiAgICBPYmplY3QuYXNzaWduKHBpbGxFbC5zdHlsZSwgewogICAgICBwb3NpdGlvbjogImZpeGVkIiwKICAgICAgcmlnaHQ6ICIxOHB4IiwKICAgICAgYm90dG9tOiAiODRweCIsCiAgICAgIHpJbmRleDogIjk5OTk5OSIsCiAgICAgIGRpc3BsYXk6ICJmbGV4IiwKICAgICAgYWxpZ25JdGVtczogImNlbnRlciIsCiAgICAgIGdhcDogIjlweCIsCiAgICAgIHBhZGRpbmc6ICI4cHggMTNweCIsCiAgICAgIGJvcmRlclJhZGl1czogIjk5OXB4IiwKICAgICAgYmFja2dyb3VuZDogInJnYmEoMTgsIDI0LCAxNywgMC45NCkiLAogICAgICBib3JkZXI6ICIxLjVweCBzb2xpZCByZ2JhKDE5NSwgMjM1LCAxNTEsIDAuNTUpIiwKICAgICAgY29sb3I6ICIjZjFmNWVlIiwKICAgICAgZm9udEZhbWlseTogIi1hcHBsZS1zeXN0ZW0sIEJsaW5rTWFjU3lzdGVtRm9udCwgc2Fucy1zZXJpZiIsCiAgICAgIGZvbnRTaXplOiAiMTJweCIsCiAgICAgIGZvbnRXZWlnaHQ6ICI2MDAiLAogICAgICBib3hTaGFkb3c6ICIwIDEwcHggMzBweCByZ2JhKDAsMCwwLDAuNDUpIiwKICAgICAgYmFja2Ryb3BGaWx0ZXI6ICJibHVyKDEwcHgpIiwKICAgIH0pOwogICAgcGlsbFRleHRFbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoInNwYW4iKTsKICAgIHBpbGxUZXh0RWwudGV4dENvbnRlbnQgPSAi8J+MvyBHaGVwQ2xpcCB2MS41LjA6IMSQYW5nIGvhur90IG7hu5FpLi4uIjsKICAgIHBpbGxCdG5FbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoImJ1dHRvbiIpOwogICAgcGlsbEJ0bkVsLnRleHRDb250ZW50ID0gIuKPuCI7CiAgICBwaWxsQnRuRWwudGl0bGUgPSAiVOG6oW0gZOG7q25nIC8gVGnhur9wIHThu6VjIjsKICAgIE9iamVjdC5hc3NpZ24ocGlsbEJ0bkVsLnN0eWxlLCB7CiAgICAgIGJvcmRlcjogIjFweCBzb2xpZCByZ2JhKDE5NSwyMzUsMTUxLDAuMzUpIiwKICAgICAgYmFja2dyb3VuZDogInJnYmEoMTk1LDIzNSwxNTEsMC4xNCkiLAogICAgICBjb2xvcjogIiNjM2ViOTciLAogICAgICBib3JkZXJSYWRpdXM6ICI5OTlweCIsCiAgICAgIHBhZGRpbmc6ICIycHggOHB4IiwKICAgICAgY3Vyc29yOiAicG9pbnRlciIsCiAgICAgIGZvbnRTaXplOiAiMTFweCIsCiAgICAgIGZvbnRXZWlnaHQ6ICI3MDAiLAogICAgfSk7CiAgICBwaWxsQnRuRWwuYWRkRXZlbnRMaXN0ZW5lcigiY2xpY2siLCBhc3luYyAoKSA9PiB7CiAgICAgIGlmIChwaWxsQnRuRWwudGV4dENvbnRlbnQgPT09ICLimqEiKSB7CiAgICAgICAgc2V0UGlsbCgi4pqhIMSQYW5nIGNodXnhu4NuIHNhbmcgbmljayBDaGF0R1BUIG7DoHkuLi4iLCAi4o+4Iik7CiAgICAgICAgbG9jYWxQYXVzZWQgPSBmYWxzZTsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC90YWtlb3ZlciIsIGJvZHk6IHsgd29ya2VyX2lkOiBXT1JLRVJfSUQgfSB9KTsKICAgICAgICByZXR1cm47CiAgICAgIH0KICAgICAgbG9jYWxQYXVzZWQgPSAhbG9jYWxQYXVzZWQ7CiAgICAgIGlmIChsb2NhbFBhdXNlZCkgewogICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3BhdXNlIiwgYm9keTogeyByZWFzb246ICJU4bqhbSBk4burbmcgdOG7qyB0YWIgQ2hhdEdQVCIgfSB9KTsKICAgICAgICBzZXRQaWxsKCLij7ggR2hlcENsaXA6IMSQw6MgdOG6oW0gZOG7q25nIiwgIuKWtiIpOwogICAgICB9IGVsc2UgewogICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3Jlc3VtZSIsIGJvZHk6IHt9IH0pOwogICAgICAgIHNldFBpbGwoIvCfjL8gR2hlcENsaXA6IMSQw6MgdGnhur9wIHThu6VjLi4uIiwgIuKPuCIpOwogICAgICB9CiAgICB9KTsKICAgIHBpbGxFbC5hcHBlbmRDaGlsZChwaWxsVGV4dEVsKTsKICAgIHBpbGxFbC5hcHBlbmRDaGlsZChwaWxsQnRuRWwpOwogICAgZG9jdW1lbnQuYm9keS5hcHBlbmRDaGlsZChwaWxsRWwpOwogIH0KCiAgZnVuY3Rpb24gc2V0UGlsbCh0ZXh0LCBidG5UZXh0KSB7CiAgICBlbnN1cmVQaWxsKCk7CiAgICBpZiAocGlsbFRleHRFbCkgcGlsbFRleHRFbC50ZXh0Q29udGVudCA9IHRleHQ7CiAgICBpZiAoYnRuVGV4dCAmJiBwaWxsQnRuRWwpIHBpbGxCdG5FbC50ZXh0Q29udGVudCA9IGJ0blRleHQ7CiAgfQoKICBmdW5jdGlvbiBiYXNlNjRUb0Jsb2IoYjY0LCBtaW1lKSB7CiAgICBjb25zdCBiaW4gPSBhdG9iKGI2NCk7CiAgICBjb25zdCBhcnIgPSBuZXcgVWludDhBcnJheShiaW4ubGVuZ3RoKTsKICAgIGZvciAobGV0IGkgPSAwOyBpIDwgYmluLmxlbmd0aDsgaSsrKSBhcnJbaV0gPSBiaW4uY2hhckNvZGVBdChpKTsKICAgIHJldHVybiBuZXcgQmxvYihbYXJyXSwgeyB0eXBlOiBtaW1lIH0pOwogIH0KCiAgZnVuY3Rpb24gYmxvYlRvQmFzZTY0KGJsb2IpIHsKICAgIHJldHVybiBuZXcgUHJvbWlzZSgocmVzb2x2ZSwgcmVqZWN0KSA9PiB7CiAgICAgIGNvbnN0IHJlYWRlciA9IG5ldyBGaWxlUmVhZGVyKCk7CiAgICAgIHJlYWRlci5vbmxvYWRlbmQgPSAoKSA9PiByZXNvbHZlKFN0cmluZyhyZWFkZXIucmVzdWx0IHx8ICIiKSk7CiAgICAgIHJlYWRlci5vbmVycm9yID0gcmVqZWN0OwogICAgICByZWFkZXIucmVhZEFzRGF0YVVSTChibG9iKTsKICAgIH0pOwogIH0KCiAgZnVuY3Rpb24gZ2V0Q29tcG9zZXJFbCgpIHsKICAgIHJldHVybiAoCiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3IoIiNwcm9tcHQtdGV4dGFyZWEiKSB8fAogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdkaXZbY29udGVudGVkaXRhYmxlPSJ0cnVlIl1bcm9sZT0idGV4dGJveCJdJykgfHwKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcigidGV4dGFyZWEiKQogICAgKTsKICB9CgogIGZ1bmN0aW9uIGdldEZpbGVJbnB1dEVsKCkgewogICAgY29uc3QgYWxsID0gQXJyYXkuZnJvbShkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCdpbnB1dFt0eXBlPSJmaWxlIl0nKSk7CiAgICByZXR1cm4gYWxsLmZpbmQoKGVsKSA9PiAhZWwuZGlzYWJsZWQgJiYgKCFlbC5hY2NlcHQgfHwgZWwuYWNjZXB0LmluY2x1ZGVzKCJpbWFnZSIpIHx8IGVsLmFjY2VwdC5pbmNsdWRlcygiKiIpKSkgfHwgYWxsWzBdIHx8IG51bGw7CiAgfQoKICBmdW5jdGlvbiBnZXRTZW5kQnV0dG9uKCkgewogICAgY29uc3QgY29tcCA9IGdldENvbXBvc2VyRWwoKTsKICAgIGNvbnN0IGZvcm0gPSAoY29tcCAmJiBjb21wLmNsb3Nlc3QoImZvcm0iKSkgfHwgZG9jdW1lbnQucXVlcnlTZWxlY3RvcigiZm9ybSIpIHx8IGRvY3VtZW50OwogICAgcmV0dXJuICgKICAgICAgZm9ybS5xdWVyeVNlbGVjdG9yKCdidXR0b25bZGF0YS10ZXN0aWQ9InNlbmQtYnV0dG9uIl0nKSB8fAogICAgICBmb3JtLnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvblt0eXBlPSJzdWJtaXQiXTpub3QoW2FyaWEtbGFiZWwqPSJ2b2ljZSJdKTpub3QoW2FyaWEtbGFiZWwqPSJ0aG/huqFpIl0pJykgfHwKICAgICAgZm9ybS5xdWVyeVNlbGVjdG9yKCdidXR0b25bYXJpYS1sYWJlbCo9IlNlbmQiXScpIHx8CiAgICAgIGZvcm0ucXVlcnlTZWxlY3RvcignYnV0dG9uW2FyaWEtbGFiZWwqPSJH4butaSJdJykKICAgICk7CiAgfQoKICBhc3luYyBmdW5jdGlvbiBjbGVhckNvbXBvc2VyQXR0YWNobWVudHMoKSB7CiAgICBjb25zdCBmb3JtID0gKGdldENvbXBvc2VyRWwoKSAmJiBnZXRDb21wb3NlckVsKCkuY2xvc2VzdCgiZm9ybSIpKSB8fCBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCJmb3JtIik7CiAgICBpZiAoIWZvcm0pIHJldHVybjsKICAgIC8vIENsaWNrIGFueSBsZWZ0b3ZlciAicmVtb3ZlIGF0dGFjaG1lbnQiIGJ1dHRvbnMgc28gZmFpbGVkIGltYWdlcyBORVZFUiBwaWxlIHVwIQogICAgZm9yIChsZXQgcm91bmQgPSAwOyByb3VuZCA8IDEwOyByb3VuZCsrKSB7CiAgICAgIGNvbnN0IHJtQnRuID0gZm9ybS5xdWVyeVNlbGVjdG9yKAogICAgICAgICdidXR0b25bYXJpYS1sYWJlbCo9IlJlbW92ZSJdLCBidXR0b25bYXJpYS1sYWJlbCo9IljDs2EiXSwgYnV0dG9uW2FyaWEtbGFiZWwqPSJYb8OhIl0sIGJ1dHRvblthcmlhLWxhYmVsKj0iRGVsZXRlIl0nCiAgICAgICk7CiAgICAgIGlmICghcm1CdG4pIGJyZWFrOwogICAgICBybUJ0bi5jbGljaygpOwogICAgICBhd2FpdCBzbGVlcCgyMjApOwogICAgfQogIH0KCiAgZnVuY3Rpb24gaXNBY3RpdmVseUdlbmVyYXRpbmcoKSB7CiAgICAvLyBPTkxZIGNoZWNrIHN0b3AtYnV0dG9uIGluc2lkZSBjb21wb3NlciBmb3JtIChhdm9pZHMgZmFsc2UgcG9zaXRpdmVzIGZyb20gYXVkaW8vc2lkZWJhciBpY29ucyEpCiAgICBjb25zdCBmb3JtID0gKGdldENvbXBvc2VyRWwoKSAmJiBnZXRDb21wb3NlckVsKCkuY2xvc2VzdCgiZm9ybSIpKSB8fCBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCJmb3JtIik7CiAgICBpZiAoZm9ybSAmJiBmb3JtLnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvbltkYXRhLXRlc3RpZD0ic3RvcC1idXR0b24iXScpKSB7CiAgICAgIHJldHVybiB0cnVlOwogICAgfQogICAgcmV0dXJuIGZhbHNlOwogIH0KCiAgZnVuY3Rpb24gZGV0ZWN0QmxvY2tPclJhdGVMaW1pdCgpIHsKICAgIGNvbnN0IGJvZHlUZXh0ID0gKGRvY3VtZW50LmJvZHkgJiYgZG9jdW1lbnQuYm9keS5pbm5lclRleHQpID8gZG9jdW1lbnQuYm9keS5pbm5lclRleHQuc2xpY2UoLTIyMDApLnRvTG93ZXJDYXNlKCkgOiAiIjsKICAgIGlmIChkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdpZnJhbWVbc3JjKj0iY2hhbGxlbmdlcy5jbG91ZGZsYXJlLmNvbSJdJykgfHwgYm9keVRleHQuaW5jbHVkZXMoInZlcmlmeSB5b3UgYXJlIGh1bWFuIikpIHsKICAgICAgcmV0dXJuICJDaGF0R1BUIHnDqnUgY+G6p3UgeMOhYyBtaW5oIHRyw6puIHRyw6xuaCBkdXnhu4d0IOKAlCBow6N5IHjhu60gbMO9IHLhu5NpIGLhuqVtIFRp4bq/cCB04bulYy4iOwogICAgfQogICAgaWYgKAogICAgICBib2R5VGV4dC5pbmNsdWRlcygieW91J3ZlIHJlYWNoZWQgeW91ciBpbWFnZSBjcmVhdGlvbiBsaW1pdCIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJpbWFnZSBnZW5lcmF0aW9uIGxpbWl0IikgfHwKICAgICAgYm9keVRleHQuaW5jbHVkZXMoImNyZWF0aW5nIGltYWdlcyB0b28gcXVpY2tseSIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJnZW5lcmF0aW5nIGltYWdlcyB0b28gcXVpY2tseSIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJyZWFjaGVkIHRoZSBjdXJyZW50IHVzYWdlIGNhcCIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJ0b28gbWFueSByZXF1ZXN0cyIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJyYXRlIGxpbWl0IikgfHwKICAgICAgYm9keVRleHQuaW5jbHVkZXMoIsSR4bqhdCDEkeG6v24gZ2nhu5tpIGjhuqFuIHThuqFvIGjDrG5oIOG6o25oIikgfHwKICAgICAgYm9keVRleHQuaW5jbHVkZXMoImdp4bubaSBo4bqhbiB04bqhbyBow6xuaCDhuqNuaCIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJnaeG7m2kgaOG6oW4gdOG6oW8g4bqjbmgiKSB8fAogICAgICBib2R5VGV4dC5pbmNsdWRlcygidOG6oW8gaMOsbmgg4bqjbmggcXXDoSBuaGFuaCIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJ04bqhbyDhuqNuaCBxdcOhIG5oYW5oIikgfHwKICAgICAgYm9keVRleHQuaW5jbHVkZXMoInF1w6Egbmhp4buBdSB5w6p1IGPhuqd1IikgfHwKICAgICAgYm9keVRleHQuaW5jbHVkZXMoIsSR4bqhdCBnaeG7m2kgaOG6oW4iKSB8fAogICAgICBib2R5VGV4dC5pbmNsdWRlcygidnVpIGzDsm5nIHRo4butIGzhuqFpIHNhdSIpCiAgICApIHsKICAgICAgcmV0dXJuICJOaWNrIENoYXRHUFQgbsOgeSDEkcOjIGNo4bqhbSBnaeG7m2kgaOG6oW4gdOG6oW8g4bqjbmggdOG6oW0gdGjhu51pIOKAlCBow6N5IGLhuqVtIOKaoSB0csOqbiBDaHJvbWUgbmljayAyIMSR4buDIMSR4buVaSBuaWNrIChob+G6t2MgxJHhu6NpIHbDoGkgcGjDunQgcuG7k2kgYuG6pW0gVGnhur9wIHThu6VjKS4iOwogICAgfQogICAgcmV0dXJuIG51bGw7CiAgfQoKICBmdW5jdGlvbiBzbmFwc2hvdEV4aXN0aW5nSW1nU3JjcygpIHsKICAgIGNvbnN0IHNldCA9IG5ldyBTZXQoKTsKICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoImltZyIpLmZvckVhY2goKGltZykgPT4gewogICAgICBpZiAoaW1nLnNyYykgc2V0LmFkZChpbWcuc3JjKTsKICAgIH0pOwogICAgcmV0dXJuIHNldDsKICB9CgogIGZ1bmN0aW9uIGdldFJlbmRlcmVkSW1nU2l6ZShpbWcpIHsKICAgIGNvbnN0IHJlY3QgPSBpbWcuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICBjb25zdCBudyA9IGltZy5uYXR1cmFsV2lkdGggfHwgMDsKICAgIGNvbnN0IG5oID0gaW1nLm5hdHVyYWxIZWlnaHQgfHwgMDsKICAgIHJldHVybiB7IG53LCBuaCwgcnc6IHJlY3Qud2lkdGggfHwgMCwgcmg6IHJlY3QuaGVpZ2h0IHx8IDAgfTsKICB9CgogIGZ1bmN0aW9uIGlzTGlrZWx5R2VuZXJhdGVkSW1nKGltZykgewogICAgaWYgKCFpbWcgfHwgIWltZy5zcmMpIHJldHVybiBmYWxzZTsKICAgIGNvbnN0IHNyYyA9IGltZy5zcmM7CiAgICBpZiAoc3JjLnN0YXJ0c1dpdGgoImRhdGE6aW1hZ2Uvc3ZnIikgfHwgc3JjLmluY2x1ZGVzKCJmYXZpY29uIikgfHwgc3JjLmluY2x1ZGVzKCJhdmF0YXIiKSkgcmV0dXJuIGZhbHNlOwogICAgLy8gRXhjbHVkZSBjb21wb3NlciBhdHRhY2htZW50IHByZXZpZXdzLCBzaWRlYmFyLCBhbmQgdXNlcidzIG93biB1cGxvYWRlZCBwcm9tcHQgaW1hZ2UhCiAgICBpZiAoaW1nLmNsb3Nlc3QoImZvcm0iKSkgcmV0dXJuIGZhbHNlOwogICAgaWYgKGltZy5jbG9zZXN0KCdbZGF0YS1tZXNzYWdlLWF1dGhvci1yb2xlPSJ1c2VyIl0nKSkgcmV0dXJuIGZhbHNlOwogICAgaWYgKGltZy5jbG9zZXN0KCJuYXYiKSB8fCBpbWcuY2xvc2VzdCgiYXNpZGUiKSkgcmV0dXJuIGZhbHNlOwoKICAgIGNvbnN0IHsgbncsIG5oLCBydywgcmggfSA9IGdldFJlbmRlcmVkSW1nU2l6ZShpbWcpOwogICAgLy8gTXVzdCBiZSBhIHJlYWwgZ2VuZXJhdGVkIGltYWdlICg+PSAyNTZweCBuYXR1cmFsIEFORCA+PSAxNjBweCByZW5kZXJlZCDigJQgc2tpcHMgNzJweCB1c2VyIHVwbG9hZCB0aHVtYm5haWxzISkKICAgIGlmIChudyA8IDI1NiB8fCBuaCA8IDI1NikgcmV0dXJuIGZhbHNlOwogICAgaWYgKHJ3IDwgMTYwIHx8IHJoIDwgMTYwKSByZXR1cm4gZmFsc2U7CgogICAgLy8gRXhjbHVkZSBDaGF0R1BUJ3MgdGVtcG9yYXJ5IGJsdXJyZWQgcHJvZ3Jlc3Mgb3ZlcmxheQogICAgY29uc3QgY3MgPSB3aW5kb3cuZ2V0Q29tcHV0ZWRTdHlsZShpbWcpOwogICAgaWYgKGNzICYmIGNzLmZpbHRlciAmJiBjcy5maWx0ZXIuaW5jbHVkZXMoImJsdXIiKSkgcmV0dXJuIGZhbHNlOwoKICAgIHJldHVybiB0cnVlOwogIH0KCiAgZnVuY3Rpb24gZ2V0QXNzaXN0YW50VHVybkVscygpIHsKICAgIGNvbnN0IHR1cm5zID0gQXJyYXkuZnJvbShkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCdbZGF0YS1tZXNzYWdlLWF1dGhvci1yb2xlPSJhc3Npc3RhbnQiXScpKTsKICAgIGlmICh0dXJucy5sZW5ndGgpIHJldHVybiB0dXJuczsKICAgIHJldHVybiBBcnJheS5mcm9tKGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJ2FydGljbGVbZGF0YS10ZXN0aWRePSJjb252ZXJzYXRpb24tdHVybi0iXScpKS5maWx0ZXIoCiAgICAgIChhKSA9PiAhYS5xdWVyeVNlbGVjdG9yKCdbZGF0YS1tZXNzYWdlLWF1dGhvci1yb2xlPSJ1c2VyIl0nKQogICAgKTsKICB9CgogIGZ1bmN0aW9uIGZpbmROZXdlc3RHZW5lcmF0ZWRJbWcoZXhpc3RpbmdTcmNzLCBtaW5Bc3Npc3RhbnRUdXJuSWR4ID0gMCkgewogICAgbGV0IGFsbCA9IFtdOwogICAgaWYgKG1pbkFzc2lzdGFudFR1cm5JZHggPiAwKSB7CiAgICAgIC8vIFNUUklDVCBUVVJOIFNDT1BJTkc6IE9OTFkgaW5zcGVjdCBpbWFnZXMgaW5zaWRlIGJyYW5kLW5ldyBhc3Npc3RhbnQgcmVwbGllcyBjcmVhdGVkIEFGVEVSIHRoaXMgcHJvbXB0IQogICAgICAvLyBFbGltaW5hdGVzIDEwMCUgb2Ygc2hpZnRlZC9kdXBsaWNhdGUgb3V0Zml0cyBmcm9tIG9sZGVyIHR1cm5zIG9yIGRlbGF5ZWQgcHJldmlvdXMgcmVuZGVycy4KICAgICAgY29uc3QgdHVybnMgPSBnZXRBc3Npc3RhbnRUdXJuRWxzKCk7CiAgICAgIGlmICh0dXJucy5sZW5ndGggPD0gbWluQXNzaXN0YW50VHVybklkeCkgcmV0dXJuIG51bGw7CiAgICAgIGZvciAobGV0IGkgPSBtaW5Bc3Npc3RhbnRUdXJuSWR4OyBpIDwgdHVybnMubGVuZ3RoOyBpKyspIHsKICAgICAgICB0dXJuc1tpXS5xdWVyeVNlbGVjdG9yQWxsKCJpbWciKS5mb3JFYWNoKChpbWcpID0+IGFsbC5wdXNoKGltZykpOwogICAgICB9CiAgICB9IGVsc2UgewogICAgICBhbGwgPSBBcnJheS5mcm9tKGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoImltZyIpKTsKICAgIH0KICAgIGNvbnN0IGZyZXNoID0gW107CiAgICBmb3IgKGNvbnN0IGltZyBvZiBhbGwpIHsKICAgICAgaWYgKCFpbWcuY29tcGxldGUpIGNvbnRpbnVlOwogICAgICBpZiAoIWlzTGlrZWx5R2VuZXJhdGVkSW1nKGltZykpIGNvbnRpbnVlOwogICAgICBpZiAoZXhpc3RpbmdTcmNzLmhhcyhpbWcuc3JjKSkgY29udGludWU7CiAgICAgIGZyZXNoLnB1c2goaW1nKTsKICAgIH0KICAgIGlmICghZnJlc2gubGVuZ3RoKSByZXR1cm4gbnVsbDsKICAgIC8vIEFsd2F5cyBwaWNrIHRoZSBuZXdlc3QgKGJvdHRvbS1tb3N0KSBoaWdoLXJlcyBnZW5lcmF0ZWQgaW1hZ2UgaW4gdGhlIGNoYXQhCiAgICBjb25zdCBoaWdoUmVzID0gZnJlc2guZmlsdGVyKChpbWcpID0+IChpbWcubmF0dXJhbFdpZHRoIHx8IDApID49IDQwMCAmJiAoaW1nLm5hdHVyYWxIZWlnaHQgfHwgMCkgPj0gNDAwKTsKICAgIGNvbnN0IHBvb2wgPSBoaWdoUmVzLmxlbmd0aCA/IGhpZ2hSZXMgOiBmcmVzaDsKICAgIHJldHVybiBwb29sW3Bvb2wubGVuZ3RoIC0gMV07CiAgfQoKICBhc3luYyBmdW5jdGlvbiBmZXRjaExvY2FsVGltZW91dCh1cmwsIG9wdHMsIHRpbWVvdXRNcyA9IDE1MDAwKSB7CiAgICBjb25zdCBjdHJsID0gbmV3IEFib3J0Q29udHJvbGxlcigpOwogICAgY29uc3QgdGlkID0gc2V0VGltZW91dCgoKSA9PiBjdHJsLmFib3J0KCksIHRpbWVvdXRNcyk7CiAgICB0cnkgewogICAgICByZXR1cm4gYXdhaXQgZmV0Y2godXJsLCB7IC4uLm9wdHMsIHNpZ25hbDogY3RybC5zaWduYWwgfSk7CiAgICB9IGZpbmFsbHkgewogICAgICBjbGVhclRpbWVvdXQodGlkKTsKICAgIH0KICB9CgogIGFzeW5jIGZ1bmN0aW9uIGV4dHJhY3RJbWFnZUFzRGF0YVVybChpbWcpIHsKICAgIGNvbnN0IHNyYyA9IGltZy5zcmM7CiAgICAvLyBNZXRob2QgMTogU2FtZS1vcmlnaW4gZmV0Y2ggd2l0aCBjcmVkZW50aWFscyAoZmFzdCAmIGZ1bGwtcmVzb2x1dGlvbiBmb3IgY2hhdGdwdC5jb20vYmFja2VuZC1hcGkvZXN0dWFyeSkKICAgIGlmIChzcmMuc3RhcnRzV2l0aCgiaHR0cHM6Ly9jaGF0Z3B0LmNvbS8iKSB8fCBzcmMuc3RhcnRzV2l0aCgiYmxvYjoiKSkgewogICAgICB0cnkgewogICAgICAgIGNvbnN0IHIgPSBhd2FpdCBmZXRjaExvY2FsVGltZW91dChzcmMsIHsgY3JlZGVudGlhbHM6ICJpbmNsdWRlIiB9LCAxODAwMCk7CiAgICAgICAgaWYgKHIub2spIHsKICAgICAgICAgIGNvbnN0IGJsb2IgPSBhd2FpdCByLmJsb2IoKTsKICAgICAgICAgIGlmIChibG9iLnNpemUgPiA0MDk2KSByZXR1cm4gYXdhaXQgYmxvYlRvQmFzZTY0KGJsb2IpOwogICAgICAgIH0KICAgICAgfSBjYXRjaCAoZSkge30KICAgIH0KICAgIC8vIE1ldGhvZCAyOiBCYWNrZ3JvdW5kIFNlcnZpY2UgV29ya2VyIGZldGNoIChoYW5kbGVzICoub2FpdXNlcmNvbnRlbnQuY29tIGNsZWFubHkpCiAgICBpZiAoc3JjLnN0YXJ0c1dpdGgoImh0dHBzOi8vIikpIHsKICAgICAgY29uc3QgciA9IGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9GRVRDSF9FWFRFUk5BTF9JTUciLCB1cmw6IHNyYyB9KTsKICAgICAgaWYgKHIgJiYgci5vayAmJiByLmI2NCAmJiByLmI2NC5sZW5ndGggPiA0MDAwKSB7CiAgICAgICAgcmV0dXJuIGBkYXRhOiR7ci5taW1lIHx8ICJpbWFnZS9wbmcifTtiYXNlNjQsJHtyLmI2NH1gOwogICAgICB9CiAgICB9CiAgICAvLyBNZXRob2QgMzogQ2FudmFzIHNuYXBzaG90IG9mIHRoZSBhbHJlYWR5LXJlbmRlcmVkIGZ1bGwtcmVzb2x1dGlvbiBET00gaW1hZ2UKICAgIHRyeSB7CiAgICAgIGNvbnN0IGMgPSBkb2N1bWVudC5jcmVhdGVFbGVtZW50KCJjYW52YXMiKTsKICAgICAgYy53aWR0aCA9IGltZy5uYXR1cmFsV2lkdGggfHwgaW1nLndpZHRoOwogICAgICBjLmhlaWdodCA9IGltZy5uYXR1cmFsSGVpZ2h0IHx8IGltZy5oZWlnaHQ7CiAgICAgIGNvbnN0IGN0eCA9IGMuZ2V0Q29udGV4dCgiMmQiKTsKICAgICAgY3R4LmRyYXdJbWFnZShpbWcsIDAsIDApOwogICAgICBjb25zdCBkdSA9IGMudG9EYXRhVVJMKCJpbWFnZS9wbmciKTsKICAgICAgaWYgKGR1ICYmIGR1Lmxlbmd0aCA+IDQwMDApIHJldHVybiBkdTsKICAgIH0gY2F0Y2ggKGUpIHt9CiAgICB0aHJvdyBuZXcgRXJyb3IoIktow7RuZyB0csOtY2ggxJHGsOG7o2MgZOG7ryBsaeG7h3Ug4bqjbmggdOG7qyBDaGF0R1BUIChDT1JTL3ThuqNpIGNo4bqtbSkuIik7CiAgfQoKICBhc3luYyBmdW5jdGlvbiBhdHRhY2hGaWxlVG9Db21wb3NlcihmaWxlKSB7CiAgICBjb25zdCBjb21wb3NlciA9IGdldENvbXBvc2VyRWwoKTsKICAgIGNvbnN0IGZpbGVJbnB1dCA9IGdldEZpbGVJbnB1dEVsKCk7CiAgICBpZiAoZmlsZUlucHV0KSB7CiAgICAgIGNvbnN0IGR0ID0gbmV3IERhdGFUcmFuc2ZlcigpOwogICAgICBkdC5pdGVtcy5hZGQoZmlsZSk7CiAgICAgIGZpbGVJbnB1dC5maWxlcyA9IGR0LmZpbGVzOwogICAgICBmaWxlSW5wdXQuZGlzcGF0Y2hFdmVudChuZXcgRXZlbnQoImlucHV0IiwgeyBidWJibGVzOiB0cnVlIH0pKTsKICAgICAgZmlsZUlucHV0LmRpc3BhdGNoRXZlbnQobmV3IEV2ZW50KCJjaGFuZ2UiLCB7IGJ1YmJsZXM6IHRydWUgfSkpOwogICAgICBhd2FpdCBzbGVlcCg5MDApOwogICAgICBjb25zdCBmb3JtID0gY29tcG9zZXIgPyBjb21wb3Nlci5jbG9zZXN0KCJmb3JtIikgOiBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCJmb3JtIik7CiAgICAgIGlmIChmb3JtICYmIChmb3JtLnF1ZXJ5U2VsZWN0b3IoJ2ltZ1tzcmNePSJibG9iOiJdJykgfHwgZm9ybS5xdWVyeVNlbGVjdG9yKCdpbWdbc3JjXj0iaHR0cHM6Ly8iXScpIHx8IGZvcm0ucXVlcnlTZWxlY3RvcignW2FyaWEtbGFiZWwqPSJSZW1vdmUiXScpKSkgewogICAgICAgIHJldHVybiB0cnVlOwogICAgICB9CiAgICB9CiAgICBpZiAoY29tcG9zZXIpIHsKICAgICAgY29tcG9zZXIuZm9jdXMoKTsKICAgICAgY29uc3QgZHQgPSBuZXcgRGF0YVRyYW5zZmVyKCk7CiAgICAgIGR0Lml0ZW1zLmFkZChmaWxlKTsKICAgICAgY29uc3QgcGFzdGVFdiA9IG5ldyBDbGlwYm9hcmRFdmVudCgicGFzdGUiLCB7CiAgICAgICAgYnViYmxlczogdHJ1ZSwKICAgICAgICBjYW5jZWxhYmxlOiB0cnVlLAogICAgICAgIGNsaXBib2FyZERhdGE6IGR0LAogICAgICB9KTsKICAgICAgY29tcG9zZXIuZGlzcGF0Y2hFdmVudChwYXN0ZUV2KTsKICAgICAgYXdhaXQgc2xlZXAoMTAwMCk7CiAgICAgIHJldHVybiB0cnVlOwogICAgfQogICAgcmV0dXJuIGZhbHNlOwogIH0KCiAgYXN5bmMgZnVuY3Rpb24gd2FpdFVwbG9hZFJlYWR5KG1heFdhaXRNcyA9IDI1MDAwKSB7CiAgICBjb25zdCB0MCA9IERhdGUubm93KCk7CiAgICB3aGlsZSAoRGF0ZS5ub3coKSAtIHQwIDwgbWF4V2FpdE1zKSB7CiAgICAgIGNvbnN0IHNlbmRCdG4gPSBnZXRTZW5kQnV0dG9uKCk7CiAgICAgIGNvbnN0IGZvcm0gPSBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCJmb3JtIik7CiAgICAgIGNvbnN0IHVwbG9hZGluZyA9IGZvcm0gJiYgZm9ybS5xdWVyeVNlbGVjdG9yKCdbcm9sZT0icHJvZ3Jlc3NiYXIiXSwgLmFuaW1hdGUtc3BpbicpOwogICAgICBpZiAoIXVwbG9hZGluZyAmJiBzZW5kQnRuICYmICFzZW5kQnRuLmRpc2FibGVkKSByZXR1cm4gdHJ1ZTsKICAgICAgYXdhaXQgc2xlZXAoNTAwKTsKICAgIH0KICAgIHJldHVybiBmYWxzZTsKICB9CgogIGZ1bmN0aW9uIHNldFByb21wdFRleHQoY29tcG9zZXIsIHRleHQpIHsKICAgIGNvbXBvc2VyLmZvY3VzKCk7CiAgICBpZiAoY29tcG9zZXIudGFnTmFtZSA9PT0gIlRFWFRBUkVBIikgewogICAgICBjb25zdCBzZXR0ZXIgPSBPYmplY3QuZ2V0T3duUHJvcGVydHlEZXNjcmlwdG9yKHdpbmRvdy5IVE1MVGV4dEFyZWFFbGVtZW50LnByb3RvdHlwZSwgInZhbHVlIikuc2V0OwogICAgICBzZXR0ZXIuY2FsbChjb21wb3NlciwgdGV4dCk7CiAgICAgIGNvbXBvc2VyLmRpc3BhdGNoRXZlbnQobmV3IEV2ZW50KCJpbnB1dCIsIHsgYnViYmxlczogdHJ1ZSB9KSk7CiAgICAgIHJldHVybjsKICAgIH0KICAgIC8vIFByb3NlTWlycm9yIGNvbnRlbnRlZGl0YWJsZSBkaXY6IGV4ZWNDb21tYW5kKCJpbnNlcnRUZXh0IikgdXBkYXRlcyBSZWFjdC9Qcm9zZU1pcnJvciBpbnRlcm5hbCBzdGF0ZSBjbGVhbmx5IQogICAgdHJ5IHsKICAgICAgY29uc3Qgc2VsID0gd2luZG93LmdldFNlbGVjdGlvbigpOwogICAgICBjb25zdCByYW5nZSA9IGRvY3VtZW50LmNyZWF0ZVJhbmdlKCk7CiAgICAgIHJhbmdlLnNlbGVjdE5vZGVDb250ZW50cyhjb21wb3Nlcik7CiAgICAgIHNlbC5yZW1vdmVBbGxSYW5nZXMoKTsKICAgICAgc2VsLmFkZFJhbmdlKHJhbmdlKTsKICAgICAgZG9jdW1lbnQuZXhlY0NvbW1hbmQoImRlbGV0ZSIsIGZhbHNlKTsKICAgICAgY29uc3Qgb2sgPSBkb2N1bWVudC5leGVjQ29tbWFuZCgiaW5zZXJ0VGV4dCIsIGZhbHNlLCB0ZXh0KTsKICAgICAgaWYgKG9rICYmIChjb21wb3Nlci5pbm5lclRleHQgfHwgIiIpLnRyaW0oKS5sZW5ndGggPj0gTWF0aC5taW4oMTAsIHRleHQubGVuZ3RoKSkgewogICAgICAgIGNvbXBvc2VyLmRpc3BhdGNoRXZlbnQobmV3IEV2ZW50KCJpbnB1dCIsIHsgYnViYmxlczogdHJ1ZSB9KSk7CiAgICAgICAgcmV0dXJuOwogICAgICB9CiAgICB9IGNhdGNoIChlKSB7fQogICAgLy8gRmFsbGJhY2sKICAgIGNvbXBvc2VyLmlubmVySFRNTCA9ICIiOwogICAgY29uc3QgcCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoInAiKTsKICAgIHAudGV4dENvbnRlbnQgPSB0ZXh0OwogICAgY29tcG9zZXIuYXBwZW5kQ2hpbGQocCk7CiAgICBjb21wb3Nlci5kaXNwYXRjaEV2ZW50KG5ldyBJbnB1dEV2ZW50KCJpbnB1dCIsIHsgYnViYmxlczogdHJ1ZSwgaW5wdXRUeXBlOiAiaW5zZXJ0VGV4dCIsIGRhdGE6IHRleHQgfSkpOwogIH0KCiAgZnVuY3Rpb24gZ2V0QWxsU2lkZWJhckNoYXRMaW5rcygpIHsKICAgIGNvbnN0IGFsbCA9IEFycmF5LmZyb20oZG9jdW1lbnQucXVlcnlTZWxlY3RvckFsbCgnYVtocmVmKj0iL2MvIl0nKSk7CiAgICBjb25zdCB2aXNpYmxlID0gYWxsLmZpbHRlcigoYSkgPT4gYS5vZmZzZXRQYXJlbnQgIT09IG51bGwpOwogICAgcmV0dXJuIHZpc2libGUubGVuZ3RoID8gdmlzaWJsZSA6IGFsbDsKICB9CgogIGZ1bmN0aW9uIGdldFRvcFNpZGViYXJDaGF0TGluayhwcmV2VG9wSHJlZiA9ICIiKSB7CiAgICBjb25zdCBsaW5rcyA9IGdldEFsbFNpZGViYXJDaGF0TGlua3MoKTsKICAgIGlmICghbGlua3MubGVuZ3RoKSByZXR1cm4gbnVsbDsKICAgIC8vIDEuIFByZWZlciBhIHNpZGViYXIgaXRlbSB0aGF0IGlzIGFjdGl2ZWx5IHNwaW5uaW5nL2dlbmVyYXRpbmcgcmlnaHQgbm93IQogICAgY29uc3Qgc3Bpbm5pbmcgPSBsaW5rcy5maW5kKChhKSA9PgogICAgICBhLnF1ZXJ5U2VsZWN0b3IoJy5hbmltYXRlLXNwaW4sIFtjbGFzcyo9InNwaW4iXSwgY2lyY2xlLCBbZGF0YS10ZXN0aWQqPSJsb2FkaW5nIl0sIFthcmlhLWJ1c3k9InRydWUiXScpCiAgICApOwogICAgaWYgKHNwaW5uaW5nKSByZXR1cm4gc3Bpbm5pbmc7CiAgICAvLyAyLiBQcmVmZXIgYSBicmFuZC1uZXcgdG9wIGNoYXQgd2hvc2UgaHJlZiBkaWZmZXJzIGZyb20gYmVmb3JlIFNlbmQhCiAgICBpZiAocHJldlRvcEhyZWYpIHsKICAgICAgY29uc3QgbmV3ZXIgPSBsaW5rcy5maW5kKChhKSA9PiAoYS5nZXRBdHRyaWJ1dGUoImhyZWYiKSB8fCAiIikgIT09IHByZXZUb3BIcmVmKTsKICAgICAgaWYgKG5ld2VyKSByZXR1cm4gbmV3ZXI7CiAgICB9CiAgICByZXR1cm4gbGlua3NbMF07CiAgfQoKICBmdW5jdGlvbiBnZXRUb3BTaWRlYmFyQ2hhdEhyZWYoKSB7CiAgICBjb25zdCBsaW5rcyA9IGdldEFsbFNpZGViYXJDaGF0TGlua3MoKTsKICAgIHJldHVybiBsaW5rcy5sZW5ndGggPyAobGlua3NbMF0uZ2V0QXR0cmlidXRlKCJocmVmIikgfHwgIiIpIDogIiI7CiAgfQoKICBhc3luYyBmdW5jdGlvbiBlbnN1cmVTaWRlYmFyT3BlbklmTmVlZGVkKCkgewogICAgY29uc3QgdmlzID0gQXJyYXkuZnJvbShkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCdhW2hyZWYqPSIvYy8iXScpKS5maWx0ZXIoKGEpID0+IGEub2Zmc2V0UGFyZW50ICE9PSBudWxsKTsKICAgIGlmICh2aXMubGVuZ3RoKSByZXR1cm4gdHJ1ZTsKICAgIGNvbnN0IG9wZW5TYiA9CiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvbltkYXRhLXRlc3RpZD0ib3Blbi1zaWRlYmFyLWJ1dHRvbiJdJykgfHwKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcignYnV0dG9uW2RhdGEtdGVzdGlkKj0ic2lkZWJhciIgaV0nKSB8fAogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdidXR0b25bYXJpYS1sYWJlbCo9Im9wZW4gc2lkZWJhciIgaV0nKSB8fAogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdidXR0b25bYXJpYS1sYWJlbCo9InNpZGViYXIiIGldJykgfHwKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcignYnV0dG9uW2FyaWEtbGFiZWwqPSJ0aGFuaCBiw6puIiBpXScpIHx8CiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvblthcmlhLWxhYmVsKj0ibmF2aWdhdGlvbiIgaV0nKTsKICAgIGlmIChvcGVuU2IgJiYgb3BlblNiLm9mZnNldFBhcmVudCAhPT0gbnVsbCkgewogICAgICBvcGVuU2IuY2xpY2soKTsKICAgICAgYXdhaXQgc2xlZXAoOTAwKTsKICAgICAgcmV0dXJuIHRydWU7CiAgICB9CiAgICByZXR1cm4gZmFsc2U7CiAgfQoKICBhc3luYyBmdW5jdGlvbiB0cnlSZWpvaW5Cb3VuY2VkQ2hhdChwcmV2VG9wSHJlZikgewogICAgLy8gT25seSBhY3QgaWYgd2UgZ290IGJvdW5jZWQgYmFjayB0byB0aGUgZW1wdHkgaG9tZSBzY3JlZW4gKGNoYXRncHQuY29tLykgd2l0aCAwIGFzc2lzdGFudCB0dXJucyEKICAgIGlmICh3aW5kb3cubG9jYXRpb24ucGF0aG5hbWUuc3RhcnRzV2l0aCgiL2MvIikgfHwgZ2V0QXNzaXN0YW50VHVybkVscygpLmxlbmd0aCA+IDApIHJldHVybiBmYWxzZTsKICAgIGF3YWl0IGVuc3VyZVNpZGViYXJPcGVuSWZOZWVkZWQoKTsKICAgIGNvbnN0IHRhcmdldCA9IGdldFRvcFNpZGViYXJDaGF0TGluayhwcmV2VG9wSHJlZik7CiAgICBpZiAoIXRhcmdldCkgcmV0dXJuIGZhbHNlOwogICAgY29uc3QgaHJlZiA9IHRhcmdldC5nZXRBdHRyaWJ1dGUoImhyZWYiKSB8fCAiIjsKICAgIGNvbnN0IGlzU3Bpbm5pbmcgPSBCb29sZWFuKAogICAgICB0YXJnZXQucXVlcnlTZWxlY3RvcignLmFuaW1hdGUtc3BpbiwgW2NsYXNzKj0ic3BpbiJdLCBjaXJjbGUsIFtkYXRhLXRlc3RpZCo9ImxvYWRpbmciXSwgW2FyaWEtYnVzeT0idHJ1ZSJdJykKICAgICk7CiAgICBpZiAoIWlzU3Bpbm5pbmcgJiYgcHJldlRvcEhyZWYgJiYgaHJlZiA9PT0gcHJldlRvcEhyZWYpIHJldHVybiBmYWxzZTsKICAgIHRyeSB7IHRhcmdldC5zY3JvbGxJbnRvVmlldyh7IGJsb2NrOiAibmVhcmVzdCIgfSk7IH0gY2F0Y2ggKGUpIHt9CiAgICB0YXJnZXQuY2xpY2soKTsKICAgIGF3YWl0IHNsZWVwKDkwMCk7CiAgICBpZiAoIXdpbmRvdy5sb2NhdGlvbi5wYXRobmFtZS5zdGFydHNXaXRoKCIvYy8iKSkgewogICAgICB0YXJnZXQuZGlzcGF0Y2hFdmVudChuZXcgTW91c2VFdmVudCgiY2xpY2siLCB7IGJ1YmJsZXM6IHRydWUsIGNhbmNlbGFibGU6IHRydWUsIHZpZXc6IHdpbmRvdyB9KSk7CiAgICAgIGF3YWl0IHNsZWVwKDExMDApOwogICAgfQogICAgcmV0dXJuIHdpbmRvdy5sb2NhdGlvbi5wYXRobmFtZS5zdGFydHNXaXRoKCIvYy8iKTsKICB9CgogIGFzeW5jIGZ1bmN0aW9uIHRyeU9wZW5OZXdDaGF0KCkgewogICAgY29uc3QgYnRuID0KICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcignYVtkYXRhLXRlc3RpZD0iY3JlYXRlLW5ldy1jaGF0LWJ1dHRvbiJdJykgfHwKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcignYnV0dG9uW2RhdGEtdGVzdGlkPSJjcmVhdGUtbmV3LWNoYXQtYnV0dG9uIl0nKSB8fAogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdhW2hyZWY9Ii8iXScpOwogICAgaWYgKGJ0bikgewogICAgICBidG4uY2xpY2soKTsKICAgICAgYXdhaXQgc2xlZXAoMjUwMCk7CiAgICAgIC8vIFdhaXQgdXAgdG8gOHMgZm9yIGZyZXNoIGNvbXBvc2VyIHRvIGZpbmlzaCBtb3VudGluZwogICAgICBjb25zdCB0MCA9IERhdGUubm93KCk7CiAgICAgIHdoaWxlIChEYXRlLm5vdygpIC0gdDAgPCA4MDAwKSB7CiAgICAgICAgaWYgKGdldENvbXBvc2VyRWwoKSkgYnJlYWs7CiAgICAgICAgYXdhaXQgc2xlZXAoMzAwKTsKICAgICAgfQogICAgICBhd2FpdCBzbGVlcCg2MDApOwogICAgfQogIH0KCiAgYXN5bmMgZnVuY3Rpb24gcnVuT25lVGFzayh0YXNrKSB7CiAgICBidXN5ID0gdHJ1ZTsKICAgIGNvbnN0IGxhYmVsID0gYFske3Rhc2suaW5kZXggKyAxfS8ke3Rhc2sudG90YWx9XSAke3Rhc2suaW1hZ2VfbmFtZS5zbGljZSgwLCAyMil9YDsKCiAgICB0cnkgewogICAgICBjb25zdCBibG9ja2VkID0gZGV0ZWN0QmxvY2tPclJhdGVMaW1pdCgpOwogICAgICBpZiAoYmxvY2tlZCkgewogICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L2Vycm9yIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIGVycm9yOiBibG9ja2VkLCBwYXVzZV9xdWV1ZTogdHJ1ZSB9IH0pOwogICAgICAgIHNldFBpbGwoIuKPuCBD4bqnbiBraeG7g20gdHJhIHRhYiBDaGF0R1BUIiwgIuKWtiIpOwogICAgICAgIHJldHVybjsKICAgICAgfQoKICAgICAgaWYgKHRhc2submVlZF9uZXdfY2hhdCkgewogICAgICAgIHNldFBpbGwoYPCfjL8gJHtsYWJlbH0g4oCiIE3hu58gY2hhdCBt4bubaS4uLmAsICLij7giKTsKICAgICAgICBhd2FpdCB0cnlPcGVuTmV3Q2hhdCgpOwogICAgICB9CgogICAgICBjb25zdCBjb21wb3NlciA9IGdldENvbXBvc2VyRWwoKTsKICAgICAgaWYgKCFjb21wb3NlcikgewogICAgICAgIGF3YWl0IGJnU2VuZCh7CiAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvZXJyb3IiLAogICAgICAgICAgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIGVycm9yOiAiQ2jGsGEgdGjhuqV5IMO0IG5o4bqtcCBDaGF0R1BUIChow6N5IMSRxINuZyBuaOG6rXAgQ2hhdEdQVCBQbHVzIHRyxrDhu5tjKS4iLCBwYXVzZV9xdWV1ZTogdHJ1ZSB9LAogICAgICAgIH0pOwogICAgICAgIHNldFBpbGwoIuKPuCBIw6N5IMSRxINuZyBuaOG6rXAgQ2hhdEdQVCBQbHVzIiwgIuKWtiIpOwogICAgICAgIHJldHVybjsKICAgICAgfQoKICAgICAgc2V0UGlsbChg8J+TpCAke2xhYmVsfSDigKIgxJBhbmcgdOG6o2kg4bqjbmggbMOqbi4uLmAsICLij7giKTsKICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgbWVzc2FnZTogIsSQYW5nIHThuqNpIOG6o25oIGzDqm4gQ2hhdEdQVC4uLiIgfSB9KTsKCiAgICAgIGNvbnN0IGltZ1Jlc3AgPSBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfRkVUQ0hfSU5QVVRfSU1BR0UiLCBwYXRoOiB0YXNrLmltYWdlX3BhdGggfSk7CiAgICAgIGlmICghaW1nUmVzcCB8fCAhaW1nUmVzcC5vayB8fCAhaW1nUmVzcC5iNjQpIHsKICAgICAgICB0aHJvdyBuZXcgRXJyb3IoIktow7RuZyDEkeG7jWMgxJHGsOG7o2MgZmlsZSDhuqNuaCBn4buRYzogIiArIChpbWdSZXNwICYmIGltZ1Jlc3AuZXJyb3IpKTsKICAgICAgfQogICAgICBjb25zdCBibG9iID0gYmFzZTY0VG9CbG9iKGltZ1Jlc3AuYjY0LCBpbWdSZXNwLm1pbWUgfHwgImltYWdlL2pwZWciKTsKICAgICAgY29uc3QgZmlsZSA9IG5ldyBGaWxlKFtibG9iXSwgdGFzay5pbWFnZV9uYW1lLCB7IHR5cGU6IGltZ1Jlc3AubWltZSB8fCAiaW1hZ2UvanBlZyIgfSk7CgogICAgICAvLyBBbHdheXMgY2xlYXIgYW55IHN0YWxlIGF0dGFjaG1lbnRzIGxlZnQgb3ZlciBmcm9tIGEgcHJldmlvdXMgZmFpbGVkIGF0dGVtcHQKICAgICAgYXdhaXQgY2xlYXJDb21wb3NlckF0dGFjaG1lbnRzKCk7CgogICAgICBjb25zdCBleGlzdGluZ0ltZ3MgPSBzbmFwc2hvdEV4aXN0aW5nSW1nU3JjcygpOwogICAgICBjb25zdCBhdHRhY2hlZCA9IGF3YWl0IGF0dGFjaEZpbGVUb0NvbXBvc2VyKGZpbGUpOwogICAgICBpZiAoIWF0dGFjaGVkKSB0aHJvdyBuZXcgRXJyb3IoIktow7RuZyDEkcOtbmgga8OobSDEkcaw4bujYyDhuqNuaCB2w6BvIMO0IGNoYXQgQ2hhdEdQVC4iKTsKCiAgICAgIC8vIFJlLXF1ZXJ5IGNvbXBvc2VyIEFGVEVSIGF0dGFjaGluZyBmaWxlIChSZWFjdCBtYXkgcmVtb3VudCBjb21wb3NlciBvbiBmaXJzdCBhdHRhY2htZW50ISkKICAgICAgY29uc3QgYWN0aXZlQ29tcG9zZXIgPSBnZXRDb21wb3NlckVsKCkgfHwgY29tcG9zZXI7CiAgICAgIHNldFByb21wdFRleHQoYWN0aXZlQ29tcG9zZXIsIHRhc2sucHJvbXB0KTsKICAgICAgYXdhaXQgc2xlZXAoODAwKTsKICAgICAgLy8gRG91YmxlLWNoZWNrIHByb21wdCB0ZXh0IGFjdHVhbGx5IHN0dWNrIGluc2lkZSBQcm9zZU1pcnJvcgogICAgICBpZiAoKChhY3RpdmVDb21wb3Nlci5pbm5lclRleHQgfHwgYWN0aXZlQ29tcG9zZXIudmFsdWUgfHwgIiIpLnRyaW0oKS5sZW5ndGggPCA1KSkgewogICAgICAgIHNldFByb21wdFRleHQoYWN0aXZlQ29tcG9zZXIsIHRhc2sucHJvbXB0KTsKICAgICAgICBhd2FpdCBzbGVlcCg2MDApOwogICAgICB9CiAgICAgIGF3YWl0IHdhaXRVcGxvYWRSZWFkeSgzMDAwMCk7CgogICAgICAvLyBSZWZyZXNoIHNuYXBzaG90IHJpZ2h0IGJlZm9yZSBjbGlja2luZyBTZW5kIChjYXB0dXJlcyB1c2VyJ3MgdXBsb2FkZWQgcHJldmlldyBzcmMgJiBleGFjdCB0dXJuIGNvdW50ISkKICAgICAgY29uc3QgcHJlU2VuZEltZ3MgPSBzbmFwc2hvdEV4aXN0aW5nSW1nU3JjcygpOwogICAgICBleGlzdGluZ0ltZ3MuZm9yRWFjaCgocykgPT4gcHJlU2VuZEltZ3MuYWRkKHMpKTsKICAgICAgbGV0IHByZVNlbmRUdXJuQ291bnQgPSBnZXRBc3Npc3RhbnRUdXJuRWxzKCkubGVuZ3RoOwogICAgICBjb25zdCBwcmVTZW5kVG9wQ2hhdEhyZWYgPSBnZXRUb3BTaWRlYmFyQ2hhdEhyZWYoKTsKCiAgICAgIGNvbnN0IHNlbmRCdG4gPSBnZXRTZW5kQnV0dG9uKCk7CiAgICAgIHNldFBpbGwoYOKcqCAke2xhYmVsfSDigKIgxJBhbmcgduG6vSDhuqNuaC4uLmAsICLij7giKTsKICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgbWVzc2FnZTogIkNoYXRHUFQgUGx1cyDEkWFuZyB24bq9IOG6o25oICh0aMaw4budbmcgbeG6pXQgMzDigJM3NXMpLi4uIiB9IH0pOwogICAgICBpZiAoc2VuZEJ0biAmJiAhc2VuZEJ0bi5kaXNhYmxlZCkgewogICAgICAgIHNlbmRCdG4uY2xpY2soKTsKICAgICAgfSBlbHNlIHsKICAgICAgICAvLyBGYWxsYmFjazogc3VibWl0IHZpYSBFbnRlciBrZXkgaW5zaWRlIGNvbXBvc2VyIQogICAgICAgIGFjdGl2ZUNvbXBvc2VyLmZvY3VzKCk7CiAgICAgICAgYWN0aXZlQ29tcG9zZXIuZGlzcGF0Y2hFdmVudChuZXcgS2V5Ym9hcmRFdmVudCgia2V5ZG93biIsIHsga2V5OiAiRW50ZXIiLCBjb2RlOiAiRW50ZXIiLCBrZXlDb2RlOiAxMywgd2hpY2g6IDEzLCBidWJibGVzOiB0cnVlLCBjYW5jZWxhYmxlOiB0cnVlIH0pKTsKICAgICAgfQoKICAgICAgLy8gV2FpdCBmb3IgZ2VuZXJhdGVkIGltYWdlICh1cCB0byAzLjUgbWludXRlcyksIFNUUklDVExZIHNjb3BlZCB0byBuZXcgYXNzaXN0YW50IHR1cm4gPj0gcHJlU2VuZFR1cm5Db3VudCEKICAgICAgYXdhaXQgc2xlZXAoMzAwMCk7CiAgICAgIGNvbnN0IHRTdGFydCA9IERhdGUubm93KCk7CiAgICAgIGNvbnN0IG1heEdlbk1zID0gMjEwMDAwOwogICAgICBsZXQgc2F3R2VuZXJhdGluZyA9IGZhbHNlOwogICAgICBsZXQgc3RvcHBlZFNpbmNlID0gMDsKICAgICAgbGV0IGZvdW5kSW1nID0gbnVsbDsKICAgICAgbGV0IGxhc3RDYW5kaWRhdGVTcmMgPSAiIjsKICAgICAgbGV0IHN0YWJsZVNpbmNlID0gMDsKICAgICAgbGV0IGxhc3RTdGFnZVB1c2ggPSAwOwogICAgICBsZXQgcmVib3VuZEF0dGVtcHRzID0gMDsKICAgICAgbGV0IGxhc3RSZWJvdW5kQXQgPSAwOwoKICAgICAgd2hpbGUgKERhdGUubm93KCkgLSB0U3RhcnQgPCBtYXhHZW5NcykgewogICAgICAgIGlmIChsb2NhbFBhdXNlZCkgcmV0dXJuOwogICAgICAgIGNvbnN0IGJsayA9IGRldGVjdEJsb2NrT3JSYXRlTGltaXQoKTsKICAgICAgICBpZiAoYmxrKSB7CiAgICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9lcnJvciIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBlcnJvcjogYmxrLCBwYXVzZV9xdWV1ZTogdHJ1ZSB9IH0pOwogICAgICAgICAgc2V0UGlsbCgi4o+4IENoYXRHUFQgZ2nhu5tpIGjhuqFuIHThuqFtIHRo4budaSIsICLilrYiKTsKICAgICAgICAgIHJldHVybjsKICAgICAgICB9CgogICAgICAgIGNvbnN0IHN0b3BwaW5nID0gaXNBY3RpdmVseUdlbmVyYXRpbmcoKTsKICAgICAgICBpZiAoc3RvcHBpbmcpIHsKICAgICAgICAgIHNhd0dlbmVyYXRpbmcgPSB0cnVlOwogICAgICAgICAgc3RvcHBlZFNpbmNlID0gMDsKICAgICAgICB9IGVsc2UgaWYgKHNhd0dlbmVyYXRpbmcgJiYgIXN0b3BwZWRTaW5jZSkgewogICAgICAgICAgc3RvcHBlZFNpbmNlID0gRGF0ZS5ub3coKTsKICAgICAgICB9CgogICAgICAgIGNvbnN0IGVsYXBzZWQgPSBNYXRoLnJvdW5kKChEYXRlLm5vdygpIC0gdFN0YXJ0KSAvIDEwMDApOwogICAgICAgIGlmIChlbGFwc2VkID49IDUgJiYgKERhdGUubm93KCkgLSBsYXN0UmVib3VuZEF0ID49IDYwMDApKSB7CiAgICAgICAgICBjb25zdCBjdXJUdXJucyA9IGdldEFzc2lzdGFudFR1cm5FbHMoKS5sZW5ndGg7CiAgICAgICAgICBjb25zdCBvbkVtcHR5SG9tZSA9ICF3aW5kb3cubG9jYXRpb24ucGF0aG5hbWUuc3RhcnRzV2l0aCgiL2MvIikgJiYgY3VyVHVybnMgPT09IDA7CiAgICAgICAgICAvLyBDYXNlIEM6IFN0aWxsIG9uIGFuIE9MRCAvYy8uLi4gY2hhdCB3aXRoIE5PIG5ldyB0dXJuIGFmdGVyID49IDEwcywgd2hpbGUgQ2hhdEdQVCBjcmVhdGVkIGEgYnJhbmQtbmV3IGNoYXQgYXQgdG9wIG9mIHNpZGViYXIgKGJsdWUgZG90IC8gc3Bpbm5lcikhCiAgICAgICAgICBsZXQgc3Bhd25lZFRvcExpbmsgPSBudWxsOwogICAgICAgICAgaWYgKCFvbkVtcHR5SG9tZSAmJiBlbGFwc2VkID49IDEwICYmICFzdG9wcGluZyAmJiBjdXJUdXJucyA8PSBwcmVTZW5kVHVybkNvdW50KSB7CiAgICAgICAgICAgIGNvbnN0IHRvcExpbmtzID0gZ2V0QWxsU2lkZWJhckNoYXRMaW5rcygpOwogICAgICAgICAgICBpZiAodG9wTGlua3MubGVuZ3RoKSB7CiAgICAgICAgICAgICAgY29uc3QgY2FuZCA9IHRvcExpbmtzWzBdOwogICAgICAgICAgICAgIGNvbnN0IGNhbmRIcmVmID0gY2FuZC5nZXRBdHRyaWJ1dGUoImhyZWYiKSB8fCAiIjsKICAgICAgICAgICAgICBpZiAoY2FuZEhyZWYgJiYgY2FuZEhyZWYgIT09IHdpbmRvdy5sb2NhdGlvbi5wYXRobmFtZSkgewogICAgICAgICAgICAgICAgc3Bhd25lZFRvcExpbmsgPSBjYW5kOwogICAgICAgICAgICAgIH0KICAgICAgICAgICAgfQogICAgICAgICAgfQoKICAgICAgICAgIGlmIChvbkVtcHR5SG9tZSkgewogICAgICAgICAgICBsYXN0UmVib3VuZEF0ID0gRGF0ZS5ub3coKTsKICAgICAgICAgICAgcmVib3VuZEF0dGVtcHRzKys7CiAgICAgICAgICAgIC8vIENhc2UgQTogUHJvbXB0IHRleHQgaXMgc3RpbGwgc3R1Y2sgaW4gY29tcG9zZXIgKFNlbmQgY2xpY2sgd2FzIHN3YWxsb3dlZCBieSBSZWFjdCkgLT4gcmUtc3VibWl0IQogICAgICAgICAgICBjb25zdCBjb21wTm93ID0gZ2V0Q29tcG9zZXJFbCgpOwogICAgICAgICAgICBjb25zdCBjb21wVHh0ID0gY29tcE5vdyA/IChjb21wTm93LmlubmVyVGV4dCB8fCBjb21wTm93LnZhbHVlIHx8ICIiKS50cmltKCkgOiAiIjsKICAgICAgICAgICAgaWYgKGNvbXBUeHQubGVuZ3RoID4gMTUgJiYgcmVib3VuZEF0dGVtcHRzIDw9IDMpIHsKICAgICAgICAgICAgICBzZXRQaWxsKGDwn5OkICR7bGFiZWx9IOKAoiBH4butaSBs4bqhaSB2w6BvIENoYXRHUFQgKGzhuqduICR7cmVib3VuZEF0dGVtcHRzfSkuLi5gLCAi4o+4Iik7CiAgICAgICAgICAgICAgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgbWVzc2FnZTogYMSQYW5nIGLhuqVtIEfhu61pIGzhuqFpIHbDoG8gQ2hhdEdQVCAobOG6p24gJHtyZWJvdW5kQXR0ZW1wdHN9KS4uLmAgfSB9KTsKICAgICAgICAgICAgICBjb25zdCBzYjIgPSBnZXRTZW5kQnV0dG9uKCk7CiAgICAgICAgICAgICAgaWYgKHNiMiAmJiAhc2IyLmRpc2FibGVkKSB7CiAgICAgICAgICAgICAgICBzYjIuY2xpY2soKTsKICAgICAgICAgICAgICB9IGVsc2UgaWYgKGNvbXBOb3cpIHsKICAgICAgICAgICAgICAgIGNvbXBOb3cuZm9jdXMoKTsKICAgICAgICAgICAgICAgIGNvbXBOb3cuZGlzcGF0Y2hFdmVudChuZXcgS2V5Ym9hcmRFdmVudCgia2V5ZG93biIsIHsga2V5OiAiRW50ZXIiLCBjb2RlOiAiRW50ZXIiLCBrZXlDb2RlOiAxMywgd2hpY2g6IDEzLCBidWJibGVzOiB0cnVlLCBjYW5jZWxhYmxlOiB0cnVlIH0pKTsKICAgICAgICAgICAgICB9CiAgICAgICAgICAgICAgYXdhaXQgc2xlZXAoMTIwMCk7CiAgICAgICAgICAgIH0gZWxzZSB7CiAgICAgICAgICAgICAgLy8gQ2FzZSBCOiBQcm9tcHQgV0FTIHNlbnQsIENoYXRHUFQgYm91bmNlZCBVSSBiYWNrIHRvIC8gd2hpbGUgZ2VuZXJhdGluZyBpbiBzaWRlYmFyIC0+IGNsaWNrIHRvcCBjaGF0IQogICAgICAgICAgICAgIHNldFBpbGwoYPCflIQgJHtsYWJlbH0g4oCiIELhu4sgdsSDbmcgcmEgdHJhbmcgY2jhu6csIHThu7EgdsOgbyBs4bqhaSDEkW/huqFuIGNoYXQuLi5gLCAi4o+4Iik7CiAgICAgICAgICAgICAgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgbWVzc2FnZTogYPCflIQgQuG7iyB2xINuZyByYSB0cmFuZyBjaOG7pyDigJQgxJFhbmcgdOG7sSB2w6BvIGzhuqFpIMSRb+G6oW4gY2hhdCAoJHtlbGFwc2VkfXMpLi4uYCB9IH0pOwogICAgICAgICAgICAgIGNvbnN0IHJlam9pbmVkID0gYXdhaXQgdHJ5UmVqb2luQm91bmNlZENoYXQocHJlU2VuZFRvcENoYXRIcmVmKTsKICAgICAgICAgICAgICBpZiAocmVqb2luZWQpIHsKICAgICAgICAgICAgICAgIHByZVNlbmRUdXJuQ291bnQgPSAwOwogICAgICAgICAgICAgICAgc3RvcHBlZFNpbmNlID0gMDsKICAgICAgICAgICAgICAgIGF3YWl0IHNsZWVwKDgwMCk7CiAgICAgICAgICAgICAgfQogICAgICAgICAgICB9CiAgICAgICAgICB9IGVsc2UgaWYgKHNwYXduZWRUb3BMaW5rKSB7CiAgICAgICAgICAgIGxhc3RSZWJvdW5kQXQgPSBEYXRlLm5vdygpOwogICAgICAgICAgICBzZXRQaWxsKGDwn5SEICR7bGFiZWx9IOKAoiDhuqJuaCDEkcOjIHThuqFvIOG7nyBjaGF0IG3hu5tpIHRyw6puIGPDuW5nLCB04buxIG3hu58uLi5gLCAi4o+4Iik7CiAgICAgICAgICAgIGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIG1lc3NhZ2U6IGDwn5SEIFBow6F0IGhp4buHbiDEkW/huqFuIGNoYXQgbeG7m2kgdHLDqm4gY8O5bmcgKGNo4bqlbSB4YW5oKSDigJQgdOG7sSBi4bqlbSB2w6BvIGzhuqV5IOG6o25oICgke2VsYXBzZWR9cykuLi5gIH0gfSk7CiAgICAgICAgICAgIHRyeSB7IHNwYXduZWRUb3BMaW5rLnNjcm9sbEludG9WaWV3KHsgYmxvY2s6ICJuZWFyZXN0IiB9KTsgfSBjYXRjaCAoZSkge30KICAgICAgICAgICAgc3Bhd25lZFRvcExpbmsuY2xpY2soKTsKICAgICAgICAgICAgYXdhaXQgc2xlZXAoOTAwKTsKICAgICAgICAgICAgaWYgKHdpbmRvdy5sb2NhdGlvbi5wYXRobmFtZSAhPT0gKHNwYXduZWRUb3BMaW5rLmdldEF0dHJpYnV0ZSgiaHJlZiIpIHx8ICIiKSkgewogICAgICAgICAgICAgIHNwYXduZWRUb3BMaW5rLmRpc3BhdGNoRXZlbnQobmV3IE1vdXNlRXZlbnQoImNsaWNrIiwgeyBidWJibGVzOiB0cnVlLCBjYW5jZWxhYmxlOiB0cnVlLCB2aWV3OiB3aW5kb3cgfSkpOwogICAgICAgICAgICAgIGF3YWl0IHNsZWVwKDEwMDApOwogICAgICAgICAgICB9CiAgICAgICAgICAgIHByZVNlbmRUdXJuQ291bnQgPSAwOwogICAgICAgICAgICBzdG9wcGVkU2luY2UgPSAwOwogICAgICAgICAgfQogICAgICAgIH0KICAgICAgICBjb25zdCBuZXdlc3QgPSBmaW5kTmV3ZXN0R2VuZXJhdGVkSW1nKHByZVNlbmRJbWdzLCBwcmVTZW5kVHVybkNvdW50KTsKCiAgICAgICAgaWYgKG5ld2VzdCkgewogICAgICAgICAgY29uc3QgbncgPSBuZXdlc3QubmF0dXJhbFdpZHRoIHx8IDA7CiAgICAgICAgICBjb25zdCBuaCA9IG5ld2VzdC5uYXR1cmFsSGVpZ2h0IHx8IDA7CiAgICAgICAgICBpZiAobmV3ZXN0LnNyYyAhPT0gbGFzdENhbmRpZGF0ZVNyYykgewogICAgICAgICAgICBsYXN0Q2FuZGlkYXRlU3JjID0gbmV3ZXN0LnNyYzsKICAgICAgICAgICAgc3RhYmxlU2luY2UgPSBEYXRlLm5vdygpOwogICAgICAgICAgfQogICAgICAgICAgY29uc3Qgc3RhYmxlTXMgPSBEYXRlLm5vdygpIC0gc3RhYmxlU2luY2U7CiAgICAgICAgICAvLyBBY2NlcHQgaW1tZWRpYXRlbHkgMi41cyBhZnRlciBzdG9wLWJ1dHRvbiBkaXNhcHBlYXJzLCBPUiBpZiBoaWdoLXJlcyAoPj0gNTEycHgpIGhhcyBiZWVuIHN0YWJsZSA+PSA2LjVzIQogICAgICAgICAgaWYgKCghc3RvcHBpbmcgJiYgc3RhYmxlTXMgPj0gMjUwMCkgfHwgKG53ID49IDUxMiAmJiBuaCA+PSA1MTIgJiYgc3RhYmxlTXMgPj0gNjUwMCkpIHsKICAgICAgICAgICAgZm91bmRJbWcgPSBuZXdlc3Q7CiAgICAgICAgICAgIGJyZWFrOwogICAgICAgICAgfQogICAgICAgICAgc2V0UGlsbChg4pyoICR7bGFiZWx9IOKAoiDEkMOjIHRo4bqleSDhuqNuaCAoJHtud314JHtuaH0pLCDEkeG7o2kgbsOpdCBo4bqzbi4uLmAsICLij7giKTsKICAgICAgICB9IGVsc2UgewogICAgICAgICAgLy8gQ2hlY2sgaWYgQ2hhdEdQVCBpcyBTVElMTCBkcmF3aW5nIChwcm9ncmVzcyB0ZXh0IG9yIGJsdXJyZWQgcGxhY2Vob2xkZXIpIHNvIHdlIE5FVkVSIGtpbGwgYSBzbG93IGltYWdlIGVhcmx5IQogICAgICAgICAgY29uc3QgdHVybnNOb3cgPSBnZXRBc3Npc3RhbnRUdXJuRWxzKCk7CiAgICAgICAgICBjb25zdCBsYXN0VHVybkVsID0gdHVybnNOb3cubGVuZ3RoID4gcHJlU2VuZFR1cm5Db3VudCA/IHR1cm5zTm93W3R1cm5zTm93Lmxlbmd0aCAtIDFdIDogbnVsbDsKICAgICAgICAgIGNvbnN0IGxhc3RUdXJuVHh0ID0gbGFzdFR1cm5FbCA/IChsYXN0VHVybkVsLmlubmVyVGV4dCB8fCAiIikudHJpbSgpIDogIiI7CiAgICAgICAgICBjb25zdCBsYXN0VHVybkxvdyA9IGxhc3RUdXJuVHh0LnRvTG93ZXJDYXNlKCk7CiAgICAgICAgICBjb25zdCBzdGlsbERyYXdpbmdIaW50ID0KICAgICAgICAgICAgIWxhc3RUdXJuRWwgfHwKICAgICAgICAgICAgbGFzdFR1cm5Mb3cuaW5jbHVkZXMoImNyZWF0aW5nIGltYWdlIikgfHwKICAgICAgICAgICAgbGFzdFR1cm5Mb3cuaW5jbHVkZXMoImdldHRpbmcgc3RhcnRlZCIpIHx8CiAgICAgICAgICAgIGxhc3RUdXJuTG93LmluY2x1ZGVzKCLEkWFuZyB04bqhbyBow6xuaCDhuqNuaCIpIHx8CiAgICAgICAgICAgIGxhc3RUdXJuTG93LmluY2x1ZGVzKCLEkWFuZyB04bqhbyDhuqNuaCIpIHx8CiAgICAgICAgICAgIGxhc3RUdXJuTG93LmluY2x1ZGVzKCJi4bqvdCDEkeG6p3UgdOG6oW8iKSB8fAogICAgICAgICAgICBCb29sZWFuKGxhc3RUdXJuRWwucXVlcnlTZWxlY3RvcignW3JvbGU9InByb2dyZXNzYmFyIl0sIC5hbmltYXRlLXB1bHNlLCAuYW5pbWF0ZS1zcGluLCBbc3R5bGUqPSJibHVyIl0nKSk7CgogICAgICAgICAgLy8gV2FpdCBhdCBsZWFzdCAyMHMgYWZ0ZXIgc3RvcC1idXR0b24gZGlzYXBwZWFycyAoYW5kIGVsYXBzZWQgPiA0NXMpIEFORCBvbmx5IGJyZWFrIGVhcmx5IGlmIE5PVCBzdGlsbCBkcmF3aW5nIQogICAgICAgICAgaWYgKHNhd0dlbmVyYXRpbmcgJiYgIXN0b3BwaW5nICYmICFzdGlsbERyYXdpbmdIaW50ICYmIGVsYXBzZWQgPiA0NSAmJiBzdG9wcGVkU2luY2UgJiYgKERhdGUubm93KCkgLSBzdG9wcGVkU2luY2UgPj0gMjAwMDApKSB7CiAgICAgICAgICAgIGNvbnN0IGxhdGUgPSBmaW5kTmV3ZXN0R2VuZXJhdGVkSW1nKHByZVNlbmRJbWdzLCBwcmVTZW5kVHVybkNvdW50KTsKICAgICAgICAgICAgaWYgKGxhdGUpIHsKICAgICAgICAgICAgICBmb3VuZEltZyA9IGxhdGU7CiAgICAgICAgICAgICAgYnJlYWs7CiAgICAgICAgICAgIH0KICAgICAgICAgICAgYnJlYWs7CiAgICAgICAgICB9CiAgICAgICAgICBzZXRQaWxsKGDinKggJHtsYWJlbH0g4oCiIMSQYW5nIHbhur0gKCR7ZWxhcHNlZH1zKS4uLmAsICLij7giKTsKICAgICAgICB9CgogICAgICAgIC8vIFB1c2ggc3RhZ2UgaGVhcnRiZWF0IGV2ZXJ5IDhzIHNvIEdoZXBDbGlwIFVJIHNob3dzIGxpdmUgc2Vjb25kcyAmIHN0YXlzIPCfn6IgY29ubmVjdGVkIQogICAgICAgIGlmIChEYXRlLm5vdygpIC0gbGFzdFN0YWdlUHVzaCA+PSA4MDAwKSB7CiAgICAgICAgICBsYXN0U3RhZ2VQdXNoID0gRGF0ZS5ub3coKTsKICAgICAgICAgIGJnU2VuZCh7CiAgICAgICAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwKICAgICAgICAgICAgYm9keTogewogICAgICAgICAgICAgIHRhc2tfaWQ6IHRhc2sudGFza19pZCwKICAgICAgICAgICAgICBtZXNzYWdlOiBuZXdlc3QKICAgICAgICAgICAgICAgID8gYMSQw6MgdGjhuqV5IOG6o25oIGvhur90IHF14bqjICgke25ld2VzdC5uYXR1cmFsV2lkdGh9eCR7bmV3ZXN0Lm5hdHVyYWxIZWlnaHR9KSwgxJHhu6NpIGhvw6BuIHThuqV0ICgke2VsYXBzZWR9cykuLi5gCiAgICAgICAgICAgICAgICA6IGBDaGF0R1BUIFBsdXMgxJFhbmcgduG6vSDhuqNuaCAoJHtlbGFwc2VkfXMpLi4uYCwKICAgICAgICAgICAgfSwKICAgICAgICAgIH0pOwogICAgICAgIH0KICAgICAgICBhd2FpdCBzbGVlcCgxMjAwKTsKICAgICAgfQoKICAgICAgaWYgKCFmb3VuZEltZykgewogICAgICAgIGNvbnN0IHR1cm5zRW5kID0gZ2V0QXNzaXN0YW50VHVybkVscygpOwogICAgICAgIGNvbnN0IGxhc3RFbCA9IHR1cm5zRW5kLmxlbmd0aCA+IHByZVNlbmRUdXJuQ291bnQgPyB0dXJuc0VuZFt0dXJuc0VuZC5sZW5ndGggLSAxXSA6IG51bGw7CiAgICAgICAgY29uc3Qgc25pcHBldCA9IGxhc3RFbCA/IChsYXN0RWwuaW5uZXJUZXh0IHx8ICIiKS5yZXBsYWNlKC9ccysvZywgIiAiKS50cmltKCkuc2xpY2UoMCwgMTQwKSA6ICIiOwogICAgICAgIGNvbnN0IGVyck1zZyA9IHNuaXBwZXQKICAgICAgICAgID8gYENoYXRHUFQga2jDtG5nIHRy4bqjIOG6o25oICgke3NuaXBwZXR9KWAKICAgICAgICAgIDogIktow7RuZyBuaOG6rW4gxJHGsOG7o2Mg4bqjbmgga+G6v3QgcXXhuqMgdOG7qyBDaGF0R1BUICho4bq/dCBnaeG7nSBob+G6t2MgdOG7qyBjaOG7kWkpLiI7CiAgICAgICAgYXdhaXQgYmdTZW5kKHsKICAgICAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICAgICAgcGF0aDogIi9hcGkvY2dwdC9lcnJvciIsCiAgICAgICAgICBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgZXJyb3I6IGVyck1zZywgcGF1c2VfcXVldWU6IGZhbHNlLCB3b3JrZXJfaWQ6IFdPUktFUl9JRCB9LAogICAgICAgIH0pOwogICAgICAgIHNldFBpbGwoYOKaoO+4jyAke2xhYmVsfSDigKIgQuG7jyBxdWEsIHNhbmcgdOG6pW0ga+G6vy4uLmAsICLij7giKTsKICAgICAgfSBlbHNlIHsKICAgICAgICBzZXRQaWxsKGDwn5K+ICR7bGFiZWx9IOKAoiDEkGFuZyBsxrB1IOG6o25oIGfhu5FjLi4uYCwgIuKPuCIpOwogICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIG1lc3NhZ2U6ICLEkGFuZyB04bqjaSAmIGzGsHUg4bqjbmggZ+G7kWMgdsOgbyB0aMawIG3hu6VjLi4uIiB9IH0pOwogICAgICAgIGNvbnN0IGRhdGFVcmwgPSBhd2FpdCBleHRyYWN0SW1hZ2VBc0RhdGFVcmwoZm91bmRJbWcpOwogICAgICAgIGNvbnN0IHN1YiA9IGF3YWl0IGJnU2VuZCh7CiAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvc3VibWl0IiwKICAgICAgICAgIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBkYXRhX2I2NDogZGF0YVVybCB9LAogICAgICAgIH0pOwogICAgICAgIGlmICghc3ViIHx8ICFzdWIub2spIHsKICAgICAgICAgIHRocm93IG5ldyBFcnJvcigiTOG7l2kgbMawdSDhuqNuaCB24buBIEdoZXBDbGlwOiAiICsgKHN1YiAmJiAoc3ViLmVycm9yIHx8IChzdWIuZGF0YSAmJiBzdWIuZGF0YS5lcnJvcikpKSk7CiAgICAgICAgfQogICAgICAgIHNldFBpbGwoYOKckyDEkMOjIGzGsHUgJHt0YXNrLmluZGV4ICsgMX0vJHt0YXNrLnRvdGFsfSEgTmdo4buJICR7dGFzay5kZWxheV9zZWN9cy4uLmAsICLij7giKTsKICAgICAgfQoKICAgICAgY29uc3Qgd2FpdE1zID0gTWF0aC5tYXgoMywgdGFzay5kZWxheV9zZWMgfHwgMTApICogMTAwMDsKICAgICAgY29uc3QgdENvb2wgPSBEYXRlLm5vdygpOwogICAgICB3aGlsZSAoRGF0ZS5ub3coKSAtIHRDb29sIDwgd2FpdE1zICYmICFsb2NhbFBhdXNlZCkgewogICAgICAgIGNvbnN0IHJlbSA9IE1hdGguY2VpbCgod2FpdE1zIC0gKERhdGUubm93KCkgLSB0Q29vbCkpIC8gMTAwMCk7CiAgICAgICAgc2V0UGlsbChg4o+zIFhvbmcgJHt0YXNrLmluZGV4ICsgMX0vJHt0YXNrLnRvdGFsfSDigKIgxJDhu6NpICR7cmVtfXMgc2FuZyB04bqlbSBr4bq/Li4uYCwgIuKPuCIpOwogICAgICAgIGF3YWl0IHNsZWVwKDUwMCk7CiAgICAgIH0KICAgIH0gY2F0Y2ggKGVycikgewogICAgICBhd2FpdCBiZ1NlbmQoewogICAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICAgIHBhdGg6ICIvYXBpL2NncHQvZXJyb3IiLAogICAgICAgIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBlcnJvcjogU3RyaW5nKGVyciAmJiBlcnIubWVzc2FnZSA/IGVyci5tZXNzYWdlIDogZXJyKSwgcGF1c2VfcXVldWU6IGZhbHNlLCB3b3JrZXJfaWQ6IFdPUktFUl9JRCB9LAogICAgICB9KTsKICAgICAgc2V0UGlsbChg4pqg77iPIEzhu5dpOiAke1N0cmluZyhlcnIpLnNsaWNlKDAsIDM4KX1gLCAi4o+4Iik7CiAgICAgIGF3YWl0IHNsZWVwKDMwMDApOwogICAgfSBmaW5hbGx5IHsKICAgICAgYnVzeSA9IGZhbHNlOwogICAgfQogIH0KCiAgY29uc3QgV09SS0VSX0lEID0gInRhYl8iICsgTWF0aC5yYW5kb20oKS50b1N0cmluZygzNikuc2xpY2UoMiwgMTApICsgIl8iICsgRGF0ZS5ub3coKS50b1N0cmluZygzNik7CiAgd2luZG93LmFkZEV2ZW50TGlzdGVuZXIoImJlZm9yZXVubG9hZCIsICgpID0+IHsKICAgIHRyeSB7CiAgICAgIG5hdmlnYXRvci5zZW5kQmVhY29uKCJodHRwOi8vMTI3LjAuMC4xOjg3NjUvYXBpL2NncHQvcmVsZWFzZSIsIEpTT04uc3RyaW5naWZ5KHsgd29ya2VyX2lkOiBXT1JLRVJfSUQgfSkpOwogICAgfSBjYXRjaCAoZSkge30KICB9KTsKICAvLyBJbmRlcGVuZGVudCBrZWVwYWxpdmUgaGVhcnRiZWF0IGV2ZXJ5IDRzIOKAlCBrZWVwcyDwn5+iIENvbm5lY3RlZCAmIE1WMyBTZXJ2aWNlIFdvcmtlciBhd2FrZSEKICBzZXRJbnRlcnZhbCgoKSA9PiB7CiAgICBiZ1NlbmQoewogICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgcGF0aDogIi9hcGkvY2dwdC9oZWFydGJlYXQiLAogICAgICBib2R5OiB7IHVybDogd2luZG93LmxvY2F0aW9uLmhyZWYsIHdvcmtlcl9pZDogV09SS0VSX0lELCB2aXNpYmxlOiAhZG9jdW1lbnQuaGlkZGVuLCBlbmdpbmU6ICJjaGF0Z3B0IiB9LAogICAgfSkudGhlbigoaGIpID0+IHsKICAgICAgaWYgKGhiICYmIGhiLm9rICYmIGhiLmRhdGEpIHsKICAgICAgICBjb25uZWN0ZWQgPSB0cnVlOwogICAgICAgIGxvY2FsUGF1c2VkID0gQm9vbGVhbihoYi5kYXRhLnBhdXNlZCk7CiAgICAgIH0gZWxzZSB7CiAgICAgICAgY29ubmVjdGVkID0gZmFsc2U7CiAgICAgIH0KICAgIH0pOwogIH0sIDQwMDApOwoKICBhc3luYyBmdW5jdGlvbiBwb2xsTG9vcCgpIHsKICAgIGVuc3VyZVBpbGwoKTsKICAgIC8vIE9uIGZyZXNoIHBhZ2UgbG9hZC9yZWxvYWQsIGNsZWFubHkgcmVjb3ZlciBhbnkgb3JwaGFuZWQgcnVubmluZyB0YXNrIGZyb20gYmVmb3JlIHJlbG9hZAogICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvcmVjb3ZlciIsIGJvZHk6IHsgd29ya2VyX2lkOiBXT1JLRVJfSUQgfSB9KTsKCiAgICB3aGlsZSAodHJ1ZSkgewogICAgICB0cnkgewogICAgICAgIGlmICghYnVzeSkgewogICAgICAgICAgY29uc3QgaGIgPSBhd2FpdCBiZ1NlbmQoewogICAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgICAgcGF0aDogIi9hcGkvY2dwdC9oZWFydGJlYXQiLAogICAgICAgICAgICBib2R5OiB7IHVybDogd2luZG93LmxvY2F0aW9uLmhyZWYsIHdvcmtlcl9pZDogV09SS0VSX0lELCB2aXNpYmxlOiAhZG9jdW1lbnQuaGlkZGVuLCBlbmdpbmU6ICJjaGF0Z3B0IiB9LAogICAgICAgICAgfSk7CiAgICAgICAgICBpZiAoaGIgJiYgaGIub2sgJiYgaGIuZGF0YSkgewogICAgICAgICAgICBjb25uZWN0ZWQgPSB0cnVlOwogICAgICAgICAgICBjb25zdCBzdCA9IGhiLmRhdGE7CiAgICAgICAgICAgIGxvY2FsUGF1c2VkID0gQm9vbGVhbihzdC5wYXVzZWQpOwogICAgICAgICAgICBpZiAoc3QucnVubmluZyAmJiAhc3QucGF1c2VkICYmIChzdC5lbmdpbmUgfHwgImNoYXRncHQiKSA9PT0gImNoYXRncHQiKSB7CiAgICAgICAgICAgICAgY29uc3QgbmV4dCA9IGF3YWl0IGJnU2VuZCh7CiAgICAgICAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvY2xhaW0iLAogICAgICAgICAgICAgICAgYm9keTogeyB3b3JrZXJfaWQ6IFdPUktFUl9JRCwgdmlzaWJsZTogIWRvY3VtZW50LmhpZGRlbiwgZW5naW5lOiAiY2hhdGdwdCIgfSwKICAgICAgICAgICAgICB9KTsKICAgICAgICAgICAgICBpZiAobmV4dCAmJiBuZXh0Lm9rICYmIG5leHQuZGF0YSAmJiBuZXh0LmRhdGEuYWN0aW9uID09PSAicnVuIikgewogICAgICAgICAgICAgICAgYXdhaXQgcnVuT25lVGFzayhuZXh0LmRhdGEpOwogICAgICAgICAgICAgICAgY29udGludWU7CiAgICAgICAgICAgICAgfSBlbHNlIGlmIChuZXh0ICYmIG5leHQub2sgJiYgbmV4dC5kYXRhICYmIG5leHQuZGF0YS5hY3Rpb24gPT09ICJzdGFuZGJ5IikgewogICAgICAgICAgICAgICAgc2V0UGlsbCgi8J+SpCBOaWNrIGtpYSDEkWFuZyBjaOG6oXkg4oCiIGLhuqVtIOKaoSDEkeG7gyDEkeG7lWkiLCAi4pqhIik7CiAgICAgICAgICAgICAgfQogICAgICAgICAgICB9IGVsc2UgaWYgKHN0LnJ1bm5pbmcgJiYgc3QucGF1c2VkKSB7CiAgICAgICAgICAgICAgc2V0UGlsbChg4o+4IMSQYW5nIHThuqFtIGThu6tuZyAoJHtzdC5jb21wbGV0ZWR9LyR7c3QudG90YWx9KWAsICLilrYiKTsKICAgICAgICAgICAgfSBlbHNlIGlmIChzdC5kb25lICYmIHN0LnRvdGFsID4gMCkgewogICAgICAgICAgICAgIHNldFBpbGwoYOKckyDEkMOjIHhvbmcgJHtzdC5zdWNjZWVkZWR9LyR7c3QudG90YWx9IOG6o25oIWAsICLij7giKTsKICAgICAgICAgICAgfSBlbHNlIHsKICAgICAgICAgICAgICBzZXRQaWxsKCLwn4y/IEdoZXBDbGlwIHYxLjUuMDogxJDDoyBu4buRaSDigKIgU+G6tW4gc8OgbmciLCAi4o+4Iik7CiAgICAgICAgICAgIH0KICAgICAgICAgIH0gZWxzZSB7CiAgICAgICAgICAgIGNvbm5lY3RlZCA9IGZhbHNlOwogICAgICAgICAgICBzZXRQaWxsKCLimqogR2hlcENsaXAgY2jGsGEgYuG6rXQgKHThu7EgdMOsbSA4NzY14oCTODc3MikiLCAi4o+4Iik7CiAgICAgICAgICB9CiAgICAgICAgfQogICAgICB9IGNhdGNoIChlKSB7fQogICAgICBhd2FpdCBzbGVlcChjb25uZWN0ZWQgPyAyMDAwIDogNDAwMCk7CiAgICB9CiAgfQoKICBwb2xsTG9vcCgpOwp9KSgpOwo=")
        f_bytes = _b64.b64decode("Ly8gR2hlcENsaXAg4oCUIEdvb2dsZSBGbG93IChmbG93Lmdvb2dsZS5jb20pIEJhdGNoIEltYWdlIEF1dG9tYXRpb24gQ29udGVudCBTY3JpcHQgKHYxLjUuMCkKLy8gQXV0b21hdGVzOiBjbGljayAnKycgLT4gdXBsb2FkIDEgcHJvZHVjdCBpbWFnZSAtPiAnVGjDqm0gdsOgbyBjw6J1IGzhu4duaCcgLT4gcGFzdGUgcHJvbXB0IC0+IGNsaWNrICfihpInIC0+IHNhdmUgZ2VuZXJhdGVkIGltYWdlIQoKKGZ1bmN0aW9uICgpIHsKICBpZiAod2luZG93Ll9fR0hFUENMSVBfRkxPV19IRUxQRVJfTE9BREVEX18pIHJldHVybjsKICB3aW5kb3cuX19HSEVQQ0xJUF9GTE9XX0hFTFBFUl9MT0FERURfXyA9IHRydWU7CgogIGxldCBidXN5ID0gZmFsc2U7CiAgbGV0IGxvY2FsUGF1c2VkID0gZmFsc2U7CiAgbGV0IGNvbm5lY3RlZCA9IGZhbHNlOwogIGxldCBwaWxsRWwgPSBudWxsOwogIGxldCBwaWxsVGV4dEVsID0gbnVsbDsKICBsZXQgcGlsbEJ0bkVsID0gbnVsbDsKCiAgY29uc3Qgc2xlZXAgPSAobXMpID0+CiAgICBuZXcgUHJvbWlzZSgocmVzb2x2ZSkgPT4gewogICAgICB0cnkgewogICAgICAgIGNocm9tZS5ydW50aW1lLnNlbmRNZXNzYWdlKHsgdHlwZTogIkdIRVBDTElQX1NMRUVQIiwgbXMgfSwgKCkgPT4gewogICAgICAgICAgaWYgKGNocm9tZS5ydW50aW1lLmxhc3RFcnJvcikgc2V0VGltZW91dChyZXNvbHZlLCBtcyk7CiAgICAgICAgICBlbHNlIHJlc29sdmUoKTsKICAgICAgICB9KTsKICAgICAgfSBjYXRjaCAoX2UpIHsKICAgICAgICBzZXRUaW1lb3V0KHJlc29sdmUsIG1zKTsKICAgICAgfQogICAgfSk7CgogIGZ1bmN0aW9uIGJnU2VuZChwYXlsb2FkKSB7CiAgICByZXR1cm4gbmV3IFByb21pc2UoKHJlc29sdmUpID0+IHsKICAgICAgdHJ5IHsKICAgICAgICBjaHJvbWUucnVudGltZS5zZW5kTWVzc2FnZShwYXlsb2FkLCAocmVzcCkgPT4gewogICAgICAgICAgaWYgKGNocm9tZS5ydW50aW1lLmxhc3RFcnJvcikgewogICAgICAgICAgICByZXNvbHZlKHsgb2s6IGZhbHNlLCBlcnJvcjogY2hyb21lLnJ1bnRpbWUubGFzdEVycm9yLm1lc3NhZ2UgfSk7CiAgICAgICAgICB9IGVsc2UgewogICAgICAgICAgICByZXNvbHZlKHJlc3AgfHwgeyBvazogZmFsc2UsIGVycm9yOiAiZW1wdHkgcmVzcG9uc2UiIH0pOwogICAgICAgICAgfQogICAgICAgIH0pOwogICAgICB9IGNhdGNoIChlKSB7CiAgICAgICAgcmVzb2x2ZSh7IG9rOiBmYWxzZSwgZXJyb3I6IFN0cmluZyhlKSB9KTsKICAgICAgfQogICAgfSk7CiAgfQoKICBmdW5jdGlvbiBlbnN1cmVQaWxsKCkgewogICAgaWYgKHBpbGxFbCAmJiBkb2N1bWVudC5ib2R5ICYmIGRvY3VtZW50LmJvZHkuY29udGFpbnMocGlsbEVsKSkgcmV0dXJuOwogICAgaWYgKCFkb2N1bWVudC5ib2R5KSByZXR1cm47CiAgICBwaWxsRWwgPSBkb2N1bWVudC5jcmVhdGVFbGVtZW50KCJkaXYiKTsKICAgIHBpbGxFbC5pZCA9ICJnaGVwY2xpcC1mbG93LXBpbGwiOwogICAgT2JqZWN0LmFzc2lnbihwaWxsRWwuc3R5bGUsIHsKICAgICAgcG9zaXRpb246ICJmaXhlZCIsCiAgICAgIHJpZ2h0OiAiMThweCIsCiAgICAgIHRvcDogIjE0cHgiLAogICAgICB6SW5kZXg6ICI5OTk5OTkiLAogICAgICBkaXNwbGF5OiAiZmxleCIsCiAgICAgIGFsaWduSXRlbXM6ICJjZW50ZXIiLAogICAgICBnYXA6ICI5cHgiLAogICAgICBwYWRkaW5nOiAiN3B4IDEzcHgiLAogICAgICBib3JkZXJSYWRpdXM6ICI5OTlweCIsCiAgICAgIGJhY2tncm91bmQ6ICJyZ2JhKDEzLCAyNSwgMzgsIDAuOTQpIiwKICAgICAgYm9yZGVyOiAiMS41cHggc29saWQgcmdiYSg1NiwgMTg5LCAyNDgsIDAuNjUpIiwKICAgICAgY29sb3I6ICIjZjBmOWZmIiwKICAgICAgZm9udEZhbWlseTogIi1hcHBsZS1zeXN0ZW0sIEJsaW5rTWFjU3lzdGVtRm9udCwgc2Fucy1zZXJpZiIsCiAgICAgIGZvbnRTaXplOiAiMTJweCIsCiAgICAgIGZvbnRXZWlnaHQ6ICI2MDAiLAogICAgICBib3hTaGFkb3c6ICIwIDEwcHggMzBweCByZ2JhKDAsMCwwLDAuNDUpIiwKICAgICAgYmFja2Ryb3BGaWx0ZXI6ICJibHVyKDEwcHgpIiwKICAgIH0pOwogICAgcGlsbFRleHRFbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoInNwYW4iKTsKICAgIHBpbGxUZXh0RWwudGV4dENvbnRlbnQgPSAi8J+MiiBHaGVwQ2xpcCBGbG93IHYxLjUuNDogxJBhbmcga+G6v3QgbuG7kWkuLi4iOwogICAgcGlsbEJ0bkVsID0gZG9jdW1lbnQuY3JlYXRlRWxlbWVudCgiYnV0dG9uIik7CiAgICBwaWxsQnRuRWwudGV4dENvbnRlbnQgPSAi4o+4IjsKICAgIHBpbGxCdG5FbC50aXRsZSA9ICJU4bqhbSBk4burbmcgLyBUaeG6v3AgdOG7pWMgLyDEkOG7lWkgbmljayI7CiAgICBPYmplY3QuYXNzaWduKHBpbGxCdG5FbC5zdHlsZSwgewogICAgICBib3JkZXI6ICIxcHggc29saWQgcmdiYSg1NiwgMTg5LCAyNDgsIDAuNDUpIiwKICAgICAgYmFja2dyb3VuZDogInJnYmEoNTYsIDE4OSwgMjQ4LCAwLjE4KSIsCiAgICAgIGNvbG9yOiAiIzdkZDNmYyIsCiAgICAgIGJvcmRlclJhZGl1czogIjk5OXB4IiwKICAgICAgcGFkZGluZzogIjJweCA4cHgiLAogICAgICBjdXJzb3I6ICJwb2ludGVyIiwKICAgICAgZm9udFNpemU6ICIxMXB4IiwKICAgICAgZm9udFdlaWdodDogIjcwMCIsCiAgICB9KTsKICAgIHBpbGxCdG5FbC5hZGRFdmVudExpc3RlbmVyKCJjbGljayIsIGFzeW5jICgpID0+IHsKICAgICAgaWYgKHBpbGxCdG5FbC50ZXh0Q29udGVudCA9PT0gIuKaoSIpIHsKICAgICAgICBzZXRQaWxsKCLimqEgxJBhbmcgY2h1eeG7g24gc2FuZyBuaWNrIEZsb3cgbsOgeS4uLiIsICLij7giKTsKICAgICAgICBsb2NhbFBhdXNlZCA9IGZhbHNlOwogICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3Rha2VvdmVyIiwgYm9keTogeyB3b3JrZXJfaWQ6IFdPUktFUl9JRCB9IH0pOwogICAgICAgIHJldHVybjsKICAgICAgfQogICAgICBsb2NhbFBhdXNlZCA9ICFsb2NhbFBhdXNlZDsKICAgICAgaWYgKGxvY2FsUGF1c2VkKSB7CiAgICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvcGF1c2UiLCBib2R5OiB7IHJlYXNvbjogIlThuqFtIGThu6tuZyB04burIHRhYiBHb29nbGUgRmxvdyIgfSB9KTsKICAgICAgICBzZXRQaWxsKCLij7ggR2hlcENsaXAgRmxvdzogxJDDoyB04bqhbSBk4burbmciLCAi4pa2Iik7CiAgICAgIH0gZWxzZSB7CiAgICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvcmVzdW1lIiwgYm9keToge30gfSk7CiAgICAgICAgc2V0UGlsbCgi8J+MiiBHaGVwQ2xpcCBGbG93OiDEkMOjIHRp4bq/cCB04bulYy4uLiIsICLij7giKTsKICAgICAgfQogICAgfSk7CiAgICBwaWxsRWwuYXBwZW5kQ2hpbGQocGlsbFRleHRFbCk7CiAgICBwaWxsRWwuYXBwZW5kQ2hpbGQocGlsbEJ0bkVsKTsKICAgIGRvY3VtZW50LmJvZHkuYXBwZW5kQ2hpbGQocGlsbEVsKTsKICB9CgogIGZ1bmN0aW9uIHNldFBpbGwodGV4dCwgYnRuVGV4dCkgewogICAgZW5zdXJlUGlsbCgpOwogICAgaWYgKHBpbGxUZXh0RWwpIHBpbGxUZXh0RWwudGV4dENvbnRlbnQgPSB0ZXh0OwogICAgaWYgKGJ0blRleHQgJiYgcGlsbEJ0bkVsKSBwaWxsQnRuRWwudGV4dENvbnRlbnQgPSBidG5UZXh0OwogIH0KCiAgZnVuY3Rpb24gYmFzZTY0VG9CbG9iKGI2NCwgbWltZSkgewogICAgY29uc3QgYmluID0gYXRvYihiNjQpOwogICAgY29uc3QgYXJyID0gbmV3IFVpbnQ4QXJyYXkoYmluLmxlbmd0aCk7CiAgICBmb3IgKGxldCBpID0gMDsgaSA8IGJpbi5sZW5ndGg7IGkrKykgYXJyW2ldID0gYmluLmNoYXJDb2RlQXQoaSk7CiAgICByZXR1cm4gbmV3IEJsb2IoW2Fycl0sIHsgdHlwZTogbWltZSB9KTsKICB9CgogIGZ1bmN0aW9uIGJsb2JUb0Jhc2U2NChibG9iKSB7CiAgICByZXR1cm4gbmV3IFByb21pc2UoKHJlc29sdmUsIHJlamVjdCkgPT4gewogICAgICBjb25zdCByZWFkZXIgPSBuZXcgRmlsZVJlYWRlcigpOwogICAgICByZWFkZXIub25sb2FkZW5kID0gKCkgPT4gcmVzb2x2ZShTdHJpbmcocmVhZGVyLnJlc3VsdCB8fCAiIikpOwogICAgICByZWFkZXIub25lcnJvciA9IHJlamVjdDsKICAgICAgcmVhZGVyLnJlYWRBc0RhdGFVUkwoYmxvYik7CiAgICB9KTsKICB9CgogIGZ1bmN0aW9uIHF1ZXJ5QWxsRGVlcChzZWxlY3Rvciwgcm9vdCA9IGRvY3VtZW50KSB7CiAgICBjb25zdCBvdXQgPSBbXTsKICAgIGNvbnN0IHdhbGsgPSAobm9kZSkgPT4gewogICAgICBpZiAoIW5vZGUgfHwgIW5vZGUucXVlcnlTZWxlY3RvckFsbCkgcmV0dXJuOwogICAgICB0cnkgewogICAgICAgIG5vZGUucXVlcnlTZWxlY3RvckFsbChzZWxlY3RvcikuZm9yRWFjaCgoZWwpID0+IG91dC5wdXNoKGVsKSk7CiAgICAgIH0gY2F0Y2ggKF9lKSB7fQogICAgICB0cnkgewogICAgICAgIG5vZGUucXVlcnlTZWxlY3RvckFsbCgiKiIpLmZvckVhY2goKGVsKSA9PiB7CiAgICAgICAgICBpZiAoZWwuc2hhZG93Um9vdCkgd2FsayhlbC5zaGFkb3dSb290KTsKICAgICAgICB9KTsKICAgICAgfSBjYXRjaCAoX2UpIHt9CiAgICB9OwogICAgd2Fsayhyb290KTsKICAgIHJldHVybiBvdXQ7CiAgfQoKICBmdW5jdGlvbiBpc1Zpc2libGUoZWwpIHsKICAgIGlmICghZWwpIHJldHVybiBmYWxzZTsKICAgIGNvbnN0IHIgPSBlbC5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgIHJldHVybiByLndpZHRoID4gMCAmJiByLmhlaWdodCA+IDA7CiAgfQoKICBmdW5jdGlvbiBjbGlja0VsKGVsKSB7CiAgICBpZiAoIWVsKSByZXR1cm4gZmFsc2U7CiAgICB0cnkgeyBlbC5zY3JvbGxJbnRvVmlldyh7IGJsb2NrOiAibmVhcmVzdCIgfSk7IH0gY2F0Y2ggKF9lKSB7fQogICAgdHJ5IHsKICAgICAgY29uc3QgciA9IGVsLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICBjb25zdCBjeCA9IHIubGVmdCArIHIud2lkdGggLyAyOwogICAgICBjb25zdCBjeSA9IHIudG9wICsgci5oZWlnaHQgLyAyOwogICAgICBjb25zdCBvcHRzID0geyBidWJibGVzOiB0cnVlLCBjYW5jZWxhYmxlOiB0cnVlLCBjb21wb3NlZDogdHJ1ZSwgdmlldzogd2luZG93LCBjbGllbnRYOiBjeCwgY2xpZW50WTogY3ksIGJ1dHRvbjogMCwgYnV0dG9uczogMSB9OwogICAgICBlbC5mb2N1cyAmJiBlbC5mb2N1cygpOwogICAgICBlbC5kaXNwYXRjaEV2ZW50KG5ldyBQb2ludGVyRXZlbnQoInBvaW50ZXJkb3duIiwgb3B0cykpOwogICAgICBlbC5kaXNwYXRjaEV2ZW50KG5ldyBNb3VzZUV2ZW50KCJtb3VzZWRvd24iLCBvcHRzKSk7CiAgICAgIGVsLmRpc3BhdGNoRXZlbnQobmV3IFBvaW50ZXJFdmVudCgicG9pbnRlcnVwIiwgeyAuLi5vcHRzLCBidXR0b25zOiAwIH0pKTsKICAgICAgZWwuZGlzcGF0Y2hFdmVudChuZXcgTW91c2VFdmVudCgibW91c2V1cCIsIHsgLi4ub3B0cywgYnV0dG9uczogMCB9KSk7CiAgICB9IGNhdGNoIChfZSkge30KICAgIGVsLmNsaWNrKCk7CiAgICByZXR1cm4gdHJ1ZTsKICB9CgogIGZ1bmN0aW9uIGdldFByb21wdElucHV0KCkgewogICAgLy8gUHJlZmVyIHZpc2libGUgdGV4dGFyZWEgb3IgY29udGVudGVkaXRhYmxlIGluIHRoZSBsb3dlciBoYWxmIG9mIHRoZSB2aWV3cG9ydCAoRmxvdydzIGJvdHRvbSBwcm9tcHQgYmFyKQogICAgY29uc3QgY2FuZHMgPSBBcnJheS5mcm9tKAogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCd0ZXh0YXJlYSwgZGl2W2NvbnRlbnRlZGl0YWJsZT0idHJ1ZSJdW3JvbGU9InRleHRib3giXSwgZGl2W2NvbnRlbnRlZGl0YWJsZT0idHJ1ZSJdJykKICAgICkuZmlsdGVyKChlbCkgPT4gewogICAgICBpZiAoIWlzVmlzaWJsZShlbCkpIHJldHVybiBmYWxzZTsKICAgICAgY29uc3QgcGggPSAoKGVsLmdldEF0dHJpYnV0ZSgicGxhY2Vob2xkZXIiKSB8fCAiIikgKyAiICIgKyAoZWwuZ2V0QXR0cmlidXRlKCJhcmlhLWxhYmVsIikgfHwgIiIpKS50b0xvd2VyQ2FzZSgpOwogICAgICBpZiAocGguaW5jbHVkZXMoInTDrG0ga2nhur9tIikgfHwgcGguaW5jbHVkZXMoInNlYXJjaCIpKSByZXR1cm4gZmFsc2U7CiAgICAgIHJldHVybiB0cnVlOwogICAgfSk7CiAgICBpZiAoIWNhbmRzLmxlbmd0aCkgcmV0dXJuIG51bGw7CiAgICAvLyBQcmVmZXIgdGhlIG9uZSBsb3dlc3Qgb24gc2NyZWVuIChwcm9tcHQgY29tcG9zZXIgYmFyKQogICAgY2FuZHMuc29ydCgoYSwgYikgPT4gYi5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKS50b3AgLSBhLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpLnRvcCk7CiAgICByZXR1cm4gY2FuZHNbMF07CiAgfQoKICBmdW5jdGlvbiBnZXRDb21wb3NlckNvbnRhaW5lcihwcm9tcHRFbCkgewogICAgaWYgKCFwcm9tcHRFbCkgcmV0dXJuIGRvY3VtZW50LmJvZHk7CiAgICBsZXQgY3VyID0gcHJvbXB0RWwucGFyZW50RWxlbWVudDsKICAgIGxldCBiZXN0ID0gY3VyIHx8IGRvY3VtZW50LmJvZHk7CiAgICBmb3IgKGxldCBpID0gMDsgaSA8IDggJiYgY3VyICYmIGN1ciAhPT0gZG9jdW1lbnQuYm9keTsgaSsrKSB7CiAgICAgIGNvbnN0IGJ0bnMgPSBjdXIucXVlcnlTZWxlY3RvckFsbCgiYnV0dG9uIik7CiAgICAgIGNvbnN0IGggPSBjdXIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCkuaGVpZ2h0OwogICAgICBpZiAoYnRucy5sZW5ndGggPj0gMiAmJiBoIDwgd2luZG93LmlubmVySGVpZ2h0ICogMC45KSB7CiAgICAgICAgYmVzdCA9IGN1cjsKICAgICAgICBpZiAoYnRucy5sZW5ndGggPj0gMykgcmV0dXJuIGN1cjsKICAgICAgfQogICAgICBjdXIgPSBjdXIucGFyZW50RWxlbWVudDsKICAgIH0KICAgIHJldHVybiBiZXN0OwogIH0KCiAgZnVuY3Rpb24gZmluZEFkZEJ1dHRvbihjb21wb3NlckJveCkgewogICAgY29uc3QgYnRucyA9IEFycmF5LmZyb20oY29tcG9zZXJCb3gucXVlcnlTZWxlY3RvckFsbCgiYnV0dG9uIikpLmZpbHRlcihpc1Zpc2libGUpOwogICAgY29uc3QgYm94UmVjdCA9IGNvbXBvc2VyQm94LmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgLy8gTG9vayBmb3IgJysnIGJ1dHRvbiBvbiB0aGUgbGVmdCBzaWRlIG9mIHRoZSBwcm9tcHQgYmFyCiAgICBmb3IgKGNvbnN0IGIgb2YgYnRucykgewogICAgICBjb25zdCB0eHQgPSAoYi5pbm5lclRleHQgfHwgIiIpLnRyaW0oKS50b0xvd2VyQ2FzZSgpOwogICAgICBjb25zdCBhcmlhID0gKGIuZ2V0QXR0cmlidXRlKCJhcmlhLWxhYmVsIikgfHwgIiIpLnRvTG93ZXJDYXNlKCk7CiAgICAgIGlmICh0eHQgPT09ICIrIiB8fCB0eHQgPT09ICJhZGQiIHx8IGFyaWEuaW5jbHVkZXMoInRow6ptIikgfHwgYXJpYS5pbmNsdWRlcygiYWRkIikgfHwgYXJpYS5pbmNsdWRlcygiYXR0YWNoIikpIHsKICAgICAgICByZXR1cm4gYjsKICAgICAgfQogICAgfQogICAgLy8gRmFsbGJhY2s6IGxlZnQtbW9zdCBib3R0b20gYnV0dG9uIGluc2lkZSBjb21wb3NlckJveAogICAgY29uc3QgbG93ZXJCdG5zID0gYnRucy5maWx0ZXIoKGIpID0+IGIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCkuYm90dG9tID49IGJveFJlY3QuYm90dG9tIC0gNzApOwogICAgaWYgKGxvd2VyQnRucy5sZW5ndGgpIHsKICAgICAgbG93ZXJCdG5zLnNvcnQoKGEsIGIpID0+IGEuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCkubGVmdCAtIGIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCkubGVmdCk7CiAgICAgIHJldHVybiBsb3dlckJ0bnNbMF07CiAgICB9CiAgICByZXR1cm4gbnVsbDsKICB9CgogIGZ1bmN0aW9uIF9pc1doaXRlUm91bmRTZW5kQnRuKGIpIHsKICAgIHRyeSB7CiAgICAgIGNvbnN0IHIgPSBiLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICBpZiAoci53aWR0aCA8IDI0IHx8IHIud2lkdGggPiA3MiB8fCByLmhlaWdodCA8IDI0IHx8IHIuaGVpZ2h0ID4gNzIpIHJldHVybiBmYWxzZTsKICAgICAgY29uc3QgYmcgPSB3aW5kb3cuZ2V0Q29tcHV0ZWRTdHlsZShiKS5iYWNrZ3JvdW5kQ29sb3IgfHwgIiI7CiAgICAgIGNvbnN0IG0gPSBiZy5tYXRjaCgvcmdiYT9cKChcZCspLFxzKihcZCspLFxzKihcZCspLyk7CiAgICAgIGlmIChtICYmIE51bWJlcihtWzFdKSA+PSAyMDAgJiYgTnVtYmVyKG1bMl0pID49IDIwMCAmJiBOdW1iZXIobVszXSkgPj0gMjAwKSByZXR1cm4gdHJ1ZTsKICAgIH0gY2F0Y2ggKF9lKSB7fQogICAgcmV0dXJuIGZhbHNlOwogIH0KCiAgZnVuY3Rpb24gZmluZFNlbmRCdXR0b24oY29tcG9zZXJCb3gpIHsKICAgIGNvbnN0IGlzUm91bmRJY29uQnRuID0gKGIpID0+IHsKICAgICAgY29uc3QgciA9IGIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICAgIHJldHVybiByLndpZHRoID49IDI0ICYmIHIud2lkdGggPD0gNjggJiYgci5oZWlnaHQgPj0gMjQgJiYgci5oZWlnaHQgPD0gNjggJiYgTWF0aC5hYnMoci53aWR0aCAtIHIuaGVpZ2h0KSA8PSAxNDsKICAgIH07CiAgICBjb25zdCBza2lwQnRuID0gKGIpID0+IHsKICAgICAgaWYgKCFpc1Zpc2libGUoYikgfHwgYi5kaXNhYmxlZCB8fCBiLmdldEF0dHJpYnV0ZSgiYXJpYS1kaXNhYmxlZCIpID09PSAidHJ1ZSIpIHJldHVybiB0cnVlOwogICAgICBpZiAoYi5jbG9zZXN0KCIjZ2hlcGNsaXAtZmxvdy1waWxsIikpIHJldHVybiB0cnVlOwogICAgICBjb25zdCB0eHQgPSAoYi5pbm5lclRleHQgfHwgIiIpLnRyaW0oKS50b0xvd2VyQ2FzZSgpOwogICAgICBjb25zdCBhcmlhID0gKGIuZ2V0QXR0cmlidXRlKCJhcmlhLWxhYmVsIikgfHwgIiIpLnRvTG93ZXJDYXNlKCk7CiAgICAgIGlmICh0eHQgPT09ICIrIiB8fCB0eHQgPT09ICJhZGQiIHx8IHR4dCA9PT0gIsOXIiB8fCB0eHQgPT09ICLinJUiIHx8IHR4dCA9PT0gImNsb3NlIikgcmV0dXJuIHRydWU7CiAgICAgIGlmICh0eHQuaW5jbHVkZXMoInRpw6p1IGNodeG6qW4iKSB8fCB0eHQuaW5jbHVkZXMoInN0YW5kYXJkIikgfHwgdHh0LmluY2x1ZGVzKCJ0aMOgbmggcGjhuqduIikgfHwgdHh0LmluY2x1ZGVzKCJpbmdyZWRpZW50IikgfHwgdHh0LmluY2x1ZGVzKCJhc3NldCIpKSByZXR1cm4gdHJ1ZTsKICAgICAgaWYgKGFyaWEuaW5jbHVkZXMoImPDoGkgxJHhurd0IikgfHwgYXJpYS5pbmNsdWRlcygic2V0dGluZyIpIHx8IGFyaWEuaW5jbHVkZXMoIsSRw7NuZyIpIHx8IGFyaWEuaW5jbHVkZXMoImNsb3NlIikpIHJldHVybiB0cnVlOwogICAgICByZXR1cm4gZmFsc2U7CiAgICB9OwoKICAgIGNvbnN0IGFsbENsaWNrYWJsZXMgPSBxdWVyeUFsbERlZXAoImJ1dHRvbiwgW3JvbGU9XCJidXR0b25cIl0sIFt0YWJpbmRleD1cIjBcIl0iKS5maWx0ZXIoaXNWaXNpYmxlKTsKCiAgICAvLyAwLiBTdHJvbmdlc3QgYW5jaG9yOiByb3VuZCBpY29uIGJ1dHRvbiBpbW1lZGlhdGVseSB0byB0aGUgUklHSFQgb2YgIlRpw6p1IGNodeG6qW4iIC8gIlN0YW5kYXJkIiBvbiB0aGUgc2FtZSByb3chCiAgICBjb25zdCBzdGRFbCA9IHF1ZXJ5QWxsRGVlcCgiYnV0dG9uLCBbcm9sZT1cImJ1dHRvblwiXSwgc3BhbiwgZGl2IikuZmluZCgoZWwpID0+IHsKICAgICAgaWYgKCFpc1Zpc2libGUoZWwpKSByZXR1cm4gZmFsc2U7CiAgICAgIGNvbnN0IHIgPSBlbC5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgaWYgKHIudG9wIDwgd2luZG93LmlubmVySGVpZ2h0ICogMC40IHx8IHIud2lkdGggPiAyMjAgfHwgci5oZWlnaHQgPiA2MCkgcmV0dXJuIGZhbHNlOwogICAgICBjb25zdCB0ID0gKGVsLmlubmVyVGV4dCB8fCAiIikudHJpbSgpLnRvTG93ZXJDYXNlKCk7CiAgICAgIHJldHVybiB0ID09PSAidGnDqnUgY2h14bqpbiIgfHwgdC5zdGFydHNXaXRoKCJ0acOqdSBjaHXhuqluIikgfHwgdCA9PT0gInN0YW5kYXJkIiB8fCB0LnN0YXJ0c1dpdGgoInN0YW5kYXJkIik7CiAgICB9KTsKICAgIGlmIChzdGRFbCkgewogICAgICBjb25zdCBzciA9IHN0ZEVsLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICBjb25zdCByaWdodE5laWdoYm9ycyA9IGFsbENsaWNrYWJsZXMuZmlsdGVyKChiKSA9PiB7CiAgICAgICAgaWYgKGIgPT09IHN0ZEVsIHx8IHNraXBCdG4oYikgfHwgIWlzUm91bmRJY29uQnRuKGIpKSByZXR1cm4gZmFsc2U7CiAgICAgICAgY29uc3QgciA9IGIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICAgICAgcmV0dXJuIE1hdGguYWJzKChyLnRvcCArIHIuaGVpZ2h0IC8gMikgLSAoc3IudG9wICsgc3IuaGVpZ2h0IC8gMikpIDwgMzIgJiYgci5sZWZ0ID49IHNyLnJpZ2h0IC0gOCAmJiByLmxlZnQgPD0gc3IucmlnaHQgKyAxMTA7CiAgICAgIH0pOwogICAgICBpZiAocmlnaHROZWlnaGJvcnMubGVuZ3RoKSB7CiAgICAgICAgcmlnaHROZWlnaGJvcnMuc29ydCgoYSwgYikgPT4gYS5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKS5sZWZ0IC0gYi5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKS5sZWZ0KTsKICAgICAgICByZXR1cm4gcmlnaHROZWlnaGJvcnNbMF07CiAgICAgIH0KICAgIH0KCiAgICAvLyAxLiBBbnkgcm91bmQgYnJpZ2h0LXdoaXRlIGJ1dHRvbiBpbiB0aGUgbG93ZXIgaGFsZiBvZiB0aGUgdmlld3BvcnQgKHRoZSB3aGl0ZSDihpIgY2lyY2xlISkKICAgIGNvbnN0IHdoaXRlUm91bmQgPSBhbGxDbGlja2FibGVzLmZpbHRlcigoYikgPT4gewogICAgICBpZiAoc2tpcEJ0bihiKSB8fCAhaXNSb3VuZEljb25CdG4oYikpIHJldHVybiBmYWxzZTsKICAgICAgY29uc3QgciA9IGIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICAgIHJldHVybiByLnRvcCA+PSB3aW5kb3cuaW5uZXJIZWlnaHQgKiAwLjQgJiYgX2lzV2hpdGVSb3VuZFNlbmRCdG4oYik7CiAgICB9KTsKICAgIGlmICh3aGl0ZVJvdW5kLmxlbmd0aCkgewogICAgICB3aGl0ZVJvdW5kLnNvcnQoKGEsIGIpID0+IChiLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpLmJvdHRvbSAtIGEuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCkuYm90dG9tKSB8fCAoYi5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKS5yaWdodCAtIGEuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCkucmlnaHQpKTsKICAgICAgcmV0dXJuIHdoaXRlUm91bmRbMF07CiAgICB9CgogICAgLy8gMi4gU2VtYW50aWMgbWF0Y2ggZm9yIGFycm93X2ZvcndhcmQgLyBzZW5kIC8gZ2VuZXJhdGUgLyBjcmVhdGUgKE9OTFkgcm91bmQvY29tcGFjdCBidXR0b25zLCBuZXZlciB3aWRlIHRleHQgdGFicyEpCiAgICBjb25zdCBsb3dlclJvdW5kID0gYWxsQ2xpY2thYmxlcy5maWx0ZXIoKGIpID0+IHsKICAgICAgaWYgKHNraXBCdG4oYikgfHwgIWlzUm91bmRJY29uQnRuKGIpKSByZXR1cm4gZmFsc2U7CiAgICAgIGNvbnN0IHIgPSBiLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICByZXR1cm4gci50b3AgPj0gd2luZG93LmlubmVySGVpZ2h0ICogMC40ICYmIHIucmlnaHQgPj0gd2luZG93LmlubmVyV2lkdGggKiAwLjM1OwogICAgfSk7CiAgICBmb3IgKGNvbnN0IGIgb2YgbG93ZXJSb3VuZCkgewogICAgICBjb25zdCB0eHQgPSAoYi5pbm5lclRleHQgfHwgIiIpLnRyaW0oKS50b0xvd2VyQ2FzZSgpOwogICAgICBjb25zdCBhcmlhID0gKGIuZ2V0QXR0cmlidXRlKCJhcmlhLWxhYmVsIikgfHwgIiIpLnRvTG93ZXJDYXNlKCk7CiAgICAgIGlmICgKICAgICAgICB0eHQgPT09ICJhcnJvd19mb3J3YXJkIiB8fAogICAgICAgIHR4dCA9PT0gIuKGkiIgfHwKICAgICAgICBhcmlhLmluY2x1ZGVzKCJn4butaSIpIHx8CiAgICAgICAgYXJpYS5pbmNsdWRlcygic2VuZCIpIHx8CiAgICAgICAgYXJpYS5pbmNsdWRlcygidOG6oW8iKSB8fAogICAgICAgIGFyaWEuaW5jbHVkZXMoImNyZWF0ZSIpIHx8CiAgICAgICAgYXJpYS5pbmNsdWRlcygiZ2VuZXJhdGUiKSB8fAogICAgICAgIGFyaWEuaW5jbHVkZXMoInN1Ym1pdCIpCiAgICAgICkgewogICAgICAgIHJldHVybiBiOwogICAgICB9CiAgICB9CgogICAgLy8gMy4gRmFsbGJhY2s6IHJpZ2h0LW1vc3QgYm90dG9tIHJvdW5kIGljb24gYnV0dG9uIGluIGxvd2VyIGhhbGYgb2Ygc2NyZWVuCiAgICBpZiAobG93ZXJSb3VuZC5sZW5ndGgpIHsKICAgICAgbG93ZXJSb3VuZC5zb3J0KChhLCBiKSA9PiAoYi5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKS5yaWdodCAtIGEuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCkucmlnaHQpIHx8IChiLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpLmJvdHRvbSAtIGEuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCkuYm90dG9tKSk7CiAgICAgIHJldHVybiBsb3dlclJvdW5kWzBdOwogICAgfQogICAgcmV0dXJuIG51bGw7CiAgfQoKICBmdW5jdGlvbiBmaW5kQnV0dG9uQnlUZXh0KHBhdHRlcm5zKSB7CiAgICBjb25zdCBlbHMgPSBBcnJheS5mcm9tKGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJ2J1dHRvbiwgW3JvbGU9ImJ1dHRvbiJdJykpLmZpbHRlcihpc1Zpc2libGUpOwogICAgZm9yIChjb25zdCBlbCBvZiBlbHMpIHsKICAgICAgY29uc3QgdCA9IChlbC5pbm5lclRleHQgfHwgZWwudGV4dENvbnRlbnQgfHwgIiIpLnJlcGxhY2UoL1xzKy9nLCAiICIpLnRyaW0oKS50b0xvd2VyQ2FzZSgpOwogICAgICBjb25zdCBhID0gKGVsLmdldEF0dHJpYnV0ZSgiYXJpYS1sYWJlbCIpIHx8ICIiKS50b0xvd2VyQ2FzZSgpOwogICAgICBmb3IgKGNvbnN0IHBhdCBvZiBwYXR0ZXJucykgewogICAgICAgIGlmICh0LmluY2x1ZGVzKHBhdCkgfHwgYS5pbmNsdWRlcyhwYXQpKSByZXR1cm4gZWw7CiAgICAgIH0KICAgIH0KICAgIHJldHVybiBudWxsOwogIH0KCiAgYXN5bmMgZnVuY3Rpb24gY2xlYXJMZWZ0b3ZlckF0dGFjaG1lbnRzKGNvbXBvc2VyQm94KSB7CiAgICAvLyBJZiBwcm9tcHQgYm94IGhhcyBhbiBleGlzdGluZyBhdHRhY2hlZCB0aHVtYm5haWwgKyBjbGVhci9jbG9zZSBidXR0b24sIGNsZWFyIGl0IGNsZWFubHkKICAgIGNvbnN0IGltZ3MgPSBBcnJheS5mcm9tKGNvbXBvc2VyQm94LnF1ZXJ5U2VsZWN0b3JBbGwoImltZyIpKS5maWx0ZXIoKGltKSA9PiB7CiAgICAgIGNvbnN0IHIgPSBpbS5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgcmV0dXJuIHIud2lkdGggPj0gMjggJiYgci53aWR0aCA8PSAxMjAgJiYgci5oZWlnaHQgPj0gMjggJiYgci5oZWlnaHQgPD0gMTIwOwogICAgfSk7CiAgICBpZiAoIWltZ3MubGVuZ3RoKSByZXR1cm47CiAgICBjb25zdCBjbG9zZUJ0bnMgPSBBcnJheS5mcm9tKGNvbXBvc2VyQm94LnF1ZXJ5U2VsZWN0b3JBbGwoImJ1dHRvbiIpKS5maWx0ZXIoKGIpID0+IHsKICAgICAgaWYgKCFpc1Zpc2libGUoYikpIHJldHVybiBmYWxzZTsKICAgICAgY29uc3QgdCA9IChiLmlubmVyVGV4dCB8fCAiIikudHJpbSgpLnRvTG93ZXJDYXNlKCk7CiAgICAgIGNvbnN0IGEgPSAoYi5nZXRBdHRyaWJ1dGUoImFyaWEtbGFiZWwiKSB8fCAiIikudG9Mb3dlckNhc2UoKTsKICAgICAgcmV0dXJuIHQgPT09ICLDlyIgfHwgdCA9PT0gIuKclSIgfHwgdCA9PT0gImNsb3NlIiB8fCBhLmluY2x1ZGVzKCJ4w7NhIikgfHwgYS5pbmNsdWRlcygieG/DoSIpIHx8IGEuaW5jbHVkZXMoInJlbW92ZSIpIHx8IGEuaW5jbHVkZXMoImNsZWFyIikgfHwgYS5pbmNsdWRlcygixJHDs25nIik7CiAgICB9KTsKICAgIGZvciAoY29uc3QgY2Igb2YgY2xvc2VCdG5zLnNsaWNlKDAsIDMpKSB7CiAgICAgIGNiLmNsaWNrKCk7CiAgICAgIGF3YWl0IHNsZWVwKDMwMCk7CiAgICB9CiAgfQoKICBmdW5jdGlvbiBzZXRQcm9tcHRUZXh0KGlucHV0RWwsIHRleHQpIHsKICAgIGlucHV0RWwuZm9jdXMoKTsKICAgIGlmIChpbnB1dEVsLnRhZ05hbWUgPT09ICJURVhUQVJFQSIgfHwgaW5wdXRFbC50YWdOYW1lID09PSAiSU5QVVQiKSB7CiAgICAgIGNvbnN0IHByb3RvID0gaW5wdXRFbC50YWdOYW1lID09PSAiVEVYVEFSRUEiID8gd2luZG93LkhUTUxUZXh0QXJlYUVsZW1lbnQucHJvdG90eXBlIDogd2luZG93LkhUTUxJbnB1dEVsZW1lbnQucHJvdG90eXBlOwogICAgICBjb25zdCBzZXR0ZXIgPSBPYmplY3QuZ2V0T3duUHJvcGVydHlEZXNjcmlwdG9yKHByb3RvLCAidmFsdWUiKS5zZXQ7CiAgICAgIHNldHRlci5jYWxsKGlucHV0RWwsIHRleHQpOwogICAgICBpbnB1dEVsLmRpc3BhdGNoRXZlbnQobmV3IEV2ZW50KCJpbnB1dCIsIHsgYnViYmxlczogdHJ1ZSB9KSk7CiAgICAgIGlucHV0RWwuZGlzcGF0Y2hFdmVudChuZXcgRXZlbnQoImNoYW5nZSIsIHsgYnViYmxlczogdHJ1ZSB9KSk7CiAgICAgIHJldHVybjsKICAgIH0KICAgIHRyeSB7CiAgICAgIGNvbnN0IHNlbCA9IHdpbmRvdy5nZXRTZWxlY3Rpb24oKTsKICAgICAgY29uc3QgcmFuZ2UgPSBkb2N1bWVudC5jcmVhdGVSYW5nZSgpOwogICAgICByYW5nZS5zZWxlY3ROb2RlQ29udGVudHMoaW5wdXRFbCk7CiAgICAgIHNlbC5yZW1vdmVBbGxSYW5nZXMoKTsKICAgICAgc2VsLmFkZFJhbmdlKHJhbmdlKTsKICAgICAgZG9jdW1lbnQuZXhlY0NvbW1hbmQoImRlbGV0ZSIsIGZhbHNlKTsKICAgICAgY29uc3Qgb2sgPSBkb2N1bWVudC5leGVjQ29tbWFuZCgiaW5zZXJ0VGV4dCIsIGZhbHNlLCB0ZXh0KTsKICAgICAgaWYgKG9rICYmIChpbnB1dEVsLmlubmVyVGV4dCB8fCAiIikudHJpbSgpLmxlbmd0aCA+PSBNYXRoLm1pbigxMCwgdGV4dC5sZW5ndGgpKSB7CiAgICAgICAgaW5wdXRFbC5kaXNwYXRjaEV2ZW50KG5ldyBFdmVudCgiaW5wdXQiLCB7IGJ1YmJsZXM6IHRydWUgfSkpOwogICAgICAgIHJldHVybjsKICAgICAgfQogICAgfSBjYXRjaCAoX2UpIHt9CiAgICBpbnB1dEVsLnRleHRDb250ZW50ID0gdGV4dDsKICAgIGlucHV0RWwuZGlzcGF0Y2hFdmVudChuZXcgSW5wdXRFdmVudCgiaW5wdXQiLCB7IGJ1YmJsZXM6IHRydWUsIGlucHV0VHlwZTogImluc2VydFRleHQiLCBkYXRhOiB0ZXh0IH0pKTsKICB9CgogIGZ1bmN0aW9uIGlzR2FsbGVyeUdlbmVyYXRlZEltZyhpbWcsIGNvbXBvc2VyQm94KSB7CiAgICBpZiAoIWltZyB8fCAhaW1nLnNyYykgcmV0dXJuIGZhbHNlOwogICAgY29uc3Qgc3JjID0gaW1nLnNyYzsKICAgIGlmIChzcmMuc3RhcnRzV2l0aCgiZGF0YTppbWFnZS9zdmciKSB8fCBzcmMuaW5jbHVkZXMoImZhdmljb24iKSB8fCBzcmMuaW5jbHVkZXMoImF2YXRhciIpIHx8IHNyYy5pbmNsdWRlcygiZ29vZ2xldXNlcmNvbnRlbnQuY29tL2EvIikpIHsKICAgICAgcmV0dXJuIGZhbHNlOwogICAgfQogICAgaWYgKGNvbXBvc2VyQm94ICYmIGNvbXBvc2VyQm94LmNvbnRhaW5zKGltZykpIHJldHVybiBmYWxzZTsKICAgIGlmIChpbWcuY2xvc2VzdCgibmF2IikgfHwgaW1nLmNsb3Nlc3QoImFzaWRlIikgfHwgaW1nLmNsb3Nlc3QoJ1tyb2xlPSJkaWFsb2ciXScpKSByZXR1cm4gZmFsc2U7CiAgICBjb25zdCByID0gaW1nLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgLy8gTXVzdCBiZSBhIHJlYWwgZ2FsbGVyeSBjYXJkIGltYWdlIChub3QgYSBzbWFsbCA0MHB4IHNpZGViYXIgaWNvbikKICAgIGlmIChyLndpZHRoIDwgMTEwIHx8IHIuaGVpZ2h0IDwgMTEwKSByZXR1cm4gZmFsc2U7CiAgICBjb25zdCBudyA9IGltZy5uYXR1cmFsV2lkdGggfHwgMDsKICAgIGNvbnN0IG5oID0gaW1nLm5hdHVyYWxIZWlnaHQgfHwgMDsKICAgIGlmIChudyA8IDMwMCB8fCBuaCA8IDMwMCkgcmV0dXJuIGZhbHNlOwogICAgY29uc3QgY3MgPSB3aW5kb3cuZ2V0Q29tcHV0ZWRTdHlsZShpbWcpOwogICAgaWYgKGNzICYmIGNzLmZpbHRlciAmJiBjcy5maWx0ZXIuaW5jbHVkZXMoImJsdXIiKSkgcmV0dXJuIGZhbHNlOwogICAgcmV0dXJuIHRydWU7CiAgfQoKICBmdW5jdGlvbiBzbmFwc2hvdEdhbGxlcnlJbWdTcmNzKGNvbXBvc2VyQm94KSB7CiAgICBjb25zdCBzZXQgPSBuZXcgU2V0KCk7CiAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCJpbWciKS5mb3JFYWNoKChpbWcpID0+IHsKICAgICAgaWYgKGltZy5zcmMpIHNldC5hZGQoaW1nLnNyYyk7CiAgICB9KTsKICAgIHJldHVybiBzZXQ7CiAgfQoKICBmdW5jdGlvbiBmaW5kTmV3ZXN0Rmxvd0ltZyhwcmVTZW5kU3JjcywgY29tcG9zZXJCb3gpIHsKICAgIGNvbnN0IGZyZXNoID0gW107CiAgICBmb3IgKGNvbnN0IGltZyBvZiBkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCJpbWciKSkgewogICAgICBpZiAoIWltZy5jb21wbGV0ZSkgY29udGludWU7CiAgICAgIGlmICghaXNHYWxsZXJ5R2VuZXJhdGVkSW1nKGltZywgY29tcG9zZXJCb3gpKSBjb250aW51ZTsKICAgICAgaWYgKHByZVNlbmRTcmNzLmhhcyhpbWcuc3JjKSkgY29udGludWU7CiAgICAgIGZyZXNoLnB1c2goaW1nKTsKICAgIH0KICAgIGlmICghZnJlc2gubGVuZ3RoKSByZXR1cm4gbnVsbDsKICAgIC8vIFByZWZlciBsYXJnZXN0IG5hdHVyYWwgcmVzb2x1dGlvbjsgdGllLWJyZWFrIGJ5IHRvcC1sZWZ0LW1vc3QgY2FyZCAobmV3ZXN0IGluIEZsb3cncyAnSMO0bSBuYXknIGdyaWQhKQogICAgZnJlc2guc29ydCgoYSwgYikgPT4gewogICAgICBjb25zdCBhcmVhRGlmZiA9IChiLm5hdHVyYWxXaWR0aCAqIGIubmF0dXJhbEhlaWdodCkgLSAoYS5uYXR1cmFsV2lkdGggKiBhLm5hdHVyYWxIZWlnaHQpOwogICAgICBpZiAoTWF0aC5hYnMoYXJlYURpZmYpID4gNTAwMDApIHJldHVybiBhcmVhRGlmZjsKICAgICAgY29uc3QgcmEgPSBhLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICBjb25zdCByYiA9IGIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICAgIHJldHVybiAocmEudG9wIC0gcmIudG9wKSB8fCAocmEubGVmdCAtIHJiLmxlZnQpOwogICAgfSk7CiAgICByZXR1cm4gZnJlc2hbMF07CiAgfQoKICBhc3luYyBmdW5jdGlvbiBleHRyYWN0SW1hZ2VBc0RhdGFVcmwoaW1nKSB7CiAgICBjb25zdCBzcmMgPSBpbWcuc3JjOwogICAgaWYgKHNyYy5zdGFydHNXaXRoKCJibG9iOiIpIHx8IHNyYy5zdGFydHNXaXRoKCJodHRwczovL2Zsb3cuZ29vZ2xlLmNvbS8iKSkgewogICAgICB0cnkgewogICAgICAgIGNvbnN0IHIgPSBhd2FpdCBmZXRjaChzcmMsIHsgY3JlZGVudGlhbHM6ICJpbmNsdWRlIiB9KTsKICAgICAgICBpZiAoci5vaykgewogICAgICAgICAgY29uc3QgYmxvYiA9IGF3YWl0IHIuYmxvYigpOwogICAgICAgICAgaWYgKGJsb2Iuc2l6ZSA+IDQwOTYpIHJldHVybiBhd2FpdCBibG9iVG9CYXNlNjQoYmxvYik7CiAgICAgICAgfQogICAgICB9IGNhdGNoIChfZSkge30KICAgIH0KICAgIGlmIChzcmMuc3RhcnRzV2l0aCgiaHR0cHM6Ly8iKSkgewogICAgICBjb25zdCByID0gYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0ZFVENIX0VYVEVSTkFMX0lNRyIsIHVybDogc3JjIH0pOwogICAgICBpZiAociAmJiByLm9rICYmIHIuYjY0ICYmIHIuYjY0Lmxlbmd0aCA+IDQwMDApIHsKICAgICAgICByZXR1cm4gYGRhdGE6JHtyLm1pbWUgfHwgImltYWdlL3BuZyJ9O2Jhc2U2NCwke3IuYjY0fWA7CiAgICAgIH0KICAgIH0KICAgIHRyeSB7CiAgICAgIGNvbnN0IGMgPSBkb2N1bWVudC5jcmVhdGVFbGVtZW50KCJjYW52YXMiKTsKICAgICAgYy53aWR0aCA9IGltZy5uYXR1cmFsV2lkdGggfHwgaW1nLndpZHRoOwogICAgICBjLmhlaWdodCA9IGltZy5uYXR1cmFsSGVpZ2h0IHx8IGltZy5oZWlnaHQ7CiAgICAgIGNvbnN0IGN0eCA9IGMuZ2V0Q29udGV4dCgiMmQiKTsKICAgICAgY3R4LmRyYXdJbWFnZShpbWcsIDAsIDApOwogICAgICBjb25zdCBkdSA9IGMudG9EYXRhVVJMKCJpbWFnZS9wbmciKTsKICAgICAgaWYgKGR1ICYmIGR1Lmxlbmd0aCA+IDQwMDApIHJldHVybiBkdTsKICAgIH0gY2F0Y2ggKF9lKSB7fQogICAgdGhyb3cgbmV3IEVycm9yKCJLaMO0bmcgdHLDrWNoIMSRxrDhu6NjIGThu68gbGnhu4d1IOG6o25oIHThu6sgR29vZ2xlIEZsb3cuIik7CiAgfQoKICBmdW5jdGlvbiBkZXRlY3RGbG93QmxvY2soKSB7CiAgICBjb25zdCB0eHQgPSAoZG9jdW1lbnQuYm9keSAmJiBkb2N1bWVudC5ib2R5LmlubmVyVGV4dCkgPyBkb2N1bWVudC5ib2R5LmlubmVyVGV4dC5zbGljZSgwLCAzNTAwKS50b0xvd2VyQ2FzZSgpIDogIiI7CiAgICBpZiAodHh0LmluY2x1ZGVzKCLEkcOjIGTDuW5nIGjhur90IHTDrW4gZOG7pW5nIikgfHwgdHh0LmluY2x1ZGVzKCJvdXQgb2YgY3JlZGl0cyIpIHx8IHR4dC5pbmNsdWRlcygibm8gY3JlZGl0cyByZW1haW5pbmciKSkgewogICAgICByZXR1cm4gIlTDoGkga2hv4bqjbiBHb29nbGUgRmxvdyDEkcOjIGjhur90IHTDrW4gZOG7pW5nIEFJIOKAlCBow6N5IMSR4buVaSBuaWNrIEZsb3cgcuG7k2kgYuG6pW0gVGnhur9wIHThu6VjLiI7CiAgICB9CiAgICByZXR1cm4gbnVsbDsKICB9CgogIGFzeW5jIGZ1bmN0aW9uIHVwbG9hZEFuZEF0dGFjaEZsb3dJbWFnZShmaWxlLCBjb21wb3NlckJveCkgewogICAgLy8gU3RlcCAxOiBDbGljayAnKycgYnV0dG9uIHRvIG9wZW4gbWVkaWEgcGlja2VyIHBvcHVwCiAgICBjb25zdCBhZGRCdG4gPSBmaW5kQWRkQnV0dG9uKGNvbXBvc2VyQm94KTsKICAgIGlmICghYWRkQnRuKSB0aHJvdyBuZXcgRXJyb3IoIktow7RuZyB0w6xtIHRo4bqleSBuw7p0ICcrJyB0cm9uZyBraHVuZyBuaOG6rXAgR29vZ2xlIEZsb3cuIik7CiAgICBjbGlja0VsKGFkZEJ0bik7CiAgICBhd2FpdCBzbGVlcCg4MDApOwoKICAgIC8vIFN0ZXAgMjogRmluZCA8aW5wdXQgdHlwZT0iZmlsZSI+IChHb29nbGUgRmxvdyBtb3VudHMgaXQgaW5zaWRlIHRoZSBwaWNrZXIgcG9wdXAgb3IgYm9keSkKICAgIGxldCBmaWxlSW5wdXQgPSBBcnJheS5mcm9tKGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJ2lucHV0W3R5cGU9ImZpbGUiXScpKS5maW5kKChlbCkgPT4gIWVsLmRpc2FibGVkKSB8fCBudWxsOwogICAgaWYgKCFmaWxlSW5wdXQpIHsKICAgICAgLy8gV2FpdCBicmllZmx5IGluIGNhc2UgcG9wdXAgbW91bnRzIGlucHV0IGxhemlseQogICAgICBmb3IgKGxldCBpID0gMDsgaSA8IDYgJiYgIWZpbGVJbnB1dDsgaSsrKSB7CiAgICAgICAgYXdhaXQgc2xlZXAoMzAwKTsKICAgICAgICBmaWxlSW5wdXQgPSBBcnJheS5mcm9tKGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJ2lucHV0W3R5cGU9ImZpbGUiXScpKS5maW5kKChlbCkgPT4gIWVsLmRpc2FibGVkKSB8fCBudWxsOwogICAgICB9CiAgICB9CgogICAgaWYgKGZpbGVJbnB1dCkgewogICAgICBjb25zdCBkdCA9IG5ldyBEYXRhVHJhbnNmZXIoKTsKICAgICAgZHQuaXRlbXMuYWRkKGZpbGUpOwogICAgICBmaWxlSW5wdXQuZmlsZXMgPSBkdC5maWxlczsKICAgICAgZmlsZUlucHV0LmRpc3BhdGNoRXZlbnQobmV3IEV2ZW50KCJpbnB1dCIsIHsgYnViYmxlczogdHJ1ZSB9KSk7CiAgICAgIGZpbGVJbnB1dC5kaXNwYXRjaEV2ZW50KG5ldyBFdmVudCgiY2hhbmdlIiwgeyBidWJibGVzOiB0cnVlIH0pKTsKICAgIH0gZWxzZSB7CiAgICAgIC8vIEZhbGxiYWNrOiBwYXN0ZSBpbWFnZSBkaXJlY3RseSBpbnRvIHByb21wdCBpbnB1dAogICAgICBjb25zdCBwRWwgPSBnZXRQcm9tcHRJbnB1dCgpOwogICAgICBpZiAocEVsKSB7CiAgICAgICAgcEVsLmZvY3VzKCk7CiAgICAgICAgY29uc3QgZHQgPSBuZXcgRGF0YVRyYW5zZmVyKCk7CiAgICAgICAgZHQuaXRlbXMuYWRkKGZpbGUpOwogICAgICAgIHBFbC5kaXNwYXRjaEV2ZW50KG5ldyBDbGlwYm9hcmRFdmVudCgicGFzdGUiLCB7IGJ1YmJsZXM6IHRydWUsIGNhbmNlbGFibGU6IHRydWUsIGNsaXBib2FyZERhdGE6IGR0IH0pKTsKICAgICAgfSBlbHNlIHsKICAgICAgICB0aHJvdyBuZXcgRXJyb3IoIktow7RuZyB0w6xtIHRo4bqleSDDtCB04bqjaSDhuqNuaCAoaW5wdXQgZmlsZSkgdHLDqm4gR29vZ2xlIEZsb3cuIik7CiAgICAgIH0KICAgIH0KCiAgICAvLyBTdGVwIDM6IFdhaXQgdXAgdG8gMjBzIGZvciB1cGxvYWQgdG8gZmluaXNoICYgJ1Row6ptIHbDoG8gY8OidSBs4buHbmgnIC8gJ0FkZCB0byBwcm9tcHQnIGJ1dHRvbiB0byBiZWNvbWUgcmVhZHkKICAgIGNvbnN0IHQwID0gRGF0ZS5ub3coKTsKICAgIGxldCBjbGlja2VkQWRkVG9Qcm9tcHQgPSBmYWxzZTsKICAgIHdoaWxlIChEYXRlLm5vdygpIC0gdDAgPCAyMDAwMCkgewogICAgICBhd2FpdCBzbGVlcCg3MDApOwogICAgICBjb25zdCBhZGRQcm9tcHRCdG4gPSBmaW5kQnV0dG9uQnlUZXh0KFsidGjDqm0gdsOgbyBjw6J1IGzhu4duaCIsICJhZGQgdG8gcHJvbXB0Il0pOwogICAgICBpZiAoYWRkUHJvbXB0QnRuICYmICFhZGRQcm9tcHRCdG4uZGlzYWJsZWQpIHsKICAgICAgICAvLyBBbHNvIGVuc3VyZSB0aGUgdXBsb2FkZWQgZmlsZW5hbWUgb3IgcHJldmlldyBoYXMgYXBwZWFyZWQKICAgICAgICBjb25zdCBwcmV2aWV3UmVhZHkgPSBCb29sZWFuKAogICAgICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcignW3JvbGU9ImRpYWxvZyJdIGltZywgW2NsYXNzKj0icHJldmlldyJdIGltZywgW2NsYXNzKj0iZGlhbG9nIl0gaW1nJykgfHwKICAgICAgICAgIChEYXRlLm5vdygpIC0gdDAgPj0gMjUwMCkKICAgICAgICApOwogICAgICAgIGlmIChwcmV2aWV3UmVhZHkpIHsKICAgICAgICAgIGF3YWl0IHNsZWVwKDQwMCk7CiAgICAgICAgICBjbGlja0VsKGFkZFByb21wdEJ0bik7CiAgICAgICAgICBjbGlja2VkQWRkVG9Qcm9tcHQgPSB0cnVlOwogICAgICAgICAgYnJlYWs7CiAgICAgICAgfQogICAgICB9CiAgICAgIC8vIElmIGltYWdlIGFscmVhZHkgYXR0YWNoZWQgZGlyZWN0bHkgaW50byBjb21wb3NlckJveCAodmlhIHBhc3RlIGZhbGxiYWNrKSwgd2UncmUgZG9uZSEKICAgICAgY29uc3QgYXR0YWNoZWRUaHVtYiA9IEFycmF5LmZyb20oY29tcG9zZXJCb3gucXVlcnlTZWxlY3RvckFsbCgiaW1nIikpLnNvbWUoKGltKSA9PiB7CiAgICAgICAgY29uc3QgciA9IGltLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICAgIHJldHVybiByLndpZHRoID49IDI4ICYmIHIud2lkdGggPD0gMTIwICYmIHIuaGVpZ2h0ID49IDI4ICYmIHIuaGVpZ2h0IDw9IDEyMDsKICAgICAgfSk7CiAgICAgIGlmIChhdHRhY2hlZFRodW1iICYmICFmaW5kQnV0dG9uQnlUZXh0KFsidGjDqm0gdsOgbyBjw6J1IGzhu4duaCIsICJhZGQgdG8gcHJvbXB0Il0pKSB7CiAgICAgICAgY2xpY2tlZEFkZFRvUHJvbXB0ID0gdHJ1ZTsKICAgICAgICBicmVhazsKICAgICAgfQogICAgfQoKICAgIGlmICghY2xpY2tlZEFkZFRvUHJvbXB0KSB7CiAgICAgIHRocm93IG5ldyBFcnJvcigiS2jDtG5nIGLhuqVtIMSRxrDhu6NjIG7DunQgJ1Row6ptIHbDoG8gY8OidSBs4buHbmgnIHNhdSBraGkgdOG6o2kg4bqjbmggbMOqbiBHb29nbGUgRmxvdy4iKTsKICAgIH0KICAgIGF3YWl0IHNsZWVwKDkwMCk7CiAgfQoKICBhc3luYyBmdW5jdGlvbiBydW5PbmVUYXNrKHRhc2spIHsKICAgIGJ1c3kgPSB0cnVlOwogICAgY29uc3QgbGFiZWwgPSBgWyR7dGFzay5pbmRleCArIDF9LyR7dGFzay50b3RhbH1dICR7dGFzay5pbWFnZV9uYW1lLnNsaWNlKDAsIDIyKX1gOwoKICAgIHRyeSB7CiAgICAgIGNvbnN0IGJsb2NrZWQgPSBkZXRlY3RGbG93QmxvY2soKTsKICAgICAgaWYgKGJsb2NrZWQpIHsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9lcnJvciIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBlcnJvcjogYmxvY2tlZCwgcGF1c2VfcXVldWU6IHRydWUsIHdvcmtlcl9pZDogV09SS0VSX0lEIH0gfSk7CiAgICAgICAgc2V0UGlsbCgi4o+4IEdvb2dsZSBGbG93IGjhur90IHTDrW4gZOG7pW5nIiwgIuKWtiIpOwogICAgICAgIHJldHVybjsKICAgICAgfQoKICAgICAgY29uc3QgcHJvbXB0SW5wdXQgPSBnZXRQcm9tcHRJbnB1dCgpOwogICAgICBpZiAoIXByb21wdElucHV0KSB7CiAgICAgICAgYXdhaXQgYmdTZW5kKHsKICAgICAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICAgICAgcGF0aDogIi9hcGkvY2dwdC9lcnJvciIsCiAgICAgICAgICBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgZXJyb3I6ICJDaMawYSB0aOG6pXkgw7Qgbmjhuq1wIEdvb2dsZSBGbG93IChow6N5IG3hu58gc+G6tW4gMSBk4buxIMOhbiB0csOqbiBmbG93Lmdvb2dsZS5jb20pLiIsIHBhdXNlX3F1ZXVlOiB0cnVlLCB3b3JrZXJfaWQ6IFdPUktFUl9JRCB9LAogICAgICAgIH0pOwogICAgICAgIHNldFBpbGwoIuKPuCBIw6N5IG3hu58gZOG7sSDDoW4gR29vZ2xlIEZsb3ciLCAi4pa2Iik7CiAgICAgICAgcmV0dXJuOwogICAgICB9CgogICAgICBjb25zdCBjb21wb3NlckJveCA9IGdldENvbXBvc2VyQ29udGFpbmVyKHByb21wdElucHV0KTsKICAgICAgYXdhaXQgY2xlYXJMZWZ0b3ZlckF0dGFjaG1lbnRzKGNvbXBvc2VyQm94KTsKCiAgICAgIHNldFBpbGwoYPCfk6QgJHtsYWJlbH0g4oCiIFThuqNpIOG6o25oIGzDqm4gRmxvdy4uLmAsICLij7giKTsKICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgbWVzc2FnZTogIsSQYW5nIHThuqNpIOG6o25oIHPhuqNuIHBo4bqpbSBsw6puIEdvb2dsZSBGbG93Li4uIiB9IH0pOwoKICAgICAgY29uc3QgaW1nUmVzcCA9IGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9GRVRDSF9JTlBVVF9JTUFHRSIsIHBhdGg6IHRhc2suaW1hZ2VfcGF0aCB9KTsKICAgICAgaWYgKCFpbWdSZXNwIHx8ICFpbWdSZXNwLm9rIHx8ICFpbWdSZXNwLmI2NCkgewogICAgICAgIHRocm93IG5ldyBFcnJvcigiS2jDtG5nIMSR4buNYyDEkcaw4bujYyBmaWxlIOG6o25oIGfhu5FjOiAiICsgKGltZ1Jlc3AgJiYgaW1nUmVzcC5lcnJvcikpOwogICAgICB9CiAgICAgIGNvbnN0IGJsb2IgPSBiYXNlNjRUb0Jsb2IoaW1nUmVzcC5iNjQsIGltZ1Jlc3AubWltZSB8fCAiaW1hZ2UvanBlZyIpOwogICAgICBjb25zdCBmaWxlID0gbmV3IEZpbGUoW2Jsb2JdLCB0YXNrLmltYWdlX25hbWUsIHsgdHlwZTogaW1nUmVzcC5taW1lIHx8ICJpbWFnZS9qcGVnIiB9KTsKCiAgICAgIGF3YWl0IHVwbG9hZEFuZEF0dGFjaEZsb3dJbWFnZShmaWxlLCBjb21wb3NlckJveCk7CgogICAgICAvLyBSZS1xdWVyeSBwcm9tcHQgaW5wdXQgYWZ0ZXIgYXR0YWNoaW5nIGltYWdlCiAgICAgIGNvbnN0IGFjdGl2ZUlucHV0ID0gZ2V0UHJvbXB0SW5wdXQoKSB8fCBwcm9tcHRJbnB1dDsKICAgICAgY29uc3QgYWN0aXZlQm94ID0gZ2V0Q29tcG9zZXJDb250YWluZXIoYWN0aXZlSW5wdXQpOwogICAgICBzZXRQcm9tcHRUZXh0KGFjdGl2ZUlucHV0LCB0YXNrLnByb21wdCk7CiAgICAgIGF3YWl0IHNsZWVwKDcwMCk7CgogICAgICAvLyBTbmFwc2hvdCBBTEwgZXhpc3RpbmcgaW1ncyBSSUdIVCBCRUZPUkUgU2VuZCAoZXhjbHVkZXMgdGhlIHVwbG9hZGVkIHByb2R1Y3QgaW1hZ2UgaW4gJ0jDtG0gbmF5JyEpCiAgICAgIGNvbnN0IHByZVNlbmRTcmNzID0gc25hcHNob3RHYWxsZXJ5SW1nU3JjcyhhY3RpdmVCb3gpOwoKICAgICAgc2V0UGlsbChg4pyoICR7bGFiZWx9IOKAoiBGbG93IMSRYW5nIHbhur0g4bqjbmguLi5gLCAi4o+4Iik7CiAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIG1lc3NhZ2U6ICJHb29nbGUgRmxvdyDEkWFuZyB24bq9IOG6o25oLi4uIiB9IH0pOwoKICAgICAgY29uc3Qgc2VuZEJ0biA9IGZpbmRTZW5kQnV0dG9uKGFjdGl2ZUJveCk7CiAgICAgIGxldCBsYXN0U2VuZERpYWcgPSAibm8tYnRuIjsKICAgICAgaWYgKHNlbmRCdG4gJiYgIXNlbmRCdG4uZGlzYWJsZWQpIHsKICAgICAgICBjb25zdCByID0gc2VuZEJ0bi5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgICBjb25zdCBiVGFnID0gKHNlbmRCdG4uZ2V0QXR0cmlidXRlKCJhcmlhLWxhYmVsIikgfHwgc2VuZEJ0bi5pbm5lclRleHQgfHwgc2VuZEJ0bi50YWdOYW1lIHx8ICIiKS5yZXBsYWNlKC9ccysvZywgIiAiKS50cmltKCkuc2xpY2UoMCwgMjIpOwogICAgICAgIGxhc3RTZW5kRGlhZyA9IGBidG49JHtzZW5kQnRuLnRhZ05hbWV9OiR7YlRhZ31AJHtNYXRoLnJvdW5kKHIubGVmdCl9LCR7TWF0aC5yb3VuZChyLnRvcCl9YDsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9zdGFnZSIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBtZXNzYWdlOiBgR29vZ2xlIEZsb3cgxJFhbmcgduG6vSAoJHtsYXN0U2VuZERpYWd9KS4uLmAgfSB9KTsKICAgICAgICBzZW5kQnRuLmZvY3VzICYmIHNlbmRCdG4uZm9jdXMoKTsKICAgICAgICBzZW5kQnRuLmNsaWNrKCk7CiAgICAgIH0gZWxzZSB7CiAgICAgICAgbGFzdFNlbmREaWFnID0gImVudGVyLWZhbGxiYWNrIjsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9zdGFnZSIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBtZXNzYWdlOiAiR29vZ2xlIEZsb3cgxJFhbmcgZ+G7rWkgYuG6sW5nIHBow61tIEVudGVyLi4uIiB9IH0pOwogICAgICAgIGFjdGl2ZUlucHV0LmZvY3VzKCk7CiAgICAgICAgYWN0aXZlSW5wdXQuZGlzcGF0Y2hFdmVudChuZXcgS2V5Ym9hcmRFdmVudCgia2V5ZG93biIsIHsga2V5OiAiRW50ZXIiLCBjb2RlOiAiRW50ZXIiLCBrZXlDb2RlOiAxMywgd2hpY2g6IDEzLCBidWJibGVzOiB0cnVlLCBjYW5jZWxhYmxlOiB0cnVlIH0pKTsKICAgICAgICBhY3RpdmVJbnB1dC5kaXNwYXRjaEV2ZW50KG5ldyBLZXlib2FyZEV2ZW50KCJrZXl1cCIsIHsga2V5OiAiRW50ZXIiLCBjb2RlOiAiRW50ZXIiLCBrZXlDb2RlOiAxMywgd2hpY2g6IDEzLCBidWJibGVzOiB0cnVlLCBjYW5jZWxhYmxlOiB0cnVlIH0pKTsKICAgICAgfQoKICAgICAgYXdhaXQgc2xlZXAoMzAwMCk7CiAgICAgIGNvbnN0IHRTdGFydCA9IERhdGUubm93KCk7CiAgICAgIGNvbnN0IG1heEdlbk1zID0gMTgwMDAwOwogICAgICBsZXQgZm91bmRJbWcgPSBudWxsOwogICAgICBsZXQgbGFzdFNyYyA9ICIiOwogICAgICBsZXQgc3RhYmxlU2luY2UgPSAwOwogICAgICBsZXQgbGFzdFN0YWdlUHVzaCA9IDA7CiAgICAgIGxldCByZXNlbmRUcmllcyA9IDA7CgogICAgICB3aGlsZSAoRGF0ZS5ub3coKSAtIHRTdGFydCA8IG1heEdlbk1zKSB7CiAgICAgICAgaWYgKGxvY2FsUGF1c2VkKSByZXR1cm47CiAgICAgICAgY29uc3QgZWxhcHNlZCA9IE1hdGgucm91bmQoKERhdGUubm93KCkgLSB0U3RhcnQpIC8gMTAwMCk7CgogICAgICAgIC8vIFJldHJ5IHNlbmQgaWYgcHJvbXB0IHRleHQgaXMgc3RpbGwgc2l0dGluZyB1bi1zZW50IGluIHRoZSBib3gKICAgICAgICBpZiAoZWxhcHNlZCA+PSA1ICYmIGVsYXBzZWQgPD0gMTggJiYgcmVzZW5kVHJpZXMgPCAyKSB7CiAgICAgICAgICBjb25zdCBpbnBOb3cgPSBnZXRQcm9tcHRJbnB1dCgpOwogICAgICAgICAgY29uc3QgY3VyVHh0ID0gaW5wTm93ID8gKGlucE5vdy52YWx1ZSB8fCBpbnBOb3cuaW5uZXJUZXh0IHx8ICIiKS50cmltKCkgOiAiIjsKICAgICAgICAgIGlmIChjdXJUeHQubGVuZ3RoID4gMjApIHsKICAgICAgICAgICAgcmVzZW5kVHJpZXMrKzsKICAgICAgICAgICAgY29uc3Qgc2IyID0gZmluZFNlbmRCdXR0b24oZ2V0Q29tcG9zZXJDb250YWluZXIoaW5wTm93KSk7CiAgICAgICAgICAgIGlmIChzYjIgJiYgIXNiMi5kaXNhYmxlZCkgY2xpY2tFbChzYjIpOwogICAgICAgICAgICBpbnBOb3cuZm9jdXMoKTsKICAgICAgICAgICAgaW5wTm93LmRpc3BhdGNoRXZlbnQobmV3IEtleWJvYXJkRXZlbnQoImtleWRvd24iLCB7IGtleTogIkVudGVyIiwgY29kZTogIkVudGVyIiwga2V5Q29kZTogMTMsIHdoaWNoOiAxMywgYnViYmxlczogdHJ1ZSwgY2FuY2VsYWJsZTogdHJ1ZSB9KSk7CiAgICAgICAgICAgIGF3YWl0IHNsZWVwKDIwMDApOwogICAgICAgICAgICBjb250aW51ZTsKICAgICAgICAgIH0KICAgICAgICB9CgogICAgICAgIGNvbnN0IG5ld2VzdCA9IGZpbmROZXdlc3RGbG93SW1nKHByZVNlbmRTcmNzLCBhY3RpdmVCb3gpOwogICAgICAgIGlmIChuZXdlc3QpIHsKICAgICAgICAgIGlmIChuZXdlc3Quc3JjICE9PSBsYXN0U3JjKSB7CiAgICAgICAgICAgIGxhc3RTcmMgPSBuZXdlc3Quc3JjOwogICAgICAgICAgICBzdGFibGVTaW5jZSA9IERhdGUubm93KCk7CiAgICAgICAgICB9CiAgICAgICAgICBpZiAoRGF0ZS5ub3coKSAtIHN0YWJsZVNpbmNlID49IDI4MDApIHsKICAgICAgICAgICAgZm91bmRJbWcgPSBuZXdlc3Q7CiAgICAgICAgICAgIGJyZWFrOwogICAgICAgICAgfQogICAgICAgICAgc2V0UGlsbChg4pyoICR7bGFiZWx9IOKAoiDEkMOjIHRo4bqleSDhuqNuaCAoJHtuZXdlc3QubmF0dXJhbFdpZHRofXgke25ld2VzdC5uYXR1cmFsSGVpZ2h0fSkuLi5gLCAi4o+4Iik7CiAgICAgICAgfSBlbHNlIHsKICAgICAgICAgIHNldFBpbGwoYPCfjIogJHtsYWJlbH0g4oCiIEZsb3cgxJFhbmcgduG6vSAoJHtlbGFwc2VkfXMpLi4uYCwgIuKPuCIpOwogICAgICAgIH0KCiAgICAgICAgaWYgKERhdGUubm93KCkgLSBsYXN0U3RhZ2VQdXNoID49IDYwMDApIHsKICAgICAgICAgIGxhc3RTdGFnZVB1c2ggPSBEYXRlLm5vdygpOwogICAgICAgICAgYmdTZW5kKHsKICAgICAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLAogICAgICAgICAgICBib2R5OiB7CiAgICAgICAgICAgICAgdGFza19pZDogdGFzay50YXNrX2lkLAogICAgICAgICAgICAgIG1lc3NhZ2U6IG5ld2VzdAogICAgICAgICAgICAgICAgPyBgR29vZ2xlIEZsb3cgxJHDoyB24bq9IHhvbmcgKCR7bmV3ZXN0Lm5hdHVyYWxXaWR0aH14JHtuZXdlc3QubmF0dXJhbEhlaWdodH0pLCDEkWFuZyBsxrB1Li4uYAogICAgICAgICAgICAgICAgOiBgR29vZ2xlIEZsb3cgxJFhbmcgduG6vSAoJHtlbGFwc2VkfXMg4oCiICR7bGFzdFNlbmREaWFnfSkuLi5gLAogICAgICAgICAgICB9LAogICAgICAgICAgfSk7CiAgICAgICAgfQogICAgICAgIGF3YWl0IHNsZWVwKDEyMDApOwogICAgICB9CgogICAgICBpZiAoIWZvdW5kSW1nKSB7CiAgICAgICAgYXdhaXQgYmdTZW5kKHsKICAgICAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICAgICAgcGF0aDogIi9hcGkvY2dwdC9lcnJvciIsCiAgICAgICAgICBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgZXJyb3I6ICJLaMO0bmcgbmjhuq1uIMSRxrDhu6NjIOG6o25oIGvhur90IHF14bqjIHThu6sgR29vZ2xlIEZsb3cgKGjhur90IGdp4budIGhv4bq3YyBi4buLIHThu6sgY2jhu5FpKS4iLCBwYXVzZV9xdWV1ZTogZmFsc2UsIHdvcmtlcl9pZDogV09SS0VSX0lEIH0sCiAgICAgICAgfSk7CiAgICAgICAgc2V0UGlsbChg4pqg77iPICR7bGFiZWx9IOKAoiBC4buPIHF1YSwgc2FuZyB04bqlbSBr4bq/Li4uYCwgIuKPuCIpOwogICAgICB9IGVsc2UgewogICAgICAgIHNldFBpbGwoYPCfkr4gJHtsYWJlbH0g4oCiIMSQYW5nIGzGsHUg4bqjbmggMUsuLi5gLCAi4o+4Iik7CiAgICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgbWVzc2FnZTogIsSQYW5nIHThuqNpICYgbMawdSDhuqNuaCB04burIEdvb2dsZSBGbG93Li4uIiB9IH0pOwogICAgICAgIGNvbnN0IGRhdGFVcmwgPSBhd2FpdCBleHRyYWN0SW1hZ2VBc0RhdGFVcmwoZm91bmRJbWcpOwogICAgICAgIGNvbnN0IHN1YiA9IGF3YWl0IGJnU2VuZCh7CiAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvc3VibWl0IiwKICAgICAgICAgIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBkYXRhX2I2NDogZGF0YVVybCB9LAogICAgICAgIH0pOwogICAgICAgIGlmICghc3ViIHx8ICFzdWIub2spIHsKICAgICAgICAgIHRocm93IG5ldyBFcnJvcigiTOG7l2kgbMawdSDhuqNuaCB24buBIEdoZXBDbGlwOiAiICsgKHN1YiAmJiAoc3ViLmVycm9yIHx8IChzdWIuZGF0YSAmJiBzdWIuZGF0YS5lcnJvcikpKSk7CiAgICAgICAgfQogICAgICAgIHNldFBpbGwoYOKckyDEkMOjIGzGsHUgJHt0YXNrLmluZGV4ICsgMX0vJHt0YXNrLnRvdGFsfSEgTmdo4buJICR7dGFzay5kZWxheV9zZWN9cy4uLmAsICLij7giKTsKICAgICAgfQoKICAgICAgY29uc3Qgd2FpdE1zID0gTWF0aC5tYXgoMywgdGFzay5kZWxheV9zZWMgfHwgOCkgKiAxMDAwOwogICAgICBjb25zdCB0Q29vbCA9IERhdGUubm93KCk7CiAgICAgIHdoaWxlIChEYXRlLm5vdygpIC0gdENvb2wgPCB3YWl0TXMgJiYgIWxvY2FsUGF1c2VkKSB7CiAgICAgICAgY29uc3QgcmVtID0gTWF0aC5jZWlsKCh3YWl0TXMgLSAoRGF0ZS5ub3coKSAtIHRDb29sKSkgLyAxMDAwKTsKICAgICAgICBzZXRQaWxsKGDij7MgWG9uZyAke3Rhc2suaW5kZXggKyAxfS8ke3Rhc2sudG90YWx9IOKAoiDEkOG7o2kgJHtyZW19cyBzYW5nIHThuqVtIGvhur8uLi5gLCAi4o+4Iik7CiAgICAgICAgYXdhaXQgc2xlZXAoNTAwKTsKICAgICAgfQogICAgfSBjYXRjaCAoZXJyKSB7CiAgICAgIGF3YWl0IGJnU2VuZCh7CiAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgcGF0aDogIi9hcGkvY2dwdC9lcnJvciIsCiAgICAgICAgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIGVycm9yOiBTdHJpbmcoZXJyICYmIGVyci5tZXNzYWdlID8gZXJyLm1lc3NhZ2UgOiBlcnIpLCBwYXVzZV9xdWV1ZTogZmFsc2UsIHdvcmtlcl9pZDogV09SS0VSX0lEIH0sCiAgICAgIH0pOwogICAgICBzZXRQaWxsKGDimqDvuI8gTOG7l2kgRmxvdzogJHtTdHJpbmcoZXJyKS5zbGljZSgwLCAzNil9YCwgIuKPuCIpOwogICAgICBhd2FpdCBzbGVlcCgyNTAwKTsKICAgIH0gZmluYWxseSB7CiAgICAgIGJ1c3kgPSBmYWxzZTsKICAgIH0KICB9CgogIGNvbnN0IFdPUktFUl9JRCA9ICJmbG93XyIgKyBNYXRoLnJhbmRvbSgpLnRvU3RyaW5nKDM2KS5zbGljZSgyLCAxMCkgKyAiXyIgKyBEYXRlLm5vdygpLnRvU3RyaW5nKDM2KTsKICB3aW5kb3cuYWRkRXZlbnRMaXN0ZW5lcigiYmVmb3JldW5sb2FkIiwgKCkgPT4gewogICAgdHJ5IHsKICAgICAgbmF2aWdhdG9yLnNlbmRCZWFjb24oImh0dHA6Ly8xMjcuMC4wLjE6ODc2NS9hcGkvY2dwdC9yZWxlYXNlIiwgSlNPTi5zdHJpbmdpZnkoeyB3b3JrZXJfaWQ6IFdPUktFUl9JRCB9KSk7CiAgICB9IGNhdGNoIChfZSkge30KICB9KTsKCiAgc2V0SW50ZXJ2YWwoKCkgPT4gewogICAgYmdTZW5kKHsKICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgIHBhdGg6ICIvYXBpL2NncHQvaGVhcnRiZWF0IiwKICAgICAgYm9keTogeyB1cmw6IHdpbmRvdy5sb2NhdGlvbi5ocmVmLCB3b3JrZXJfaWQ6IFdPUktFUl9JRCwgdmlzaWJsZTogIWRvY3VtZW50LmhpZGRlbiwgZW5naW5lOiAiZmxvdyIgfSwKICAgIH0pLnRoZW4oKGhiKSA9PiB7CiAgICAgIGlmIChoYiAmJiBoYi5vayAmJiBoYi5kYXRhKSB7CiAgICAgICAgY29ubmVjdGVkID0gdHJ1ZTsKICAgICAgICBsb2NhbFBhdXNlZCA9IEJvb2xlYW4oaGIuZGF0YS5wYXVzZWQpOwogICAgICB9IGVsc2UgewogICAgICAgIGNvbm5lY3RlZCA9IGZhbHNlOwogICAgICB9CiAgICB9KTsKICB9LCA0MDAwKTsKCiAgYXN5bmMgZnVuY3Rpb24gcG9sbExvb3AoKSB7CiAgICBlbnN1cmVQaWxsKCk7CiAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9yZWNvdmVyIiwgYm9keTogeyB3b3JrZXJfaWQ6IFdPUktFUl9JRCB9IH0pOwoKICAgIHdoaWxlICh0cnVlKSB7CiAgICAgIHRyeSB7CiAgICAgICAgaWYgKCFidXN5KSB7CiAgICAgICAgICBjb25zdCBoYiA9IGF3YWl0IGJnU2VuZCh7CiAgICAgICAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L2hlYXJ0YmVhdCIsCiAgICAgICAgICAgIGJvZHk6IHsgdXJsOiB3aW5kb3cubG9jYXRpb24uaHJlZiwgd29ya2VyX2lkOiBXT1JLRVJfSUQsIHZpc2libGU6ICFkb2N1bWVudC5oaWRkZW4sIGVuZ2luZTogImZsb3ciIH0sCiAgICAgICAgICB9KTsKICAgICAgICAgIGlmIChoYiAmJiBoYi5vayAmJiBoYi5kYXRhKSB7CiAgICAgICAgICAgIGNvbm5lY3RlZCA9IHRydWU7CiAgICAgICAgICAgIGNvbnN0IHN0ID0gaGIuZGF0YTsKICAgICAgICAgICAgbG9jYWxQYXVzZWQgPSBCb29sZWFuKHN0LnBhdXNlZCk7CiAgICAgICAgICAgIGlmIChzdC5ydW5uaW5nICYmICFzdC5wYXVzZWQgJiYgc3QuZW5naW5lID09PSAiZmxvdyIpIHsKICAgICAgICAgICAgICBjb25zdCBuZXh0ID0gYXdhaXQgYmdTZW5kKHsKICAgICAgICAgICAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICAgICAgICAgICAgcGF0aDogIi9hcGkvY2dwdC9jbGFpbSIsCiAgICAgICAgICAgICAgICBib2R5OiB7IHdvcmtlcl9pZDogV09SS0VSX0lELCB2aXNpYmxlOiAhZG9jdW1lbnQuaGlkZGVuLCBlbmdpbmU6ICJmbG93IiB9LAogICAgICAgICAgICAgIH0pOwogICAgICAgICAgICAgIGlmIChuZXh0ICYmIG5leHQub2sgJiYgbmV4dC5kYXRhICYmIG5leHQuZGF0YS5hY3Rpb24gPT09ICJydW4iKSB7CiAgICAgICAgICAgICAgICBhd2FpdCBydW5PbmVUYXNrKG5leHQuZGF0YSk7CiAgICAgICAgICAgICAgICBjb250aW51ZTsKICAgICAgICAgICAgICB9IGVsc2UgaWYgKG5leHQgJiYgbmV4dC5vayAmJiBuZXh0LmRhdGEgJiYgbmV4dC5kYXRhLmFjdGlvbiA9PT0gInN0YW5kYnkiKSB7CiAgICAgICAgICAgICAgICBzZXRQaWxsKCLwn5KkIFRhYiBGbG93IGtpYSDEkWFuZyBjaOG6oXkg4oCiIGLhuqVtIOKaoSDEkeG7gyDEkeG7lWkiLCAi4pqhIik7CiAgICAgICAgICAgICAgfQogICAgICAgICAgICB9IGVsc2UgaWYgKHN0LnJ1bm5pbmcgJiYgc3QucGF1c2VkICYmIHN0LmVuZ2luZSA9PT0gImZsb3ciKSB7CiAgICAgICAgICAgICAgc2V0UGlsbChg4o+4IEZsb3cgdOG6oW0gZOG7q25nICgke3N0LmNvbXBsZXRlZH0vJHtzdC50b3RhbH0pYCwgIuKWtiIpOwogICAgICAgICAgICB9IGVsc2UgaWYgKHN0LmRvbmUgJiYgc3QudG90YWwgPiAwICYmIHN0LmVuZ2luZSA9PT0gImZsb3ciKSB7CiAgICAgICAgICAgICAgc2V0UGlsbChg4pyTIEZsb3cgxJHDoyB4b25nICR7c3Quc3VjY2VlZGVkfS8ke3N0LnRvdGFsfSDhuqNuaCFgLCAi4o+4Iik7CiAgICAgICAgICAgIH0gZWxzZSB7CiAgICAgICAgICAgICAgc2V0UGlsbCgi8J+MiiBHaGVwQ2xpcCBGbG93IHYxLjUuNDogxJDDoyBu4buRaSDigKIgU+G6tW4gc8OgbmciLCAi4o+4Iik7CiAgICAgICAgICAgIH0KICAgICAgICAgIH0gZWxzZSB7CiAgICAgICAgICAgIGNvbm5lY3RlZCA9IGZhbHNlOwogICAgICAgICAgICBzZXRQaWxsKCLimqogR2hlcENsaXAgY2jGsGEgYuG6rXQgKHThu7EgdMOsbSA4NzY14oCTODc3MikiLCAi4o+4Iik7CiAgICAgICAgICB9CiAgICAgICAgfQogICAgICB9IGNhdGNoIChfZSkge30KICAgICAgYXdhaXQgc2xlZXAoY29ubmVjdGVkID8gMjAwMCA6IDQwMDApOwogICAgfQogIH0KCiAgcG9sbExvb3AoKTsKfSkoKTsK")
        m_bytes = _b64.b64decode("ewogICJtYW5pZmVzdF92ZXJzaW9uIjogMywKICAibmFtZSI6ICJHaGVwQ2xpcCDigJQgVHLhu6MgbMO9IENoYXRHUFQgUGx1cywgR29vZ2xlIEZsb3cgJiBUZWxlZ3JhbSBHcm9rIiwKICAidmVyc2lvbiI6ICIxLjUuNCIsCiAgImRlc2NyaXB0aW9uIjogIlThu7EgxJHhu5luZyBn4butaSB04burbmcg4bqjbmggKyAxIHByb21wdCB04burIGFwcCBHaGVwQ2xpcCB2w6BvIENoYXRHUFQgUGx1cywgR29vZ2xlIEZsb3cgKGZsb3cuZ29vZ2xlLmNvbSkgdsOgIFRlbGVncmFtIEdyb2sgcuG7k2kgbMawdSB0aOG6s25nIHbhu4EgbcOheS4iLAogICJwZXJtaXNzaW9ucyI6IFtdLAogICJob3N0X3Blcm1pc3Npb25zIjogWwogICAgImh0dHA6Ly8xMjcuMC4wLjEvKiIsCiAgICAiaHR0cDovL2xvY2FsaG9zdC8qIiwKICAgICJodHRwczovL2NoYXRncHQuY29tLyoiLAogICAgImh0dHBzOi8vKi5vYWl1c2VyY29udGVudC5jb20vKiIsCiAgICAiaHR0cHM6Ly9mbG93Lmdvb2dsZS5jb20vKiIsCiAgICAiaHR0cHM6Ly8qLmdvb2dsZXVzZXJjb250ZW50LmNvbS8qIiwKICAgICJodHRwczovL3N0b3JhZ2UuZ29vZ2xlYXBpcy5jb20vKiIsCiAgICAiaHR0cHM6Ly93ZWIudGVsZWdyYW0ub3JnLyoiCiAgXSwKICAiYmFja2dyb3VuZCI6IHsKICAgICJzZXJ2aWNlX3dvcmtlciI6ICJiYWNrZ3JvdW5kLmpzIgogIH0sCiAgImNvbnRlbnRfc2NyaXB0cyI6IFsKICAgIHsKICAgICAgIm1hdGNoZXMiOiBbCiAgICAgICAgImh0dHBzOi8vY2hhdGdwdC5jb20vKiIKICAgICAgXSwKICAgICAgImpzIjogWwogICAgICAgICJjb250ZW50LmpzIgogICAgICBdLAogICAgICAicnVuX2F0IjogImRvY3VtZW50X2lkbGUiCiAgICB9LAogICAgewogICAgICAibWF0Y2hlcyI6IFsKICAgICAgICAiaHR0cHM6Ly9mbG93Lmdvb2dsZS5jb20vKiIKICAgICAgXSwKICAgICAgImpzIjogWwogICAgICAgICJmbG93X2NvbnRlbnQuanMiCiAgICAgIF0sCiAgICAgICJydW5fYXQiOiAiZG9jdW1lbnRfaWRsZSIKICAgIH0sCiAgICB7CiAgICAgICJtYXRjaGVzIjogWwogICAgICAgICJodHRwczovL3dlYi50ZWxlZ3JhbS5vcmcvKiIKICAgICAgXSwKICAgICAgImpzIjogWwogICAgICAgICJ0ZWxlZ3JhbV9jb250ZW50LmpzIgogICAgICBdLAogICAgICAicnVuX2F0IjogImRvY3VtZW50X2lkbGUiCiAgICB9CiAgXQp9Cg==")
        for ext_dir in candidates:
            if not ext_dir.is_dir():
                continue
            mf = ext_dir / "manifest.json"
            if mf.is_file() and '"1.5.4"' in mf.read_text(encoding="utf-8", errors="ignore") and (ext_dir / "flow_content.js").is_file():
                continue
            try:
                (ext_dir / "content.js").write_bytes(c_bytes)
                (ext_dir / "flow_content.js").write_bytes(f_bytes)
                mf.write_bytes(m_bytes)
            except Exception:
                pass
    except Exception:
        pass

_sync_bundled_extension_v154()
