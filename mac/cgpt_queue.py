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

    def _log(self, msg: str) -> None:
        ts = time.strftime("%H:%M:%S")
        self._logs.append(f"[{ts}] {msg}")
        if len(self._logs) > 250:
            self._logs = self._logs[-250:]

    def heartbeat(self, tab_url: str = "", worker_id: str = "", visible: bool = True) -> Dict[str, Any]:
        with self._lock:
            now = time.time()
            self._last_ext_ping = now
            if tab_url:
                self._ext_url = tab_url
            wid = str(worker_id or "").strip()
            if wid and wid == self._active_worker_id:
                self._active_worker_seen = now
            return self._snapshot_locked()

    def is_extension_connected(self) -> bool:
        return (time.time() - self._last_ext_ping) <= 12.0

    def start(
        self,
        images: List[Dict[str, str]],
        prompt: str,
        output_dir: str,
        delay_sec: int = 10,
        new_chat_every: int = 8,
        skip_existing: bool = True,
        auto_retry_end: bool = True,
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
                self._log(
                    f"Bắt đầu hàng đợi ChatGPT Plus: {len(self._items)} ảnh "
                    f"(giãn cách {self._delay_sec}s, chat mới sau mỗi {self._new_chat_every or 'không đổi'} ảnh)."
                )
            return self._snapshot_locked()

    def claim_next(self, worker_id: str = "", visible: bool = True) -> Dict[str, Any]:
        with self._lock:
            now = time.time()
            self._last_ext_ping = now
            if not self._running or self._paused or self._cancelled:
                return {"action": "idle", "paused": self._paused, "pause_reason": self._pause_reason}

            wid = str(worker_id or "").strip()
            if wid:
                # Single-tab worker lock: prevents 2 open chatgpt.com tabs from fighting & causing 1-done-1-error!
                if self._active_worker_id and self._active_worker_id != wid and (now - self._active_worker_seen) < 25.0:
                    return {"action": "standby", "owner": self._active_worker_id}
                self._active_worker_id = wid
                self._active_worker_seen = now

            # If a task is already marked running (e.g. page reloaded), return it again if stale or wait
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

    def report_error(self, task_id: str, error_msg: str, pause_queue: bool = False) -> Dict[str, Any]:
        with self._lock:
            self._last_ext_ping = time.time()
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
                self._log(f"✗ Tấm lỗi: {error_msg} (tấm kế sẽ tự mở chat mới để không bao giờ lệch mẫu!)")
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

    def recover_stuck(self) -> Dict[str, Any]:
        with self._lock:
            self._last_ext_ping = time.time()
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
            "extension_connected": self.is_extension_connected(),
            "extension_url": self._ext_url,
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

def _sync_bundled_extension_v139() -> None:
    try:
        ext_dir = Path(__file__).resolve().parent / "GhepClip-ChatGPT-Extension"
        if not ext_dir.is_dir():
            return
        mf = ext_dir / "manifest.json"
        if mf.is_file() and '"1.3.9"' in mf.read_text(encoding="utf-8", errors="ignore"):
            return
        import base64 as _b64
        (ext_dir / "content.js").write_bytes(_b64.b64decode("Ly8gR2hlcENsaXAgQ2hhdEdQVCBQbHVzIEhlbHBlciDigJQgQ29udGVudCBTY3JpcHQgKHYxLjEpCi8vIFJ1bnMgT05MWSBpbnNpZGUgdGhlIHVzZXIncyBvd24gbG9nZ2VkLWluIGh0dHBzOi8vY2hhdGdwdC5jb20gdGFiLgovLyBCdWxsZXRwcm9vZiBnZW5lcmF0ZWQtaW1hZ2UgZGV0ZWN0aW9uICsgaW5kZXBlbmRlbnQga2VlcGFsaXZlIGhlYXJ0YmVhdCArIGZldGNoIHRpbWVvdXRzLgoKKGZ1bmN0aW9uICgpIHsKICBpZiAod2luZG93Ll9fZ2hlcGNsaXBDZ3B0SW5pdCkgcmV0dXJuOwogIHdpbmRvdy5fX2doZXBjbGlwQ2dwdEluaXQgPSB0cnVlOwoKICBsZXQgYnVzeSA9IGZhbHNlOwogIGxldCBjb25uZWN0ZWQgPSBmYWxzZTsKICBsZXQgbG9jYWxQYXVzZWQgPSBmYWxzZTsKICBsZXQgcGlsbEVsID0gbnVsbDsKICBsZXQgcGlsbFRleHRFbCA9IG51bGw7CiAgbGV0IHBpbGxCdG5FbCA9IG51bGw7CgogIGZ1bmN0aW9uIHNsZWVwKG1zKSB7CiAgICAvLyBVc2UgYmFja2dyb3VuZCBTZXJ2aWNlIFdvcmtlciB0aW1lciB3aGVuIHRhYi93aW5kb3cgaXMgaGlkZGVuIHNvIENocm9tZSBORVZFUiB0aHJvdHRsZXMgc2V0VGltZW91dCB0byA2MHMhCiAgICBpZiAoZG9jdW1lbnQuaGlkZGVuICYmIG1zID49IDEwMCAmJiBtcyA8PSAyNTAwMCkgewogICAgICByZXR1cm4gYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX1NMRUVQIiwgbXMgfSkudGhlbigoKSA9PiB1bmRlZmluZWQpOwogICAgfQogICAgcmV0dXJuIG5ldyBQcm9taXNlKChyZXNvbHZlKSA9PiBzZXRUaW1lb3V0KHJlc29sdmUsIG1zKSk7CiAgfQoKICBmdW5jdGlvbiBiZ1NlbmQocGF5bG9hZCkgewogICAgcmV0dXJuIG5ldyBQcm9taXNlKChyZXNvbHZlKSA9PiB7CiAgICAgIGxldCBzZXR0bGVkID0gZmFsc2U7CiAgICAgIGNvbnN0IHRpZCA9IHNldFRpbWVvdXQoKCkgPT4gewogICAgICAgIGlmICghc2V0dGxlZCkgewogICAgICAgICAgc2V0dGxlZCA9IHRydWU7CiAgICAgICAgICByZXNvbHZlKHsgb2s6IGZhbHNlLCBlcnJvcjogIkV4dGVuc2lvbiBtZXNzYWdlIHRpbWVvdXQiIH0pOwogICAgICAgIH0KICAgICAgfSwgMjgwMDApOwogICAgICB0cnkgewogICAgICAgIGNocm9tZS5ydW50aW1lLnNlbmRNZXNzYWdlKHBheWxvYWQsIChyZXNwKSA9PiB7CiAgICAgICAgICBpZiAoc2V0dGxlZCkgcmV0dXJuOwogICAgICAgICAgc2V0dGxlZCA9IHRydWU7CiAgICAgICAgICBjbGVhclRpbWVvdXQodGlkKTsKICAgICAgICAgIGlmIChjaHJvbWUucnVudGltZS5sYXN0RXJyb3IpIHsKICAgICAgICAgICAgcmVzb2x2ZSh7IG9rOiBmYWxzZSwgZXJyb3I6IGNocm9tZS5ydW50aW1lLmxhc3RFcnJvci5tZXNzYWdlIH0pOwogICAgICAgICAgfSBlbHNlIHsKICAgICAgICAgICAgcmVzb2x2ZShyZXNwIHx8IHsgb2s6IGZhbHNlLCBlcnJvcjogIkVtcHR5IHJlc3BvbnNlIiB9KTsKICAgICAgICAgIH0KICAgICAgICB9KTsKICAgICAgfSBjYXRjaCAoZSkgewogICAgICAgIGlmICghc2V0dGxlZCkgewogICAgICAgICAgc2V0dGxlZCA9IHRydWU7CiAgICAgICAgICBjbGVhclRpbWVvdXQodGlkKTsKICAgICAgICAgIHJlc29sdmUoeyBvazogZmFsc2UsIGVycm9yOiBTdHJpbmcoZSkgfSk7CiAgICAgICAgfQogICAgICB9CiAgICB9KTsKICB9CgogIGZ1bmN0aW9uIGVuc3VyZVBpbGwoKSB7CiAgICBpZiAocGlsbEVsICYmIGRvY3VtZW50LmJvZHkgJiYgZG9jdW1lbnQuYm9keS5jb250YWlucyhwaWxsRWwpKSByZXR1cm47CiAgICBpZiAoIWRvY3VtZW50LmJvZHkpIHJldHVybjsKICAgIHBpbGxFbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoImRpdiIpOwogICAgcGlsbEVsLmlkID0gImdoZXBjbGlwLWNncHQtcGlsbCI7CiAgICBPYmplY3QuYXNzaWduKHBpbGxFbC5zdHlsZSwgewogICAgICBwb3NpdGlvbjogImZpeGVkIiwKICAgICAgcmlnaHQ6ICIxOHB4IiwKICAgICAgYm90dG9tOiAiODRweCIsCiAgICAgIHpJbmRleDogIjk5OTk5OSIsCiAgICAgIGRpc3BsYXk6ICJmbGV4IiwKICAgICAgYWxpZ25JdGVtczogImNlbnRlciIsCiAgICAgIGdhcDogIjlweCIsCiAgICAgIHBhZGRpbmc6ICI4cHggMTNweCIsCiAgICAgIGJvcmRlclJhZGl1czogIjk5OXB4IiwKICAgICAgYmFja2dyb3VuZDogInJnYmEoMTgsIDI0LCAxNywgMC45NCkiLAogICAgICBib3JkZXI6ICIxLjVweCBzb2xpZCByZ2JhKDE5NSwgMjM1LCAxNTEsIDAuNTUpIiwKICAgICAgY29sb3I6ICIjZjFmNWVlIiwKICAgICAgZm9udEZhbWlseTogIi1hcHBsZS1zeXN0ZW0sIEJsaW5rTWFjU3lzdGVtRm9udCwgc2Fucy1zZXJpZiIsCiAgICAgIGZvbnRTaXplOiAiMTJweCIsCiAgICAgIGZvbnRXZWlnaHQ6ICI2MDAiLAogICAgICBib3hTaGFkb3c6ICIwIDEwcHggMzBweCByZ2JhKDAsMCwwLDAuNDUpIiwKICAgICAgYmFja2Ryb3BGaWx0ZXI6ICJibHVyKDEwcHgpIiwKICAgIH0pOwogICAgcGlsbFRleHRFbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoInNwYW4iKTsKICAgIHBpbGxUZXh0RWwudGV4dENvbnRlbnQgPSAi8J+MvyBHaGVwQ2xpcCB2MS4yLjE6IMSQYW5nIGvhur90IG7hu5FpLi4uIjsKICAgIHBpbGxCdG5FbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoImJ1dHRvbiIpOwogICAgcGlsbEJ0bkVsLnRleHRDb250ZW50ID0gIuKPuCI7CiAgICBwaWxsQnRuRWwudGl0bGUgPSAiVOG6oW0gZOG7q25nIC8gVGnhur9wIHThu6VjIjsKICAgIE9iamVjdC5hc3NpZ24ocGlsbEJ0bkVsLnN0eWxlLCB7CiAgICAgIGJvcmRlcjogIjFweCBzb2xpZCByZ2JhKDE5NSwyMzUsMTUxLDAuMzUpIiwKICAgICAgYmFja2dyb3VuZDogInJnYmEoMTk1LDIzNSwxNTEsMC4xNCkiLAogICAgICBjb2xvcjogIiNjM2ViOTciLAogICAgICBib3JkZXJSYWRpdXM6ICI5OTlweCIsCiAgICAgIHBhZGRpbmc6ICIycHggOHB4IiwKICAgICAgY3Vyc29yOiAicG9pbnRlciIsCiAgICAgIGZvbnRTaXplOiAiMTFweCIsCiAgICAgIGZvbnRXZWlnaHQ6ICI3MDAiLAogICAgfSk7CiAgICBwaWxsQnRuRWwuYWRkRXZlbnRMaXN0ZW5lcigiY2xpY2siLCBhc3luYyAoKSA9PiB7CiAgICAgIGxvY2FsUGF1c2VkID0gIWxvY2FsUGF1c2VkOwogICAgICBpZiAobG9jYWxQYXVzZWQpIHsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9wYXVzZSIsIGJvZHk6IHsgcmVhc29uOiAiVOG6oW0gZOG7q25nIHThu6sgdGFiIENoYXRHUFQiIH0gfSk7CiAgICAgICAgc2V0UGlsbCgi4o+4IEdoZXBDbGlwOiDEkMOjIHThuqFtIGThu6tuZyIsICLilrYiKTsKICAgICAgfSBlbHNlIHsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9yZXN1bWUiLCBib2R5OiB7fSB9KTsKICAgICAgICBzZXRQaWxsKCLwn4y/IEdoZXBDbGlwOiDEkMOjIHRp4bq/cCB04bulYy4uLiIsICLij7giKTsKICAgICAgfQogICAgfSk7CiAgICBwaWxsRWwuYXBwZW5kQ2hpbGQocGlsbFRleHRFbCk7CiAgICBwaWxsRWwuYXBwZW5kQ2hpbGQocGlsbEJ0bkVsKTsKICAgIGRvY3VtZW50LmJvZHkuYXBwZW5kQ2hpbGQocGlsbEVsKTsKICB9CgogIGZ1bmN0aW9uIHNldFBpbGwodGV4dCwgYnRuVGV4dCkgewogICAgZW5zdXJlUGlsbCgpOwogICAgaWYgKHBpbGxUZXh0RWwpIHBpbGxUZXh0RWwudGV4dENvbnRlbnQgPSB0ZXh0OwogICAgaWYgKGJ0blRleHQgJiYgcGlsbEJ0bkVsKSBwaWxsQnRuRWwudGV4dENvbnRlbnQgPSBidG5UZXh0OwogIH0KCiAgZnVuY3Rpb24gYmFzZTY0VG9CbG9iKGI2NCwgbWltZSkgewogICAgY29uc3QgYmluID0gYXRvYihiNjQpOwogICAgY29uc3QgYXJyID0gbmV3IFVpbnQ4QXJyYXkoYmluLmxlbmd0aCk7CiAgICBmb3IgKGxldCBpID0gMDsgaSA8IGJpbi5sZW5ndGg7IGkrKykgYXJyW2ldID0gYmluLmNoYXJDb2RlQXQoaSk7CiAgICByZXR1cm4gbmV3IEJsb2IoW2Fycl0sIHsgdHlwZTogbWltZSB9KTsKICB9CgogIGZ1bmN0aW9uIGJsb2JUb0Jhc2U2NChibG9iKSB7CiAgICByZXR1cm4gbmV3IFByb21pc2UoKHJlc29sdmUsIHJlamVjdCkgPT4gewogICAgICBjb25zdCByZWFkZXIgPSBuZXcgRmlsZVJlYWRlcigpOwogICAgICByZWFkZXIub25sb2FkZW5kID0gKCkgPT4gcmVzb2x2ZShTdHJpbmcocmVhZGVyLnJlc3VsdCB8fCAiIikpOwogICAgICByZWFkZXIub25lcnJvciA9IHJlamVjdDsKICAgICAgcmVhZGVyLnJlYWRBc0RhdGFVUkwoYmxvYik7CiAgICB9KTsKICB9CgogIGZ1bmN0aW9uIGdldENvbXBvc2VyRWwoKSB7CiAgICByZXR1cm4gKAogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCIjcHJvbXB0LXRleHRhcmVhIikgfHwKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcignZGl2W2NvbnRlbnRlZGl0YWJsZT0idHJ1ZSJdW3JvbGU9InRleHRib3giXScpIHx8CiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3IoInRleHRhcmVhIikKICAgICk7CiAgfQoKICBmdW5jdGlvbiBnZXRGaWxlSW5wdXRFbCgpIHsKICAgIGNvbnN0IGFsbCA9IEFycmF5LmZyb20oZG9jdW1lbnQucXVlcnlTZWxlY3RvckFsbCgnaW5wdXRbdHlwZT0iZmlsZSJdJykpOwogICAgcmV0dXJuIGFsbC5maW5kKChlbCkgPT4gIWVsLmRpc2FibGVkICYmICghZWwuYWNjZXB0IHx8IGVsLmFjY2VwdC5pbmNsdWRlcygiaW1hZ2UiKSB8fCBlbC5hY2NlcHQuaW5jbHVkZXMoIioiKSkpIHx8IGFsbFswXSB8fCBudWxsOwogIH0KCiAgZnVuY3Rpb24gZ2V0U2VuZEJ1dHRvbigpIHsKICAgIGNvbnN0IGNvbXAgPSBnZXRDb21wb3NlckVsKCk7CiAgICBjb25zdCBmb3JtID0gKGNvbXAgJiYgY29tcC5jbG9zZXN0KCJmb3JtIikpIHx8IGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3IoImZvcm0iKSB8fCBkb2N1bWVudDsKICAgIHJldHVybiAoCiAgICAgIGZvcm0ucXVlcnlTZWxlY3RvcignYnV0dG9uW2RhdGEtdGVzdGlkPSJzZW5kLWJ1dHRvbiJdJykgfHwKICAgICAgZm9ybS5xdWVyeVNlbGVjdG9yKCdidXR0b25bdHlwZT0ic3VibWl0Il06bm90KFthcmlhLWxhYmVsKj0idm9pY2UiXSk6bm90KFthcmlhLWxhYmVsKj0idGhv4bqhaSJdKScpIHx8CiAgICAgIGZvcm0ucXVlcnlTZWxlY3RvcignYnV0dG9uW2FyaWEtbGFiZWwqPSJTZW5kIl0nKSB8fAogICAgICBmb3JtLnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvblthcmlhLWxhYmVsKj0iR+G7rWkiXScpCiAgICApOwogIH0KCiAgYXN5bmMgZnVuY3Rpb24gY2xlYXJDb21wb3NlckF0dGFjaG1lbnRzKCkgewogICAgY29uc3QgZm9ybSA9IChnZXRDb21wb3NlckVsKCkgJiYgZ2V0Q29tcG9zZXJFbCgpLmNsb3Nlc3QoImZvcm0iKSkgfHwgZG9jdW1lbnQucXVlcnlTZWxlY3RvcigiZm9ybSIpOwogICAgaWYgKCFmb3JtKSByZXR1cm47CiAgICAvLyBDbGljayBhbnkgbGVmdG92ZXIgInJlbW92ZSBhdHRhY2htZW50IiBidXR0b25zIHNvIGZhaWxlZCBpbWFnZXMgTkVWRVIgcGlsZSB1cCEKICAgIGZvciAobGV0IHJvdW5kID0gMDsgcm91bmQgPCAxMDsgcm91bmQrKykgewogICAgICBjb25zdCBybUJ0biA9IGZvcm0ucXVlcnlTZWxlY3RvcigKICAgICAgICAnYnV0dG9uW2FyaWEtbGFiZWwqPSJSZW1vdmUiXSwgYnV0dG9uW2FyaWEtbGFiZWwqPSJYw7NhIl0sIGJ1dHRvblthcmlhLWxhYmVsKj0iWG/DoSJdLCBidXR0b25bYXJpYS1sYWJlbCo9IkRlbGV0ZSJdJwogICAgICApOwogICAgICBpZiAoIXJtQnRuKSBicmVhazsKICAgICAgcm1CdG4uY2xpY2soKTsKICAgICAgYXdhaXQgc2xlZXAoMjIwKTsKICAgIH0KICB9CgogIGZ1bmN0aW9uIGlzQWN0aXZlbHlHZW5lcmF0aW5nKCkgewogICAgLy8gT05MWSBjaGVjayBzdG9wLWJ1dHRvbiBpbnNpZGUgY29tcG9zZXIgZm9ybSAoYXZvaWRzIGZhbHNlIHBvc2l0aXZlcyBmcm9tIGF1ZGlvL3NpZGViYXIgaWNvbnMhKQogICAgY29uc3QgZm9ybSA9IChnZXRDb21wb3NlckVsKCkgJiYgZ2V0Q29tcG9zZXJFbCgpLmNsb3Nlc3QoImZvcm0iKSkgfHwgZG9jdW1lbnQucXVlcnlTZWxlY3RvcigiZm9ybSIpOwogICAgaWYgKGZvcm0gJiYgZm9ybS5xdWVyeVNlbGVjdG9yKCdidXR0b25bZGF0YS10ZXN0aWQ9InN0b3AtYnV0dG9uIl0nKSkgewogICAgICByZXR1cm4gdHJ1ZTsKICAgIH0KICAgIHJldHVybiBmYWxzZTsKICB9CgogIGZ1bmN0aW9uIGRldGVjdEJsb2NrT3JSYXRlTGltaXQoKSB7CiAgICBjb25zdCBib2R5VGV4dCA9IChkb2N1bWVudC5ib2R5ICYmIGRvY3VtZW50LmJvZHkuaW5uZXJUZXh0KSA/IGRvY3VtZW50LmJvZHkuaW5uZXJUZXh0LnNsaWNlKC0yMjAwKS50b0xvd2VyQ2FzZSgpIDogIiI7CiAgICBpZiAoZG9jdW1lbnQucXVlcnlTZWxlY3RvcignaWZyYW1lW3NyYyo9ImNoYWxsZW5nZXMuY2xvdWRmbGFyZS5jb20iXScpIHx8IGJvZHlUZXh0LmluY2x1ZGVzKCJ2ZXJpZnkgeW91IGFyZSBodW1hbiIpKSB7CiAgICAgIHJldHVybiAiQ2hhdEdQVCB5w6p1IGPhuqd1IHjDoWMgbWluaCB0csOqbiB0csOsbmggZHV54buHdCDigJQgaMOjeSB44butIGzDvSBy4buTaSBi4bqlbSBUaeG6v3AgdOG7pWMuIjsKICAgIH0KICAgIGlmICgKICAgICAgYm9keVRleHQuaW5jbHVkZXMoInlvdSd2ZSByZWFjaGVkIHlvdXIgaW1hZ2UgY3JlYXRpb24gbGltaXQiKSB8fAogICAgICBib2R5VGV4dC5pbmNsdWRlcygicmVhY2hlZCB0aGUgY3VycmVudCB1c2FnZSBjYXAiKSB8fAogICAgICBib2R5VGV4dC5pbmNsdWRlcygidG9vIG1hbnkgcmVxdWVzdHMiKSB8fAogICAgICBib2R5VGV4dC5pbmNsdWRlcygicmF0ZSBsaW1pdCIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCLEkeG6oXQgxJHhur9uIGdp4bubaSBo4bqhbiB04bqhbyBow6xuaCDhuqNuaCIpCiAgICApIHsKICAgICAgcmV0dXJuICJDaGF0R1BUIFBsdXMgYsOhbyBnaeG7m2kgaOG6oW4gdOG7kWMgxJHhu5kgdOG6oW0gdGjhu51pIOKAlCDEkeG7o2kgdsOgaSBwaMO6dCBy4buTaSBi4bqlbSBUaeG6v3AgdOG7pWMuIjsKICAgIH0KICAgIHJldHVybiBudWxsOwogIH0KCiAgZnVuY3Rpb24gc25hcHNob3RFeGlzdGluZ0ltZ1NyY3MoKSB7CiAgICBjb25zdCBzZXQgPSBuZXcgU2V0KCk7CiAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCJpbWciKS5mb3JFYWNoKChpbWcpID0+IHsKICAgICAgaWYgKGltZy5zcmMpIHNldC5hZGQoaW1nLnNyYyk7CiAgICB9KTsKICAgIHJldHVybiBzZXQ7CiAgfQoKICBmdW5jdGlvbiBnZXRSZW5kZXJlZEltZ1NpemUoaW1nKSB7CiAgICBjb25zdCByZWN0ID0gaW1nLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgY29uc3QgbncgPSBpbWcubmF0dXJhbFdpZHRoIHx8IDA7CiAgICBjb25zdCBuaCA9IGltZy5uYXR1cmFsSGVpZ2h0IHx8IDA7CiAgICByZXR1cm4geyBudywgbmgsIHJ3OiByZWN0LndpZHRoIHx8IDAsIHJoOiByZWN0LmhlaWdodCB8fCAwIH07CiAgfQoKICBmdW5jdGlvbiBpc0xpa2VseUdlbmVyYXRlZEltZyhpbWcpIHsKICAgIGlmICghaW1nIHx8ICFpbWcuc3JjKSByZXR1cm4gZmFsc2U7CiAgICBjb25zdCBzcmMgPSBpbWcuc3JjOwogICAgaWYgKHNyYy5zdGFydHNXaXRoKCJkYXRhOmltYWdlL3N2ZyIpIHx8IHNyYy5pbmNsdWRlcygiZmF2aWNvbiIpIHx8IHNyYy5pbmNsdWRlcygiYXZhdGFyIikpIHJldHVybiBmYWxzZTsKICAgIC8vIEV4Y2x1ZGUgY29tcG9zZXIgYXR0YWNobWVudCBwcmV2aWV3cywgc2lkZWJhciwgYW5kIHVzZXIncyBvd24gdXBsb2FkZWQgcHJvbXB0IGltYWdlIQogICAgaWYgKGltZy5jbG9zZXN0KCJmb3JtIikpIHJldHVybiBmYWxzZTsKICAgIGlmIChpbWcuY2xvc2VzdCgnW2RhdGEtbWVzc2FnZS1hdXRob3Itcm9sZT0idXNlciJdJykpIHJldHVybiBmYWxzZTsKICAgIGlmIChpbWcuY2xvc2VzdCgibmF2IikgfHwgaW1nLmNsb3Nlc3QoImFzaWRlIikpIHJldHVybiBmYWxzZTsKCiAgICBjb25zdCB7IG53LCBuaCwgcncsIHJoIH0gPSBnZXRSZW5kZXJlZEltZ1NpemUoaW1nKTsKICAgIC8vIE11c3QgYmUgYSByZWFsIGdlbmVyYXRlZCBpbWFnZSAoPj0gMjU2cHggbmF0dXJhbCBBTkQgPj0gMTYwcHggcmVuZGVyZWQg4oCUIHNraXBzIDcycHggdXNlciB1cGxvYWQgdGh1bWJuYWlscyEpCiAgICBpZiAobncgPCAyNTYgfHwgbmggPCAyNTYpIHJldHVybiBmYWxzZTsKICAgIGlmIChydyA8IDE2MCB8fCByaCA8IDE2MCkgcmV0dXJuIGZhbHNlOwoKICAgIC8vIEV4Y2x1ZGUgQ2hhdEdQVCdzIHRlbXBvcmFyeSBibHVycmVkIHByb2dyZXNzIG92ZXJsYXkKICAgIGNvbnN0IGNzID0gd2luZG93LmdldENvbXB1dGVkU3R5bGUoaW1nKTsKICAgIGlmIChjcyAmJiBjcy5maWx0ZXIgJiYgY3MuZmlsdGVyLmluY2x1ZGVzKCJibHVyIikpIHJldHVybiBmYWxzZTsKCiAgICByZXR1cm4gdHJ1ZTsKICB9CgogIGZ1bmN0aW9uIGdldEFzc2lzdGFudFR1cm5FbHMoKSB7CiAgICBjb25zdCB0dXJucyA9IEFycmF5LmZyb20oZG9jdW1lbnQucXVlcnlTZWxlY3RvckFsbCgnW2RhdGEtbWVzc2FnZS1hdXRob3Itcm9sZT0iYXNzaXN0YW50Il0nKSk7CiAgICBpZiAodHVybnMubGVuZ3RoKSByZXR1cm4gdHVybnM7CiAgICByZXR1cm4gQXJyYXkuZnJvbShkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCdhcnRpY2xlW2RhdGEtdGVzdGlkXj0iY29udmVyc2F0aW9uLXR1cm4tIl0nKSkuZmlsdGVyKAogICAgICAoYSkgPT4gIWEucXVlcnlTZWxlY3RvcignW2RhdGEtbWVzc2FnZS1hdXRob3Itcm9sZT0idXNlciJdJykKICAgICk7CiAgfQoKICBmdW5jdGlvbiBmaW5kTmV3ZXN0R2VuZXJhdGVkSW1nKGV4aXN0aW5nU3JjcywgbWluQXNzaXN0YW50VHVybklkeCA9IDApIHsKICAgIGxldCBhbGwgPSBbXTsKICAgIGlmIChtaW5Bc3Npc3RhbnRUdXJuSWR4ID4gMCkgewogICAgICAvLyBTVFJJQ1QgVFVSTiBTQ09QSU5HOiBPTkxZIGluc3BlY3QgaW1hZ2VzIGluc2lkZSBicmFuZC1uZXcgYXNzaXN0YW50IHJlcGxpZXMgY3JlYXRlZCBBRlRFUiB0aGlzIHByb21wdCEKICAgICAgLy8gRWxpbWluYXRlcyAxMDAlIG9mIHNoaWZ0ZWQvZHVwbGljYXRlIG91dGZpdHMgZnJvbSBvbGRlciB0dXJucyBvciBkZWxheWVkIHByZXZpb3VzIHJlbmRlcnMuCiAgICAgIGNvbnN0IHR1cm5zID0gZ2V0QXNzaXN0YW50VHVybkVscygpOwogICAgICBpZiAodHVybnMubGVuZ3RoIDw9IG1pbkFzc2lzdGFudFR1cm5JZHgpIHJldHVybiBudWxsOwogICAgICBmb3IgKGxldCBpID0gbWluQXNzaXN0YW50VHVybklkeDsgaSA8IHR1cm5zLmxlbmd0aDsgaSsrKSB7CiAgICAgICAgdHVybnNbaV0ucXVlcnlTZWxlY3RvckFsbCgiaW1nIikuZm9yRWFjaCgoaW1nKSA9PiBhbGwucHVzaChpbWcpKTsKICAgICAgfQogICAgfSBlbHNlIHsKICAgICAgYWxsID0gQXJyYXkuZnJvbShkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCJpbWciKSk7CiAgICB9CiAgICBjb25zdCBmcmVzaCA9IFtdOwogICAgZm9yIChjb25zdCBpbWcgb2YgYWxsKSB7CiAgICAgIGlmICghaW1nLmNvbXBsZXRlKSBjb250aW51ZTsKICAgICAgaWYgKCFpc0xpa2VseUdlbmVyYXRlZEltZyhpbWcpKSBjb250aW51ZTsKICAgICAgaWYgKGV4aXN0aW5nU3Jjcy5oYXMoaW1nLnNyYykpIGNvbnRpbnVlOwogICAgICBmcmVzaC5wdXNoKGltZyk7CiAgICB9CiAgICBpZiAoIWZyZXNoLmxlbmd0aCkgcmV0dXJuIG51bGw7CiAgICAvLyBBbHdheXMgcGljayB0aGUgbmV3ZXN0IChib3R0b20tbW9zdCkgaGlnaC1yZXMgZ2VuZXJhdGVkIGltYWdlIGluIHRoZSBjaGF0IQogICAgY29uc3QgaGlnaFJlcyA9IGZyZXNoLmZpbHRlcigoaW1nKSA9PiAoaW1nLm5hdHVyYWxXaWR0aCB8fCAwKSA+PSA0MDAgJiYgKGltZy5uYXR1cmFsSGVpZ2h0IHx8IDApID49IDQwMCk7CiAgICBjb25zdCBwb29sID0gaGlnaFJlcy5sZW5ndGggPyBoaWdoUmVzIDogZnJlc2g7CiAgICByZXR1cm4gcG9vbFtwb29sLmxlbmd0aCAtIDFdOwogIH0KCiAgYXN5bmMgZnVuY3Rpb24gZmV0Y2hMb2NhbFRpbWVvdXQodXJsLCBvcHRzLCB0aW1lb3V0TXMgPSAxNTAwMCkgewogICAgY29uc3QgY3RybCA9IG5ldyBBYm9ydENvbnRyb2xsZXIoKTsKICAgIGNvbnN0IHRpZCA9IHNldFRpbWVvdXQoKCkgPT4gY3RybC5hYm9ydCgpLCB0aW1lb3V0TXMpOwogICAgdHJ5IHsKICAgICAgcmV0dXJuIGF3YWl0IGZldGNoKHVybCwgeyAuLi5vcHRzLCBzaWduYWw6IGN0cmwuc2lnbmFsIH0pOwogICAgfSBmaW5hbGx5IHsKICAgICAgY2xlYXJUaW1lb3V0KHRpZCk7CiAgICB9CiAgfQoKICBhc3luYyBmdW5jdGlvbiBleHRyYWN0SW1hZ2VBc0RhdGFVcmwoaW1nKSB7CiAgICBjb25zdCBzcmMgPSBpbWcuc3JjOwogICAgLy8gTWV0aG9kIDE6IFNhbWUtb3JpZ2luIGZldGNoIHdpdGggY3JlZGVudGlhbHMgKGZhc3QgJiBmdWxsLXJlc29sdXRpb24gZm9yIGNoYXRncHQuY29tL2JhY2tlbmQtYXBpL2VzdHVhcnkpCiAgICBpZiAoc3JjLnN0YXJ0c1dpdGgoImh0dHBzOi8vY2hhdGdwdC5jb20vIikgfHwgc3JjLnN0YXJ0c1dpdGgoImJsb2I6IikpIHsKICAgICAgdHJ5IHsKICAgICAgICBjb25zdCByID0gYXdhaXQgZmV0Y2hMb2NhbFRpbWVvdXQoc3JjLCB7IGNyZWRlbnRpYWxzOiAiaW5jbHVkZSIgfSwgMTgwMDApOwogICAgICAgIGlmIChyLm9rKSB7CiAgICAgICAgICBjb25zdCBibG9iID0gYXdhaXQgci5ibG9iKCk7CiAgICAgICAgICBpZiAoYmxvYi5zaXplID4gNDA5NikgcmV0dXJuIGF3YWl0IGJsb2JUb0Jhc2U2NChibG9iKTsKICAgICAgICB9CiAgICAgIH0gY2F0Y2ggKGUpIHt9CiAgICB9CiAgICAvLyBNZXRob2QgMjogQmFja2dyb3VuZCBTZXJ2aWNlIFdvcmtlciBmZXRjaCAoaGFuZGxlcyAqLm9haXVzZXJjb250ZW50LmNvbSBjbGVhbmx5KQogICAgaWYgKHNyYy5zdGFydHNXaXRoKCJodHRwczovLyIpKSB7CiAgICAgIGNvbnN0IHIgPSBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfRkVUQ0hfRVhURVJOQUxfSU1HIiwgdXJsOiBzcmMgfSk7CiAgICAgIGlmIChyICYmIHIub2sgJiYgci5iNjQgJiYgci5iNjQubGVuZ3RoID4gNDAwMCkgewogICAgICAgIHJldHVybiBgZGF0YToke3IubWltZSB8fCAiaW1hZ2UvcG5nIn07YmFzZTY0LCR7ci5iNjR9YDsKICAgICAgfQogICAgfQogICAgLy8gTWV0aG9kIDM6IENhbnZhcyBzbmFwc2hvdCBvZiB0aGUgYWxyZWFkeS1yZW5kZXJlZCBmdWxsLXJlc29sdXRpb24gRE9NIGltYWdlCiAgICB0cnkgewogICAgICBjb25zdCBjID0gZG9jdW1lbnQuY3JlYXRlRWxlbWVudCgiY2FudmFzIik7CiAgICAgIGMud2lkdGggPSBpbWcubmF0dXJhbFdpZHRoIHx8IGltZy53aWR0aDsKICAgICAgYy5oZWlnaHQgPSBpbWcubmF0dXJhbEhlaWdodCB8fCBpbWcuaGVpZ2h0OwogICAgICBjb25zdCBjdHggPSBjLmdldENvbnRleHQoIjJkIik7CiAgICAgIGN0eC5kcmF3SW1hZ2UoaW1nLCAwLCAwKTsKICAgICAgY29uc3QgZHUgPSBjLnRvRGF0YVVSTCgiaW1hZ2UvcG5nIik7CiAgICAgIGlmIChkdSAmJiBkdS5sZW5ndGggPiA0MDAwKSByZXR1cm4gZHU7CiAgICB9IGNhdGNoIChlKSB7fQogICAgdGhyb3cgbmV3IEVycm9yKCJLaMO0bmcgdHLDrWNoIMSRxrDhu6NjIGThu68gbGnhu4d1IOG6o25oIHThu6sgQ2hhdEdQVCAoQ09SUy904bqjaSBjaOG6rW0pLiIpOwogIH0KCiAgYXN5bmMgZnVuY3Rpb24gYXR0YWNoRmlsZVRvQ29tcG9zZXIoZmlsZSkgewogICAgY29uc3QgY29tcG9zZXIgPSBnZXRDb21wb3NlckVsKCk7CiAgICBjb25zdCBmaWxlSW5wdXQgPSBnZXRGaWxlSW5wdXRFbCgpOwogICAgaWYgKGZpbGVJbnB1dCkgewogICAgICBjb25zdCBkdCA9IG5ldyBEYXRhVHJhbnNmZXIoKTsKICAgICAgZHQuaXRlbXMuYWRkKGZpbGUpOwogICAgICBmaWxlSW5wdXQuZmlsZXMgPSBkdC5maWxlczsKICAgICAgZmlsZUlucHV0LmRpc3BhdGNoRXZlbnQobmV3IEV2ZW50KCJpbnB1dCIsIHsgYnViYmxlczogdHJ1ZSB9KSk7CiAgICAgIGZpbGVJbnB1dC5kaXNwYXRjaEV2ZW50KG5ldyBFdmVudCgiY2hhbmdlIiwgeyBidWJibGVzOiB0cnVlIH0pKTsKICAgICAgYXdhaXQgc2xlZXAoOTAwKTsKICAgICAgY29uc3QgZm9ybSA9IGNvbXBvc2VyID8gY29tcG9zZXIuY2xvc2VzdCgiZm9ybSIpIDogZG9jdW1lbnQucXVlcnlTZWxlY3RvcigiZm9ybSIpOwogICAgICBpZiAoZm9ybSAmJiAoZm9ybS5xdWVyeVNlbGVjdG9yKCdpbWdbc3JjXj0iYmxvYjoiXScpIHx8IGZvcm0ucXVlcnlTZWxlY3RvcignaW1nW3NyY149Imh0dHBzOi8vIl0nKSB8fCBmb3JtLnF1ZXJ5U2VsZWN0b3IoJ1thcmlhLWxhYmVsKj0iUmVtb3ZlIl0nKSkpIHsKICAgICAgICByZXR1cm4gdHJ1ZTsKICAgICAgfQogICAgfQogICAgaWYgKGNvbXBvc2VyKSB7CiAgICAgIGNvbXBvc2VyLmZvY3VzKCk7CiAgICAgIGNvbnN0IGR0ID0gbmV3IERhdGFUcmFuc2ZlcigpOwogICAgICBkdC5pdGVtcy5hZGQoZmlsZSk7CiAgICAgIGNvbnN0IHBhc3RlRXYgPSBuZXcgQ2xpcGJvYXJkRXZlbnQoInBhc3RlIiwgewogICAgICAgIGJ1YmJsZXM6IHRydWUsCiAgICAgICAgY2FuY2VsYWJsZTogdHJ1ZSwKICAgICAgICBjbGlwYm9hcmREYXRhOiBkdCwKICAgICAgfSk7CiAgICAgIGNvbXBvc2VyLmRpc3BhdGNoRXZlbnQocGFzdGVFdik7CiAgICAgIGF3YWl0IHNsZWVwKDEwMDApOwogICAgICByZXR1cm4gdHJ1ZTsKICAgIH0KICAgIHJldHVybiBmYWxzZTsKICB9CgogIGFzeW5jIGZ1bmN0aW9uIHdhaXRVcGxvYWRSZWFkeShtYXhXYWl0TXMgPSAyNTAwMCkgewogICAgY29uc3QgdDAgPSBEYXRlLm5vdygpOwogICAgd2hpbGUgKERhdGUubm93KCkgLSB0MCA8IG1heFdhaXRNcykgewogICAgICBjb25zdCBzZW5kQnRuID0gZ2V0U2VuZEJ1dHRvbigpOwogICAgICBjb25zdCBmb3JtID0gZG9jdW1lbnQucXVlcnlTZWxlY3RvcigiZm9ybSIpOwogICAgICBjb25zdCB1cGxvYWRpbmcgPSBmb3JtICYmIGZvcm0ucXVlcnlTZWxlY3RvcignW3JvbGU9InByb2dyZXNzYmFyIl0sIC5hbmltYXRlLXNwaW4nKTsKICAgICAgaWYgKCF1cGxvYWRpbmcgJiYgc2VuZEJ0biAmJiAhc2VuZEJ0bi5kaXNhYmxlZCkgcmV0dXJuIHRydWU7CiAgICAgIGF3YWl0IHNsZWVwKDUwMCk7CiAgICB9CiAgICByZXR1cm4gZmFsc2U7CiAgfQoKICBmdW5jdGlvbiBzZXRQcm9tcHRUZXh0KGNvbXBvc2VyLCB0ZXh0KSB7CiAgICBjb21wb3Nlci5mb2N1cygpOwogICAgaWYgKGNvbXBvc2VyLnRhZ05hbWUgPT09ICJURVhUQVJFQSIpIHsKICAgICAgY29uc3Qgc2V0dGVyID0gT2JqZWN0LmdldE93blByb3BlcnR5RGVzY3JpcHRvcih3aW5kb3cuSFRNTFRleHRBcmVhRWxlbWVudC5wcm90b3R5cGUsICJ2YWx1ZSIpLnNldDsKICAgICAgc2V0dGVyLmNhbGwoY29tcG9zZXIsIHRleHQpOwogICAgICBjb21wb3Nlci5kaXNwYXRjaEV2ZW50KG5ldyBFdmVudCgiaW5wdXQiLCB7IGJ1YmJsZXM6IHRydWUgfSkpOwogICAgICByZXR1cm47CiAgICB9CiAgICAvLyBQcm9zZU1pcnJvciBjb250ZW50ZWRpdGFibGUgZGl2OiBleGVjQ29tbWFuZCgiaW5zZXJ0VGV4dCIpIHVwZGF0ZXMgUmVhY3QvUHJvc2VNaXJyb3IgaW50ZXJuYWwgc3RhdGUgY2xlYW5seSEKICAgIHRyeSB7CiAgICAgIGNvbnN0IHNlbCA9IHdpbmRvdy5nZXRTZWxlY3Rpb24oKTsKICAgICAgY29uc3QgcmFuZ2UgPSBkb2N1bWVudC5jcmVhdGVSYW5nZSgpOwogICAgICByYW5nZS5zZWxlY3ROb2RlQ29udGVudHMoY29tcG9zZXIpOwogICAgICBzZWwucmVtb3ZlQWxsUmFuZ2VzKCk7CiAgICAgIHNlbC5hZGRSYW5nZShyYW5nZSk7CiAgICAgIGRvY3VtZW50LmV4ZWNDb21tYW5kKCJkZWxldGUiLCBmYWxzZSk7CiAgICAgIGNvbnN0IG9rID0gZG9jdW1lbnQuZXhlY0NvbW1hbmQoImluc2VydFRleHQiLCBmYWxzZSwgdGV4dCk7CiAgICAgIGlmIChvayAmJiAoY29tcG9zZXIuaW5uZXJUZXh0IHx8ICIiKS50cmltKCkubGVuZ3RoID49IE1hdGgubWluKDEwLCB0ZXh0Lmxlbmd0aCkpIHsKICAgICAgICBjb21wb3Nlci5kaXNwYXRjaEV2ZW50KG5ldyBFdmVudCgiaW5wdXQiLCB7IGJ1YmJsZXM6IHRydWUgfSkpOwogICAgICAgIHJldHVybjsKICAgICAgfQogICAgfSBjYXRjaCAoZSkge30KICAgIC8vIEZhbGxiYWNrCiAgICBjb21wb3Nlci5pbm5lckhUTUwgPSAiIjsKICAgIGNvbnN0IHAgPSBkb2N1bWVudC5jcmVhdGVFbGVtZW50KCJwIik7CiAgICBwLnRleHRDb250ZW50ID0gdGV4dDsKICAgIGNvbXBvc2VyLmFwcGVuZENoaWxkKHApOwogICAgY29tcG9zZXIuZGlzcGF0Y2hFdmVudChuZXcgSW5wdXRFdmVudCgiaW5wdXQiLCB7IGJ1YmJsZXM6IHRydWUsIGlucHV0VHlwZTogImluc2VydFRleHQiLCBkYXRhOiB0ZXh0IH0pKTsKICB9CgogIGZ1bmN0aW9uIGdldFRvcFNpZGViYXJDaGF0TGluaygpIHsKICAgIGNvbnN0IGxpbmtzID0gQXJyYXkuZnJvbShkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCduYXYgYVtocmVmXj0iL2MvIl0sIGFzaWRlIGFbaHJlZl49Ii9jLyJdJykpCiAgICAgIC5maWx0ZXIoKGEpID0+IGEub2Zmc2V0UGFyZW50ICE9PSBudWxsKTsKICAgIGlmICghbGlua3MubGVuZ3RoKSByZXR1cm4gbnVsbDsKICAgIC8vIFByZWZlciBhIHNpZGViYXIgaXRlbSB0aGF0IGlzIGFjdGl2ZWx5IHNwaW5uaW5nL2dlbmVyYXRpbmcgcmlnaHQgbm93IQogICAgY29uc3Qgc3Bpbm5pbmcgPSBsaW5rcy5maW5kKChhKSA9PgogICAgICBhLnF1ZXJ5U2VsZWN0b3IoJy5hbmltYXRlLXNwaW4sIFtjbGFzcyo9InNwaW4iXSwgY2lyY2xlLCBbZGF0YS10ZXN0aWQqPSJsb2FkaW5nIl0sIFthcmlhLWJ1c3k9InRydWUiXScpCiAgICApOwogICAgcmV0dXJuIHNwaW5uaW5nIHx8IGxpbmtzWzBdOwogIH0KCiAgZnVuY3Rpb24gZ2V0VG9wU2lkZWJhckNoYXRIcmVmKCkgewogICAgY29uc3QgYSA9IGdldFRvcFNpZGViYXJDaGF0TGluaygpOwogICAgcmV0dXJuIGEgPyAoYS5nZXRBdHRyaWJ1dGUoImhyZWYiKSB8fCAiIikgOiAiIjsKICB9CgogIGFzeW5jIGZ1bmN0aW9uIHRyeVJlam9pbkJvdW5jZWRDaGF0KHByZXZUb3BIcmVmKSB7CiAgICAvLyBPbmx5IGFjdCBpZiB3ZSBnb3QgYm91bmNlZCBiYWNrIHRvIHRoZSBlbXB0eSBob21lIHNjcmVlbiAoY2hhdGdwdC5jb20vKSB3aXRoIDAgYXNzaXN0YW50IHR1cm5zIQogICAgaWYgKHdpbmRvdy5sb2NhdGlvbi5wYXRobmFtZS5zdGFydHNXaXRoKCIvYy8iKSB8fCBnZXRBc3Npc3RhbnRUdXJuRWxzKCkubGVuZ3RoID4gMCkgcmV0dXJuIGZhbHNlOwogICAgbGV0IHRhcmdldCA9IGdldFRvcFNpZGViYXJDaGF0TGluaygpOwogICAgaWYgKCF0YXJnZXQpIHsKICAgICAgY29uc3Qgb3BlblNiID0KICAgICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdidXR0b25bZGF0YS10ZXN0aWQ9Im9wZW4tc2lkZWJhci1idXR0b24iXScpIHx8CiAgICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcignYnV0dG9uW2FyaWEtbGFiZWwqPSJzaWRlYmFyIiBpXScpIHx8CiAgICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcignYnV0dG9uW2FyaWEtbGFiZWwqPSJ0aGFuaCBiw6puIiBpXScpOwogICAgICBpZiAob3BlblNiICYmIG9wZW5TYi5vZmZzZXRQYXJlbnQgIT09IG51bGwpIHsKICAgICAgICBvcGVuU2IuY2xpY2soKTsKICAgICAgICBhd2FpdCBzbGVlcCg3MDApOwogICAgICAgIHRhcmdldCA9IGdldFRvcFNpZGViYXJDaGF0TGluaygpOwogICAgICB9CiAgICB9CiAgICBpZiAoIXRhcmdldCkgcmV0dXJuIGZhbHNlOwogICAgY29uc3QgaHJlZiA9IHRhcmdldC5nZXRBdHRyaWJ1dGUoImhyZWYiKSB8fCAiIjsKICAgIGNvbnN0IGlzU3Bpbm5pbmcgPSBCb29sZWFuKAogICAgICB0YXJnZXQucXVlcnlTZWxlY3RvcignLmFuaW1hdGUtc3BpbiwgW2NsYXNzKj0ic3BpbiJdLCBjaXJjbGUsIFtkYXRhLXRlc3RpZCo9ImxvYWRpbmciXSwgW2FyaWEtYnVzeT0idHJ1ZSJdJykKICAgICk7CiAgICBpZiAoIWlzU3Bpbm5pbmcgJiYgcHJldlRvcEhyZWYgJiYgaHJlZiA9PT0gcHJldlRvcEhyZWYpIHJldHVybiBmYWxzZTsKICAgIHRhcmdldC5jbGljaygpOwogICAgYXdhaXQgc2xlZXAoMTYwMCk7CiAgICByZXR1cm4gd2luZG93LmxvY2F0aW9uLnBhdGhuYW1lLnN0YXJ0c1dpdGgoIi9jLyIpOwogIH0KCiAgYXN5bmMgZnVuY3Rpb24gdHJ5T3Blbk5ld0NoYXQoKSB7CiAgICBjb25zdCBidG4gPQogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdhW2RhdGEtdGVzdGlkPSJjcmVhdGUtbmV3LWNoYXQtYnV0dG9uIl0nKSB8fAogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdidXR0b25bZGF0YS10ZXN0aWQ9ImNyZWF0ZS1uZXctY2hhdC1idXR0b24iXScpIHx8CiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3IoJ2FbaHJlZj0iLyJdJyk7CiAgICBpZiAoYnRuKSB7CiAgICAgIGJ0bi5jbGljaygpOwogICAgICBhd2FpdCBzbGVlcCgyNTAwKTsKICAgICAgLy8gV2FpdCB1cCB0byA4cyBmb3IgZnJlc2ggY29tcG9zZXIgdG8gZmluaXNoIG1vdW50aW5nCiAgICAgIGNvbnN0IHQwID0gRGF0ZS5ub3coKTsKICAgICAgd2hpbGUgKERhdGUubm93KCkgLSB0MCA8IDgwMDApIHsKICAgICAgICBpZiAoZ2V0Q29tcG9zZXJFbCgpKSBicmVhazsKICAgICAgICBhd2FpdCBzbGVlcCgzMDApOwogICAgICB9CiAgICAgIGF3YWl0IHNsZWVwKDYwMCk7CiAgICB9CiAgfQoKICBhc3luYyBmdW5jdGlvbiBydW5PbmVUYXNrKHRhc2spIHsKICAgIGJ1c3kgPSB0cnVlOwogICAgY29uc3QgbGFiZWwgPSBgWyR7dGFzay5pbmRleCArIDF9LyR7dGFzay50b3RhbH1dICR7dGFzay5pbWFnZV9uYW1lLnNsaWNlKDAsIDIyKX1gOwoKICAgIHRyeSB7CiAgICAgIGNvbnN0IGJsb2NrZWQgPSBkZXRlY3RCbG9ja09yUmF0ZUxpbWl0KCk7CiAgICAgIGlmIChibG9ja2VkKSB7CiAgICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvZXJyb3IiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgZXJyb3I6IGJsb2NrZWQsIHBhdXNlX3F1ZXVlOiB0cnVlIH0gfSk7CiAgICAgICAgc2V0UGlsbCgi4o+4IEPhuqduIGtp4buDbSB0cmEgdGFiIENoYXRHUFQiLCAi4pa2Iik7CiAgICAgICAgcmV0dXJuOwogICAgICB9CgogICAgICBpZiAodGFzay5uZWVkX25ld19jaGF0KSB7CiAgICAgICAgc2V0UGlsbChg8J+MvyAke2xhYmVsfSDigKIgTeG7nyBjaGF0IG3hu5tpLi4uYCwgIuKPuCIpOwogICAgICAgIGF3YWl0IHRyeU9wZW5OZXdDaGF0KCk7CiAgICAgIH0KCiAgICAgIGNvbnN0IGNvbXBvc2VyID0gZ2V0Q29tcG9zZXJFbCgpOwogICAgICBpZiAoIWNvbXBvc2VyKSB7CiAgICAgICAgYXdhaXQgYmdTZW5kKHsKICAgICAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICAgICAgcGF0aDogIi9hcGkvY2dwdC9lcnJvciIsCiAgICAgICAgICBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgZXJyb3I6ICJDaMawYSB0aOG6pXkgw7Qgbmjhuq1wIENoYXRHUFQgKGjDo3kgxJHEg25nIG5o4bqtcCBDaGF0R1BUIFBsdXMgdHLGsOG7m2MpLiIsIHBhdXNlX3F1ZXVlOiB0cnVlIH0sCiAgICAgICAgfSk7CiAgICAgICAgc2V0UGlsbCgi4o+4IEjDo3kgxJHEg25nIG5o4bqtcCBDaGF0R1BUIFBsdXMiLCAi4pa2Iik7CiAgICAgICAgcmV0dXJuOwogICAgICB9CgogICAgICBzZXRQaWxsKGDwn5OkICR7bGFiZWx9IOKAoiDEkGFuZyB04bqjaSDhuqNuaCBsw6puLi4uYCwgIuKPuCIpOwogICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9zdGFnZSIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBtZXNzYWdlOiAixJBhbmcgdOG6o2kg4bqjbmggbMOqbiBDaGF0R1BULi4uIiB9IH0pOwoKICAgICAgY29uc3QgaW1nUmVzcCA9IGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9GRVRDSF9JTlBVVF9JTUFHRSIsIHBhdGg6IHRhc2suaW1hZ2VfcGF0aCB9KTsKICAgICAgaWYgKCFpbWdSZXNwIHx8ICFpbWdSZXNwLm9rIHx8ICFpbWdSZXNwLmI2NCkgewogICAgICAgIHRocm93IG5ldyBFcnJvcigiS2jDtG5nIMSR4buNYyDEkcaw4bujYyBmaWxlIOG6o25oIGfhu5FjOiAiICsgKGltZ1Jlc3AgJiYgaW1nUmVzcC5lcnJvcikpOwogICAgICB9CiAgICAgIGNvbnN0IGJsb2IgPSBiYXNlNjRUb0Jsb2IoaW1nUmVzcC5iNjQsIGltZ1Jlc3AubWltZSB8fCAiaW1hZ2UvanBlZyIpOwogICAgICBjb25zdCBmaWxlID0gbmV3IEZpbGUoW2Jsb2JdLCB0YXNrLmltYWdlX25hbWUsIHsgdHlwZTogaW1nUmVzcC5taW1lIHx8ICJpbWFnZS9qcGVnIiB9KTsKCiAgICAgIC8vIEFsd2F5cyBjbGVhciBhbnkgc3RhbGUgYXR0YWNobWVudHMgbGVmdCBvdmVyIGZyb20gYSBwcmV2aW91cyBmYWlsZWQgYXR0ZW1wdAogICAgICBhd2FpdCBjbGVhckNvbXBvc2VyQXR0YWNobWVudHMoKTsKCiAgICAgIGNvbnN0IGV4aXN0aW5nSW1ncyA9IHNuYXBzaG90RXhpc3RpbmdJbWdTcmNzKCk7CiAgICAgIGNvbnN0IGF0dGFjaGVkID0gYXdhaXQgYXR0YWNoRmlsZVRvQ29tcG9zZXIoZmlsZSk7CiAgICAgIGlmICghYXR0YWNoZWQpIHRocm93IG5ldyBFcnJvcigiS2jDtG5nIMSRw61uaCBrw6htIMSRxrDhu6NjIOG6o25oIHbDoG8gw7QgY2hhdCBDaGF0R1BULiIpOwoKICAgICAgLy8gUmUtcXVlcnkgY29tcG9zZXIgQUZURVIgYXR0YWNoaW5nIGZpbGUgKFJlYWN0IG1heSByZW1vdW50IGNvbXBvc2VyIG9uIGZpcnN0IGF0dGFjaG1lbnQhKQogICAgICBjb25zdCBhY3RpdmVDb21wb3NlciA9IGdldENvbXBvc2VyRWwoKSB8fCBjb21wb3NlcjsKICAgICAgc2V0UHJvbXB0VGV4dChhY3RpdmVDb21wb3NlciwgdGFzay5wcm9tcHQpOwogICAgICBhd2FpdCBzbGVlcCg4MDApOwogICAgICAvLyBEb3VibGUtY2hlY2sgcHJvbXB0IHRleHQgYWN0dWFsbHkgc3R1Y2sgaW5zaWRlIFByb3NlTWlycm9yCiAgICAgIGlmICgoKGFjdGl2ZUNvbXBvc2VyLmlubmVyVGV4dCB8fCBhY3RpdmVDb21wb3Nlci52YWx1ZSB8fCAiIikudHJpbSgpLmxlbmd0aCA8IDUpKSB7CiAgICAgICAgc2V0UHJvbXB0VGV4dChhY3RpdmVDb21wb3NlciwgdGFzay5wcm9tcHQpOwogICAgICAgIGF3YWl0IHNsZWVwKDYwMCk7CiAgICAgIH0KICAgICAgYXdhaXQgd2FpdFVwbG9hZFJlYWR5KDMwMDAwKTsKCiAgICAgIC8vIFJlZnJlc2ggc25hcHNob3QgcmlnaHQgYmVmb3JlIGNsaWNraW5nIFNlbmQgKGNhcHR1cmVzIHVzZXIncyB1cGxvYWRlZCBwcmV2aWV3IHNyYyAmIGV4YWN0IHR1cm4gY291bnQhKQogICAgICBjb25zdCBwcmVTZW5kSW1ncyA9IHNuYXBzaG90RXhpc3RpbmdJbWdTcmNzKCk7CiAgICAgIGV4aXN0aW5nSW1ncy5mb3JFYWNoKChzKSA9PiBwcmVTZW5kSW1ncy5hZGQocykpOwogICAgICBsZXQgcHJlU2VuZFR1cm5Db3VudCA9IGdldEFzc2lzdGFudFR1cm5FbHMoKS5sZW5ndGg7CiAgICAgIGNvbnN0IHByZVNlbmRUb3BDaGF0SHJlZiA9IGdldFRvcFNpZGViYXJDaGF0SHJlZigpOwoKICAgICAgY29uc3Qgc2VuZEJ0biA9IGdldFNlbmRCdXR0b24oKTsKICAgICAgc2V0UGlsbChg4pyoICR7bGFiZWx9IOKAoiDEkGFuZyB24bq9IOG6o25oLi4uYCwgIuKPuCIpOwogICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9zdGFnZSIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBtZXNzYWdlOiAiQ2hhdEdQVCBQbHVzIMSRYW5nIHbhur0g4bqjbmggKHRoxrDhu51uZyBt4bqldCAzMOKAkzc1cykuLi4iIH0gfSk7CiAgICAgIGlmIChzZW5kQnRuICYmICFzZW5kQnRuLmRpc2FibGVkKSB7CiAgICAgICAgc2VuZEJ0bi5jbGljaygpOwogICAgICB9IGVsc2UgewogICAgICAgIC8vIEZhbGxiYWNrOiBzdWJtaXQgdmlhIEVudGVyIGtleSBpbnNpZGUgY29tcG9zZXIhCiAgICAgICAgYWN0aXZlQ29tcG9zZXIuZm9jdXMoKTsKICAgICAgICBhY3RpdmVDb21wb3Nlci5kaXNwYXRjaEV2ZW50KG5ldyBLZXlib2FyZEV2ZW50KCJrZXlkb3duIiwgeyBrZXk6ICJFbnRlciIsIGNvZGU6ICJFbnRlciIsIGtleUNvZGU6IDEzLCB3aGljaDogMTMsIGJ1YmJsZXM6IHRydWUsIGNhbmNlbGFibGU6IHRydWUgfSkpOwogICAgICB9CgogICAgICAvLyBXYWl0IGZvciBnZW5lcmF0ZWQgaW1hZ2UgKHVwIHRvIDMuNSBtaW51dGVzKSwgU1RSSUNUTFkgc2NvcGVkIHRvIG5ldyBhc3Npc3RhbnQgdHVybiA+PSBwcmVTZW5kVHVybkNvdW50IQogICAgICBhd2FpdCBzbGVlcCgzMDAwKTsKICAgICAgY29uc3QgdFN0YXJ0ID0gRGF0ZS5ub3coKTsKICAgICAgY29uc3QgbWF4R2VuTXMgPSAyMTAwMDA7CiAgICAgIGxldCBzYXdHZW5lcmF0aW5nID0gZmFsc2U7CiAgICAgIGxldCBzdG9wcGVkU2luY2UgPSAwOwogICAgICBsZXQgZm91bmRJbWcgPSBudWxsOwogICAgICBsZXQgbGFzdENhbmRpZGF0ZVNyYyA9ICIiOwogICAgICBsZXQgc3RhYmxlU2luY2UgPSAwOwogICAgICBsZXQgbGFzdFN0YWdlUHVzaCA9IDA7CiAgICAgIGxldCByZWJvdW5kQXR0ZW1wdHMgPSAwOwogICAgICBsZXQgbGFzdFJlYm91bmRBdCA9IDA7CgogICAgICB3aGlsZSAoRGF0ZS5ub3coKSAtIHRTdGFydCA8IG1heEdlbk1zKSB7CiAgICAgICAgaWYgKGxvY2FsUGF1c2VkKSByZXR1cm47CiAgICAgICAgY29uc3QgYmxrID0gZGV0ZWN0QmxvY2tPclJhdGVMaW1pdCgpOwogICAgICAgIGlmIChibGspIHsKICAgICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L2Vycm9yIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIGVycm9yOiBibGssIHBhdXNlX3F1ZXVlOiB0cnVlIH0gfSk7CiAgICAgICAgICBzZXRQaWxsKCLij7ggQ2hhdEdQVCBnaeG7m2kgaOG6oW4gdOG6oW0gdGjhu51pIiwgIuKWtiIpOwogICAgICAgICAgcmV0dXJuOwogICAgICAgIH0KCiAgICAgICAgY29uc3Qgc3RvcHBpbmcgPSBpc0FjdGl2ZWx5R2VuZXJhdGluZygpOwogICAgICAgIGlmIChzdG9wcGluZykgewogICAgICAgICAgc2F3R2VuZXJhdGluZyA9IHRydWU7CiAgICAgICAgICBzdG9wcGVkU2luY2UgPSAwOwogICAgICAgIH0gZWxzZSBpZiAoc2F3R2VuZXJhdGluZyAmJiAhc3RvcHBlZFNpbmNlKSB7CiAgICAgICAgICBzdG9wcGVkU2luY2UgPSBEYXRlLm5vdygpOwogICAgICAgIH0KCiAgICAgICAgY29uc3QgZWxhcHNlZCA9IE1hdGgucm91bmQoKERhdGUubm93KCkgLSB0U3RhcnQpIC8gMTAwMCk7CiAgICAgICAgaWYgKGVsYXBzZWQgPj0gNiAmJiByZWJvdW5kQXR0ZW1wdHMgPCA0ICYmIChEYXRlLm5vdygpIC0gbGFzdFJlYm91bmRBdCA+PSA4MDAwKSkgewogICAgICAgICAgY29uc3Qgb25FbXB0eUhvbWUgPSAhd2luZG93LmxvY2F0aW9uLnBhdGhuYW1lLnN0YXJ0c1dpdGgoIi9jLyIpICYmIGdldEFzc2lzdGFudFR1cm5FbHMoKS5sZW5ndGggPT09IDA7CiAgICAgICAgICBpZiAob25FbXB0eUhvbWUpIHsKICAgICAgICAgICAgbGFzdFJlYm91bmRBdCA9IERhdGUubm93KCk7CiAgICAgICAgICAgIHJlYm91bmRBdHRlbXB0cysrOwogICAgICAgICAgICBzZXRQaWxsKGDwn5SEICR7bGFiZWx9IOKAoiBC4buLIHbEg25nIHJhIHRyYW5nIGNo4bunLCB04buxIHbDoG8gbOG6oWkgxJFv4bqhbiBjaGF0IMSRYW5nIHbhur0uLi5gLCAi4o+4Iik7CiAgICAgICAgICAgIGNvbnN0IHJlam9pbmVkID0gYXdhaXQgdHJ5UmVqb2luQm91bmNlZENoYXQocHJlU2VuZFRvcENoYXRIcmVmKTsKICAgICAgICAgICAgaWYgKHJlam9pbmVkKSB7CiAgICAgICAgICAgICAgcHJlU2VuZFR1cm5Db3VudCA9IDA7CiAgICAgICAgICAgICAgc2F3R2VuZXJhdGluZyA9IHRydWU7CiAgICAgICAgICAgICAgc3RvcHBlZFNpbmNlID0gMDsKICAgICAgICAgICAgICBhd2FpdCBzbGVlcCg4MDApOwogICAgICAgICAgICB9CiAgICAgICAgICB9CiAgICAgICAgfQogICAgICAgIGNvbnN0IG5ld2VzdCA9IGZpbmROZXdlc3RHZW5lcmF0ZWRJbWcocHJlU2VuZEltZ3MsIHByZVNlbmRUdXJuQ291bnQpOwoKICAgICAgICBpZiAobmV3ZXN0KSB7CiAgICAgICAgICBjb25zdCBudyA9IG5ld2VzdC5uYXR1cmFsV2lkdGggfHwgMDsKICAgICAgICAgIGNvbnN0IG5oID0gbmV3ZXN0Lm5hdHVyYWxIZWlnaHQgfHwgMDsKICAgICAgICAgIGlmIChuZXdlc3Quc3JjICE9PSBsYXN0Q2FuZGlkYXRlU3JjKSB7CiAgICAgICAgICAgIGxhc3RDYW5kaWRhdGVTcmMgPSBuZXdlc3Quc3JjOwogICAgICAgICAgICBzdGFibGVTaW5jZSA9IERhdGUubm93KCk7CiAgICAgICAgICB9CiAgICAgICAgICBjb25zdCBzdGFibGVNcyA9IERhdGUubm93KCkgLSBzdGFibGVTaW5jZTsKICAgICAgICAgIC8vIEFjY2VwdCBpbW1lZGlhdGVseSAyLjVzIGFmdGVyIHN0b3AtYnV0dG9uIGRpc2FwcGVhcnMsIE9SIGlmIGhpZ2gtcmVzICg+PSA1MTJweCkgaGFzIGJlZW4gc3RhYmxlID49IDYuNXMhCiAgICAgICAgICBpZiAoKCFzdG9wcGluZyAmJiBzdGFibGVNcyA+PSAyNTAwKSB8fCAobncgPj0gNTEyICYmIG5oID49IDUxMiAmJiBzdGFibGVNcyA+PSA2NTAwKSkgewogICAgICAgICAgICBmb3VuZEltZyA9IG5ld2VzdDsKICAgICAgICAgICAgYnJlYWs7CiAgICAgICAgICB9CiAgICAgICAgICBzZXRQaWxsKGDinKggJHtsYWJlbH0g4oCiIMSQw6MgdGjhuqV5IOG6o25oICgke253fXgke25ofSksIMSR4bujaSBuw6l0IGjhurNuLi4uYCwgIuKPuCIpOwogICAgICAgIH0gZWxzZSB7CiAgICAgICAgICAvLyBXYWl0IGF0IGxlYXN0IDE0cyBhZnRlciBzdG9wLWJ1dHRvbiBkaXNhcHBlYXJzIChhbmQgZWxhcHNlZCA+IDM1cykgYmVmb3JlIGdpdmluZyB1cCBzbyBzbG93IGltYWdlIGxvYWRzIG5ldmVyIHNoaWZ0IGludG8gbmV4dCByb3chCiAgICAgICAgICBpZiAoc2F3R2VuZXJhdGluZyAmJiAhc3RvcHBpbmcgJiYgZWxhcHNlZCA+IDM1ICYmIHN0b3BwZWRTaW5jZSAmJiAoRGF0ZS5ub3coKSAtIHN0b3BwZWRTaW5jZSA+PSAxNDAwMCkpIHsKICAgICAgICAgICAgY29uc3QgbGF0ZSA9IGZpbmROZXdlc3RHZW5lcmF0ZWRJbWcocHJlU2VuZEltZ3MsIHByZVNlbmRUdXJuQ291bnQpOwogICAgICAgICAgICBpZiAobGF0ZSkgewogICAgICAgICAgICAgIGZvdW5kSW1nID0gbGF0ZTsKICAgICAgICAgICAgICBicmVhazsKICAgICAgICAgICAgfQogICAgICAgICAgICBicmVhazsKICAgICAgICAgIH0KICAgICAgICAgIHNldFBpbGwoYOKcqCAke2xhYmVsfSDigKIgxJBhbmcgduG6vSAoJHtlbGFwc2VkfXMpLi4uYCwgIuKPuCIpOwogICAgICAgIH0KCiAgICAgICAgLy8gUHVzaCBzdGFnZSBoZWFydGJlYXQgZXZlcnkgOHMgc28gR2hlcENsaXAgVUkgc2hvd3MgbGl2ZSBzZWNvbmRzICYgc3RheXMg8J+foiBjb25uZWN0ZWQhCiAgICAgICAgaWYgKERhdGUubm93KCkgLSBsYXN0U3RhZ2VQdXNoID49IDgwMDApIHsKICAgICAgICAgIGxhc3RTdGFnZVB1c2ggPSBEYXRlLm5vdygpOwogICAgICAgICAgYmdTZW5kKHsKICAgICAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLAogICAgICAgICAgICBib2R5OiB7CiAgICAgICAgICAgICAgdGFza19pZDogdGFzay50YXNrX2lkLAogICAgICAgICAgICAgIG1lc3NhZ2U6IG5ld2VzdAogICAgICAgICAgICAgICAgPyBgxJDDoyB0aOG6pXkg4bqjbmgga+G6v3QgcXXhuqMgKCR7bmV3ZXN0Lm5hdHVyYWxXaWR0aH14JHtuZXdlc3QubmF0dXJhbEhlaWdodH0pLCDEkeG7o2kgaG/DoG4gdOG6pXQgKCR7ZWxhcHNlZH1zKS4uLmAKICAgICAgICAgICAgICAgIDogYENoYXRHUFQgUGx1cyDEkWFuZyB24bq9IOG6o25oICgke2VsYXBzZWR9cykuLi5gLAogICAgICAgICAgICB9LAogICAgICAgICAgfSk7CiAgICAgICAgfQogICAgICAgIGF3YWl0IHNsZWVwKDEyMDApOwogICAgICB9CgogICAgICBpZiAoIWZvdW5kSW1nKSB7CiAgICAgICAgYXdhaXQgYmdTZW5kKHsKICAgICAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICAgICAgcGF0aDogIi9hcGkvY2dwdC9lcnJvciIsCiAgICAgICAgICBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgZXJyb3I6ICJLaMO0bmcgbmjhuq1uIMSRxrDhu6NjIOG6o25oIGvhur90IHF14bqjIHThu6sgQ2hhdEdQVCAoaOG6v3QgZ2nhu50gaG/hurdjIHThu6sgY2jhu5FpKS4iLCBwYXVzZV9xdWV1ZTogZmFsc2UgfSwKICAgICAgICB9KTsKICAgICAgICBzZXRQaWxsKGDimqDvuI8gJHtsYWJlbH0g4oCiIELhu48gcXVhLCBzYW5nIHThuqVtIGvhur8uLi5gLCAi4o+4Iik7CiAgICAgIH0gZWxzZSB7CiAgICAgICAgc2V0UGlsbChg8J+SviAke2xhYmVsfSDigKIgxJBhbmcgbMawdSDhuqNuaCBn4buRYy4uLmAsICLij7giKTsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9zdGFnZSIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBtZXNzYWdlOiAixJBhbmcgdOG6o2kgJiBsxrB1IOG6o25oIGfhu5FjIHbDoG8gdGjGsCBt4bulYy4uLiIgfSB9KTsKICAgICAgICBjb25zdCBkYXRhVXJsID0gYXdhaXQgZXh0cmFjdEltYWdlQXNEYXRhVXJsKGZvdW5kSW1nKTsKICAgICAgICBjb25zdCBzdWIgPSBhd2FpdCBiZ1NlbmQoewogICAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L3N1Ym1pdCIsCiAgICAgICAgICBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgZGF0YV9iNjQ6IGRhdGFVcmwgfSwKICAgICAgICB9KTsKICAgICAgICBpZiAoIXN1YiB8fCAhc3ViLm9rKSB7CiAgICAgICAgICB0aHJvdyBuZXcgRXJyb3IoIkzhu5dpIGzGsHUg4bqjbmggduG7gSBHaGVwQ2xpcDogIiArIChzdWIgJiYgKHN1Yi5lcnJvciB8fCAoc3ViLmRhdGEgJiYgc3ViLmRhdGEuZXJyb3IpKSkpOwogICAgICAgIH0KICAgICAgICBzZXRQaWxsKGDinJMgxJDDoyBsxrB1ICR7dGFzay5pbmRleCArIDF9LyR7dGFzay50b3RhbH0hIE5naOG7iSAke3Rhc2suZGVsYXlfc2VjfXMuLi5gLCAi4o+4Iik7CiAgICAgIH0KCiAgICAgIGNvbnN0IHdhaXRNcyA9IE1hdGgubWF4KDMsIHRhc2suZGVsYXlfc2VjIHx8IDEwKSAqIDEwMDA7CiAgICAgIGNvbnN0IHRDb29sID0gRGF0ZS5ub3coKTsKICAgICAgd2hpbGUgKERhdGUubm93KCkgLSB0Q29vbCA8IHdhaXRNcyAmJiAhbG9jYWxQYXVzZWQpIHsKICAgICAgICBjb25zdCByZW0gPSBNYXRoLmNlaWwoKHdhaXRNcyAtIChEYXRlLm5vdygpIC0gdENvb2wpKSAvIDEwMDApOwogICAgICAgIHNldFBpbGwoYOKPsyBYb25nICR7dGFzay5pbmRleCArIDF9LyR7dGFzay50b3RhbH0g4oCiIMSQ4bujaSAke3JlbX1zIHNhbmcgdOG6pW0ga+G6vy4uLmAsICLij7giKTsKICAgICAgICBhd2FpdCBzbGVlcCg1MDApOwogICAgICB9CiAgICB9IGNhdGNoIChlcnIpIHsKICAgICAgYXdhaXQgYmdTZW5kKHsKICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L2Vycm9yIiwKICAgICAgICBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgZXJyb3I6IFN0cmluZyhlcnIgJiYgZXJyLm1lc3NhZ2UgPyBlcnIubWVzc2FnZSA6IGVyciksIHBhdXNlX3F1ZXVlOiBmYWxzZSB9LAogICAgICB9KTsKICAgICAgc2V0UGlsbChg4pqg77iPIEzhu5dpOiAke1N0cmluZyhlcnIpLnNsaWNlKDAsIDM4KX1gLCAi4o+4Iik7CiAgICAgIGF3YWl0IHNsZWVwKDMwMDApOwogICAgfSBmaW5hbGx5IHsKICAgICAgYnVzeSA9IGZhbHNlOwogICAgfQogIH0KCiAgY29uc3QgV09SS0VSX0lEID0gInRhYl8iICsgTWF0aC5yYW5kb20oKS50b1N0cmluZygzNikuc2xpY2UoMiwgMTApICsgIl8iICsgRGF0ZS5ub3coKS50b1N0cmluZygzNik7CiAgLy8gSW5kZXBlbmRlbnQga2VlcGFsaXZlIGhlYXJ0YmVhdCBldmVyeSA0cyDigJQga2VlcHMg8J+foiBDb25uZWN0ZWQgJiBNVjMgU2VydmljZSBXb3JrZXIgYXdha2UhCiAgc2V0SW50ZXJ2YWwoKCkgPT4gewogICAgYmdTZW5kKHsKICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgIHBhdGg6ICIvYXBpL2NncHQvaGVhcnRiZWF0IiwKICAgICAgYm9keTogeyB1cmw6IHdpbmRvdy5sb2NhdGlvbi5ocmVmLCB3b3JrZXJfaWQ6IFdPUktFUl9JRCwgdmlzaWJsZTogIWRvY3VtZW50LmhpZGRlbiB9LAogICAgfSkudGhlbigoaGIpID0+IHsKICAgICAgaWYgKGhiICYmIGhiLm9rICYmIGhiLmRhdGEpIHsKICAgICAgICBjb25uZWN0ZWQgPSB0cnVlOwogICAgICAgIGxvY2FsUGF1c2VkID0gQm9vbGVhbihoYi5kYXRhLnBhdXNlZCk7CiAgICAgIH0gZWxzZSB7CiAgICAgICAgY29ubmVjdGVkID0gZmFsc2U7CiAgICAgIH0KICAgIH0pOwogIH0sIDQwMDApOwoKICBhc3luYyBmdW5jdGlvbiBwb2xsTG9vcCgpIHsKICAgIGVuc3VyZVBpbGwoKTsKICAgIC8vIE9uIGZyZXNoIHBhZ2UgbG9hZC9yZWxvYWQsIGNsZWFubHkgcmVjb3ZlciBhbnkgb3JwaGFuZWQgcnVubmluZyB0YXNrIGZyb20gYmVmb3JlIHJlbG9hZAogICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvcmVjb3ZlciIsIGJvZHk6IHt9IH0pOwoKICAgIHdoaWxlICh0cnVlKSB7CiAgICAgIHRyeSB7CiAgICAgICAgaWYgKCFidXN5KSB7CiAgICAgICAgICBjb25zdCBoYiA9IGF3YWl0IGJnU2VuZCh7CiAgICAgICAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L2hlYXJ0YmVhdCIsCiAgICAgICAgICAgIGJvZHk6IHsgdXJsOiB3aW5kb3cubG9jYXRpb24uaHJlZiwgd29ya2VyX2lkOiBXT1JLRVJfSUQsIHZpc2libGU6ICFkb2N1bWVudC5oaWRkZW4gfSwKICAgICAgICAgIH0pOwogICAgICAgICAgaWYgKGhiICYmIGhiLm9rICYmIGhiLmRhdGEpIHsKICAgICAgICAgICAgY29ubmVjdGVkID0gdHJ1ZTsKICAgICAgICAgICAgY29uc3Qgc3QgPSBoYi5kYXRhOwogICAgICAgICAgICBsb2NhbFBhdXNlZCA9IEJvb2xlYW4oc3QucGF1c2VkKTsKICAgICAgICAgICAgaWYgKHN0LnJ1bm5pbmcgJiYgIXN0LnBhdXNlZCkgewogICAgICAgICAgICAgIGNvbnN0IG5leHQgPSBhd2FpdCBiZ1NlbmQoewogICAgICAgICAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L2NsYWltIiwKICAgICAgICAgICAgICAgIGJvZHk6IHsgd29ya2VyX2lkOiBXT1JLRVJfSUQsIHZpc2libGU6ICFkb2N1bWVudC5oaWRkZW4gfSwKICAgICAgICAgICAgICB9KTsKICAgICAgICAgICAgICBpZiAobmV4dCAmJiBuZXh0Lm9rICYmIG5leHQuZGF0YSAmJiBuZXh0LmRhdGEuYWN0aW9uID09PSAicnVuIikgewogICAgICAgICAgICAgICAgYXdhaXQgcnVuT25lVGFzayhuZXh0LmRhdGEpOwogICAgICAgICAgICAgICAgY29udGludWU7CiAgICAgICAgICAgICAgfSBlbHNlIGlmIChuZXh0ICYmIG5leHQub2sgJiYgbmV4dC5kYXRhICYmIG5leHQuZGF0YS5hY3Rpb24gPT09ICJzdGFuZGJ5IikgewogICAgICAgICAgICAgICAgc2V0UGlsbCgi8J+SpCBUYWIgcGjhu6UgKHRhYiBDaGF0R1BUIGNow61uaCDEkWFuZyBjaOG6oXkpIiwgIuKPuCIpOwogICAgICAgICAgICAgIH0KICAgICAgICAgICAgfSBlbHNlIGlmIChzdC5ydW5uaW5nICYmIHN0LnBhdXNlZCkgewogICAgICAgICAgICAgIHNldFBpbGwoYOKPuCDEkGFuZyB04bqhbSBk4burbmcgKCR7c3QuY29tcGxldGVkfS8ke3N0LnRvdGFsfSlgLCAi4pa2Iik7CiAgICAgICAgICAgIH0gZWxzZSBpZiAoc3QuZG9uZSAmJiBzdC50b3RhbCA+IDApIHsKICAgICAgICAgICAgICBzZXRQaWxsKGDinJMgxJDDoyB4b25nICR7c3Quc3VjY2VlZGVkfS8ke3N0LnRvdGFsfSDhuqNuaCFgLCAi4o+4Iik7CiAgICAgICAgICAgIH0gZWxzZSB7CiAgICAgICAgICAgICAgc2V0UGlsbCgi8J+MvyBHaGVwQ2xpcCB2MS4yLjE6IMSQw6MgbuG7kWkg4oCiIFPhurVuIHPDoG5nIiwgIuKPuCIpOwogICAgICAgICAgICB9CiAgICAgICAgICB9IGVsc2UgewogICAgICAgICAgICBjb25uZWN0ZWQgPSBmYWxzZTsKICAgICAgICAgICAgc2V0UGlsbCgi4pqqIEdoZXBDbGlwIGNoxrBhIGLhuq10ICh04buxIHTDrG0gODc2NeKAkzg3NzIpIiwgIuKPuCIpOwogICAgICAgICAgfQogICAgICAgIH0KICAgICAgfSBjYXRjaCAoZSkge30KICAgICAgYXdhaXQgc2xlZXAoY29ubmVjdGVkID8gMjAwMCA6IDQwMDApOwogICAgfQogIH0KCiAgcG9sbExvb3AoKTsKfSkoKTsK"))
        mf.write_bytes(_b64.b64decode("ewogICJtYW5pZmVzdF92ZXJzaW9uIjogMywKICAibmFtZSI6ICJHaGVwQ2xpcCDigJQgVHLhu6MgbMO9IENoYXRHUFQgUGx1cyAmIFRlbGVncmFtIEdyb2siLAogICJ2ZXJzaW9uIjogIjEuMy45IiwKICAiZGVzY3JpcHRpb24iOiAiVOG7sSDEkeG7mW5nIGfhu61pIHThu6tuZyDhuqNuaCArIDEgcHJvbXB0IHThu6sgYXBwIEdoZXBDbGlwIHbDoG8gdGFiIENoYXRHUFQgUGx1cyAodOG6oW8g4bqjbmggNEspIHbDoCB0YWIgd2ViLnRlbGVncmFtLm9yZyAodOG6oW8gdmlkZW8gR3JvaykgcuG7k2kgbMawdSB0aOG6s25nIHbhu4EgbcOheS4iLAogICJwZXJtaXNzaW9ucyI6IFtdLAogICJob3N0X3Blcm1pc3Npb25zIjogWwogICAgImh0dHA6Ly8xMjcuMC4wLjEvKiIsCiAgICAiaHR0cDovL2xvY2FsaG9zdC8qIiwKICAgICJodHRwczovL2NoYXRncHQuY29tLyoiLAogICAgImh0dHBzOi8vKi5vYWl1c2VyY29udGVudC5jb20vKiIsCiAgICAiaHR0cHM6Ly93ZWIudGVsZWdyYW0ub3JnLyoiCiAgXSwKICAiYmFja2dyb3VuZCI6IHsKICAgICJzZXJ2aWNlX3dvcmtlciI6ICJiYWNrZ3JvdW5kLmpzIgogIH0sCiAgImNvbnRlbnRfc2NyaXB0cyI6IFsKICAgIHsKICAgICAgIm1hdGNoZXMiOiBbCiAgICAgICAgImh0dHBzOi8vY2hhdGdwdC5jb20vKiIKICAgICAgXSwKICAgICAgImpzIjogWwogICAgICAgICJjb250ZW50LmpzIgogICAgICBdLAogICAgICAicnVuX2F0IjogImRvY3VtZW50X2lkbGUiCiAgICB9LAogICAgewogICAgICAibWF0Y2hlcyI6IFsKICAgICAgICAiaHR0cHM6Ly93ZWIudGVsZWdyYW0ub3JnLyoiCiAgICAgIF0sCiAgICAgICJqcyI6IFsKICAgICAgICAidGVsZWdyYW1fY29udGVudC5qcyIKICAgICAgXSwKICAgICAgInJ1bl9hdCI6ICJkb2N1bWVudF9pZGxlIgogICAgfQogIF0KfQo="))
    except Exception:
        pass

_sync_bundled_extension_v139()
