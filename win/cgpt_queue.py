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

    def claim_downloaded_image(self, task_id: str, since_ts: float = 0.0) -> Dict[str, Any]:
        """Move the newest full-res 1K image downloaded by Chrome (~/Downloads) straight into output_dir."""
        dl_dir = Path.home() / "Downloads"
        if not dl_dir.is_dir():
            return {"ok": False, "waiting": True}
        cutoff = float(since_ts or (time.time() - 20.0))
        cands = []
        try:
            for p in dl_dir.iterdir():
                if not p.is_file() or p.name.startswith("."):
                    continue
                if p.suffix.lower() not in (".png", ".jpg", ".jpeg", ".webp"):
                    continue
                # Skip Chrome in-progress files
                if (dl_dir / (p.name + ".crdownload")).exists():
                    continue
                st = p.stat()
                if st.st_mtime >= cutoff and st.st_size >= 40000:
                    cands.append((st.st_mtime, p))
        except Exception:
            return {"ok": False, "waiting": True}
        if not cands:
            return {"ok": False, "waiting": True}
        cands.sort(key=lambda x: x[0], reverse=True)
        src_file = cands[0][1]
        raw = src_file.read_bytes()
        b64 = base64.b64encode(raw).decode("ascii")
        ext = src_file.suffix.lower()
        mime = "image/jpeg" if ext in (".jpg", ".jpeg") else ("image/webp" if ext == ".webp" else "image/png")
        res = self.submit_result(task_id=task_id, data_b64=b64, mime=mime)
        if res.get("ok"):
            try:
                src_file.unlink()
            except Exception:
                pass
        return res

    def submit_result(self, task_id: str, data_b64: str, mime: str = "image/png", diag: str = "") -> Dict[str, Any]:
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
            extra_d = f" [{diag}]" if (diag and size_kb < 90) else ""
            self._log(f"✓ Đã lưu {out_path.name} ({size_kb} KB • {elapsed}s){extra_d}")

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

def _sync_bundled_extension_v171() -> None:
    try:
        candidates = [
            Path(__file__).resolve().parent / "GhepClip-ChatGPT-Extension",
            Path.home() / "Desktop" / "GhepClip-ChatGPT-Extension",
            Path.home() / "Downloads" / "GhepClip-ChatGPT-Extension",
        ]
        import base64 as _b64
        b_bytes = _b64.b64decode("Ly8gR2hlcENsaXAgQ2hhdEdQVCBQbHVzIEhlbHBlciDigJQgQmFja2dyb3VuZCBTZXJ2aWNlIFdvcmtlciAodjEuMi4xKQovLyBCcmlkZ2VzIGxvY2FsIEdoZXBDbGlwIEFQSSBjYWxscyBjbGVhbmx5IGZyb20gaHR0cHM6Ly9jaGF0Z3B0LmNvbQovLyBBdXRvLWRpc2NvdmVycyBhY3RpdmUgR2hlcENsaXAgcG9ydCBhY3Jvc3MgODc2NS4uODc3MiBzbyByZXN0YXJ0cyBuZXZlciBsb3NlIGNvbm5lY3Rpb24uCgpjb25zdCBDQU5ESURBVEVfUE9SVFMgPSBbODc2NSwgODc2NiwgODc2NywgODc2OCwgODc2OSwgODc3MCwgODc3MSwgODc3Ml07CmxldCBhY3RpdmVPcmlnaW4gPSAiaHR0cDovLzEyNy4wLjAuMTo4NzY1IjsKbGV0IGRpc2NvdmVyUHJvbWlzZSA9IG51bGw7CgpmdW5jdGlvbiBhcnJheUJ1ZmZlclRvQmFzZTY0KGJ1ZmZlcikgewogIGNvbnN0IGJ5dGVzID0gbmV3IFVpbnQ4QXJyYXkoYnVmZmVyKTsKICBjb25zdCBjaHVua1NpemUgPSAweDgwMDA7CiAgbGV0IGJpbmFyeSA9ICIiOwogIGZvciAobGV0IGkgPSAwOyBpIDwgYnl0ZXMubGVuZ3RoOyBpICs9IGNodW5rU2l6ZSkgewogICAgYmluYXJ5ICs9IFN0cmluZy5mcm9tQ2hhckNvZGUuYXBwbHkobnVsbCwgYnl0ZXMuc3ViYXJyYXkoaSwgaSArIGNodW5rU2l6ZSkpOwogIH0KICByZXR1cm4gYnRvYShiaW5hcnkpOwp9Cgphc3luYyBmdW5jdGlvbiBmZXRjaFdpdGhUaW1lb3V0KHVybCwgb3B0cyA9IHt9LCB0aW1lb3V0TXMgPSAyMDAwMCkgewogIGNvbnN0IGN0cmwgPSBuZXcgQWJvcnRDb250cm9sbGVyKCk7CiAgY29uc3QgdGlkID0gc2V0VGltZW91dCgoKSA9PiBjdHJsLmFib3J0KCksIHRpbWVvdXRNcyk7CiAgdHJ5IHsKICAgIHJldHVybiBhd2FpdCBmZXRjaCh1cmwsIHsgLi4ub3B0cywgc2lnbmFsOiBjdHJsLnNpZ25hbCB9KTsKICB9IGZpbmFsbHkgewogICAgY2xlYXJUaW1lb3V0KHRpZCk7CiAgfQp9Cgphc3luYyBmdW5jdGlvbiBwcm9iZU9yaWdpbihvcmlnaW4pIHsKICB0cnkgewogICAgY29uc3QgciA9IGF3YWl0IGZldGNoV2l0aFRpbWVvdXQob3JpZ2luICsgIi9hcGkvY2dwdC9zdGF0dXMiLCB7IG1ldGhvZDogIkdFVCIgfSwgMTUwMCk7CiAgICBpZiAoIXIub2spIHJldHVybiBudWxsOwogICAgY29uc3QgZGF0YSA9IGF3YWl0IHIuanNvbigpOwogICAgaWYgKGRhdGEgJiYgdHlwZW9mIGRhdGEgPT09ICJvYmplY3QiICYmICJleHRlbnNpb25fY29ubmVjdGVkIiBpbiBkYXRhKSB7CiAgICAgIHJldHVybiBvcmlnaW47CiAgICB9CiAgfSBjYXRjaCAoX2UpIHt9CiAgcmV0dXJuIG51bGw7Cn0KCmFzeW5jIGZ1bmN0aW9uIGRpc2NvdmVyQWN0aXZlT3JpZ2luKCkgewogIGlmIChkaXNjb3ZlclByb21pc2UpIHJldHVybiBkaXNjb3ZlclByb21pc2U7CiAgZGlzY292ZXJQcm9taXNlID0gKGFzeW5jICgpID0+IHsKICAgIGNvbnN0IHJlc3VsdHMgPSBhd2FpdCBQcm9taXNlLmFsbCgKICAgICAgQ0FORElEQVRFX1BPUlRTLm1hcCgocCkgPT4gcHJvYmVPcmlnaW4oYGh0dHA6Ly8xMjcuMC4wLjE6JHtwfWApKQogICAgKTsKICAgIGNvbnN0IGZvdW5kID0gcmVzdWx0cy5maW5kKEJvb2xlYW4pOwogICAgaWYgKGZvdW5kKSBhY3RpdmVPcmlnaW4gPSBmb3VuZDsKICAgIHJldHVybiBmb3VuZCB8fCBudWxsOwogIH0pKCk7CiAgdHJ5IHsKICAgIHJldHVybiBhd2FpdCBkaXNjb3ZlclByb21pc2U7CiAgfSBmaW5hbGx5IHsKICAgIGRpc2NvdmVyUHJvbWlzZSA9IG51bGw7CiAgfQp9Cgphc3luYyBmdW5jdGlvbiBmZXRjaEdoZXBDbGlwKHBhdGgsIG9wdHMgPSB7fSwgdGltZW91dE1zID0gMjUwMDApIHsKICB0cnkgewogICAgcmV0dXJuIGF3YWl0IGZldGNoV2l0aFRpbWVvdXQoYWN0aXZlT3JpZ2luICsgcGF0aCwgb3B0cywgdGltZW91dE1zKTsKICB9IGNhdGNoIChlcnIpIHsKICAgIGNvbnN0IGZvdW5kID0gYXdhaXQgZGlzY292ZXJBY3RpdmVPcmlnaW4oKTsKICAgIGlmIChmb3VuZCkgewogICAgICByZXR1cm4gYXdhaXQgZmV0Y2hXaXRoVGltZW91dChmb3VuZCArIHBhdGgsIG9wdHMsIHRpbWVvdXRNcyk7CiAgICB9CiAgICB0aHJvdyBlcnI7CiAgfQp9CgpjaHJvbWUucnVudGltZS5vbk1lc3NhZ2UuYWRkTGlzdGVuZXIoKG1zZywgX3NlbmRlciwgc2VuZFJlc3BvbnNlKSA9PiB7CiAgaWYgKCFtc2cgfHwgIW1zZy50eXBlKSByZXR1cm4gZmFsc2U7CgogIGlmIChtc2cudHlwZSA9PT0gIkdIRVBDTElQX1NMRUVQIikgewogICAgY29uc3QgbXMgPSBNYXRoLm1pbigyNTAwMCwgTWF0aC5tYXgoMTAsIE51bWJlcihtc2cubXMpIHx8IDEwMCkpOwogICAgc2V0VGltZW91dCgoKSA9PiB7CiAgICAgIHRyeSB7IHNlbmRSZXNwb25zZSh7IG9rOiB0cnVlIH0pOyB9IGNhdGNoIChfZSkge30KICAgIH0sIG1zKTsKICAgIHJldHVybiB0cnVlOwogIH0KCiAgaWYgKG1zZy50eXBlID09PSAiR0hFUENMSVBfQVBJIikgewogICAgY29uc3Qgb3B0cyA9IHsgbWV0aG9kOiBtc2cubWV0aG9kIHx8ICJHRVQiLCBoZWFkZXJzOiB7fSB9OwogICAgaWYgKG1zZy5ib2R5ICE9PSB1bmRlZmluZWQpIHsKICAgICAgb3B0cy5tZXRob2QgPSBtc2cubWV0aG9kIHx8ICJQT1NUIjsKICAgICAgb3B0cy5oZWFkZXJzWyJDb250ZW50LVR5cGUiXSA9ICJhcHBsaWNhdGlvbi9qc29uIjsKICAgICAgb3B0cy5ib2R5ID0gSlNPTi5zdHJpbmdpZnkobXNnLmJvZHkpOwogICAgfQogICAgZmV0Y2hHaGVwQ2xpcChtc2cucGF0aCwgb3B0cywgMjUwMDApCiAgICAgIC50aGVuKGFzeW5jIChyKSA9PiB7CiAgICAgICAgY29uc3QgdGV4dCA9IGF3YWl0IHIudGV4dCgpOwogICAgICAgIGxldCBkYXRhID0ge307CiAgICAgICAgdHJ5IHsgZGF0YSA9IEpTT04ucGFyc2UodGV4dCk7IH0gY2F0Y2ggKGUpIHsgZGF0YSA9IHsgcmF3OiB0ZXh0IH07IH0KICAgICAgICBzZW5kUmVzcG9uc2UoeyBvazogci5vaywgc3RhdHVzOiByLnN0YXR1cywgZGF0YSwgb3JpZ2luOiBhY3RpdmVPcmlnaW4gfSk7CiAgICAgIH0pCiAgICAgIC5jYXRjaCgoZXJyKSA9PiBzZW5kUmVzcG9uc2UoeyBvazogZmFsc2UsIGVycm9yOiBTdHJpbmcoZXJyKSB9KSk7CiAgICByZXR1cm4gdHJ1ZTsKICB9CgogIGlmIChtc2cudHlwZSA9PT0gIkdIRVBDTElQX0ZFVENIX0lOUFVUX0lNQUdFIikgewogICAgY29uc3QgcGF0aCA9ICIvYXBpL2ltYWdlP3BhdGg9IiArIGVuY29kZVVSSUNvbXBvbmVudChtc2cucGF0aCk7CiAgICBmZXRjaEdoZXBDbGlwKHBhdGgsIHt9LCAyMDAwMCkKICAgICAgLnRoZW4oYXN5bmMgKHIpID0+IHsKICAgICAgICBpZiAoIXIub2spIHRocm93IG5ldyBFcnJvcigiSFRUUCAiICsgci5zdGF0dXMpOwogICAgICAgIGNvbnN0IG1pbWUgPSByLmhlYWRlcnMuZ2V0KCJjb250ZW50LXR5cGUiKSB8fCAiaW1hZ2UvanBlZyI7CiAgICAgICAgY29uc3QgYnVmID0gYXdhaXQgci5hcnJheUJ1ZmZlcigpOwogICAgICAgIHNlbmRSZXNwb25zZSh7IG9rOiB0cnVlLCBtaW1lLCBiNjQ6IGFycmF5QnVmZmVyVG9CYXNlNjQoYnVmKSB9KTsKICAgICAgfSkKICAgICAgLmNhdGNoKChlcnIpID0+IHNlbmRSZXNwb25zZSh7IG9rOiBmYWxzZSwgZXJyb3I6IFN0cmluZyhlcnIpIH0pKTsKICAgIHJldHVybiB0cnVlOwogIH0KCiAgaWYgKG1zZy50eXBlID09PSAiR0hFUENMSVBfRkVUQ0hfRVhURVJOQUxfSU1HIikgewogICAgZmV0Y2hXaXRoVGltZW91dChtc2cudXJsLCB7IGNyZWRlbnRpYWxzOiAiaW5jbHVkZSIgfSwgMjUwMDApCiAgICAgIC50aGVuKGFzeW5jIChyKSA9PiB7CiAgICAgICAgaWYgKCFyLm9rKSB0aHJvdyBuZXcgRXJyb3IoIkhUVFAgIiArIHIuc3RhdHVzKTsKICAgICAgICBjb25zdCBtaW1lID0gci5oZWFkZXJzLmdldCgiY29udGVudC10eXBlIikgfHwgImltYWdlL3BuZyI7CiAgICAgICAgY29uc3QgYnVmID0gYXdhaXQgci5hcnJheUJ1ZmZlcigpOwogICAgICAgIHNlbmRSZXNwb25zZSh7IG9rOiB0cnVlLCBtaW1lLCBiNjQ6IGFycmF5QnVmZmVyVG9CYXNlNjQoYnVmKSB9KTsKICAgICAgfSkKICAgICAgLmNhdGNoKChlcnIpID0+IHNlbmRSZXNwb25zZSh7IG9rOiBmYWxzZSwgZXJyb3I6IFN0cmluZyhlcnIpIH0pKTsKICAgIHJldHVybiB0cnVlOwogIH0KCiAgaWYgKG1zZy50eXBlID09PSAiR0hFUENMSVBfVFJVU1RFRF9SSUdIVF9DTElDSyIpIHsKICAgIGNvbnN0IHRhYklkID0gX3NlbmRlciAmJiBfc2VuZGVyLnRhYiAmJiBfc2VuZGVyLnRhYi5pZDsKICAgIGNvbnN0IHggPSBNYXRoLnJvdW5kKE51bWJlcihtc2cueCkgfHwgMCk7CiAgICBjb25zdCB5ID0gTWF0aC5yb3VuZChOdW1iZXIobXNnLnkpIHx8IDApOwogICAgaWYgKCF0YWJJZCB8fCAhY2hyb21lLmRlYnVnZ2VyKSB7CiAgICAgIHNlbmRSZXNwb25zZSh7IG9rOiBmYWxzZSwgZXJyb3I6ICJkZWJ1Z2dlciB1bmF2YWlsYWJsZSIgfSk7CiAgICAgIHJldHVybiBmYWxzZTsKICAgIH0KICAgIGNvbnN0IHRhcmdldCA9IHsgdGFiSWQgfTsKICAgIGNocm9tZS5kZWJ1Z2dlci5hdHRhY2godGFyZ2V0LCAiMS4zIiwgKCkgPT4gewogICAgICBpZiAoY2hyb21lLnJ1bnRpbWUubGFzdEVycm9yKSB7CiAgICAgICAgc2VuZFJlc3BvbnNlKHsgb2s6IGZhbHNlLCBlcnJvcjogY2hyb21lLnJ1bnRpbWUubGFzdEVycm9yLm1lc3NhZ2UgfSk7CiAgICAgICAgcmV0dXJuOwogICAgICB9CiAgICAgIGNocm9tZS5kZWJ1Z2dlci5zZW5kQ29tbWFuZCh0YXJnZXQsICJJbnB1dC5kaXNwYXRjaE1vdXNlRXZlbnQiLCB7IHR5cGU6ICJtb3VzZU1vdmVkIiwgeCwgeSB9LCAoKSA9PiB7CiAgICAgICAgc2V0VGltZW91dCgoKSA9PiB7CiAgICAgICAgICBjaHJvbWUuZGVidWdnZXIuc2VuZENvbW1hbmQodGFyZ2V0LCAiSW5wdXQuZGlzcGF0Y2hNb3VzZUV2ZW50IiwgeyB0eXBlOiAibW91c2VQcmVzc2VkIiwgeCwgeSwgYnV0dG9uOiAicmlnaHQiLCBjbGlja0NvdW50OiAxIH0sICgpID0+IHsKICAgICAgICAgICAgc2V0VGltZW91dCgoKSA9PiB7CiAgICAgICAgICAgICAgY2hyb21lLmRlYnVnZ2VyLnNlbmRDb21tYW5kKHRhcmdldCwgIklucHV0LmRpc3BhdGNoTW91c2VFdmVudCIsIHsgdHlwZTogIm1vdXNlUmVsZWFzZWQiLCB4LCB5LCBidXR0b246ICJyaWdodCIsIGNsaWNrQ291bnQ6IDEgfSwgKCkgPT4gewogICAgICAgICAgICAgICAgc2V0VGltZW91dCgoKSA9PiB7CiAgICAgICAgICAgICAgICAgIGNocm9tZS5kZWJ1Z2dlci5kZXRhY2godGFyZ2V0LCAoKSA9PiB7CiAgICAgICAgICAgICAgICAgICAgc2VuZFJlc3BvbnNlKHsgb2s6IHRydWUgfSk7CiAgICAgICAgICAgICAgICAgIH0pOwogICAgICAgICAgICAgICAgfSwgMTIwKTsKICAgICAgICAgICAgICB9KTsKICAgICAgICAgICAgfSwgNjApOwogICAgICAgICAgfSk7CiAgICAgICAgfSwgMTIwKTsKICAgICAgfSk7CiAgICB9KTsKICAgIHJldHVybiB0cnVlOwogIH0KCiAgaWYgKG1zZy50eXBlID09PSAiR0hFUENMSVBfSE9WRVJfQU5EX0NMSUNLIikgewogICAgY29uc3QgdGFiSWQgPSBfc2VuZGVyICYmIF9zZW5kZXIudGFiICYmIF9zZW5kZXIudGFiLmlkOwogICAgY29uc3QgaHggPSBNYXRoLnJvdW5kKE51bWJlcihtc2cuaHgpIHx8IDApOwogICAgY29uc3QgaHkgPSBNYXRoLnJvdW5kKE51bWJlcihtc2cuaHkpIHx8IDApOwogICAgY29uc3QgeCA9IE1hdGgucm91bmQoTnVtYmVyKG1zZy54KSB8fCAwKTsKICAgIGNvbnN0IHkgPSBNYXRoLnJvdW5kKE51bWJlcihtc2cueSkgfHwgMCk7CiAgICBpZiAoIXRhYklkIHx8ICFjaHJvbWUuZGVidWdnZXIpIHsKICAgICAgc2VuZFJlc3BvbnNlKHsgb2s6IGZhbHNlLCBlcnJvcjogImRlYnVnZ2VyIHVuYXZhaWxhYmxlIiB9KTsKICAgICAgcmV0dXJuIGZhbHNlOwogICAgfQogICAgY29uc3QgdGFyZ2V0ID0geyB0YWJJZCB9OwogICAgY2hyb21lLmRlYnVnZ2VyLmF0dGFjaCh0YXJnZXQsICIxLjMiLCAoKSA9PiB7CiAgICAgIGlmIChjaHJvbWUucnVudGltZS5sYXN0RXJyb3IpIHsKICAgICAgICBzZW5kUmVzcG9uc2UoeyBvazogZmFsc2UsIGVycm9yOiBjaHJvbWUucnVudGltZS5sYXN0RXJyb3IubWVzc2FnZSB9KTsKICAgICAgICByZXR1cm47CiAgICAgIH0KICAgICAgY2hyb21lLmRlYnVnZ2VyLnNlbmRDb21tYW5kKHRhcmdldCwgIklucHV0LmRpc3BhdGNoTW91c2VFdmVudCIsIHsgdHlwZTogIm1vdXNlTW92ZWQiLCB4OiBoeCwgeTogaHkgfSwgKCkgPT4gewogICAgICAgIHNldFRpbWVvdXQoKCkgPT4gewogICAgICAgICAgY2hyb21lLmRlYnVnZ2VyLnNlbmRDb21tYW5kKHRhcmdldCwgIklucHV0LmRpc3BhdGNoTW91c2VFdmVudCIsIHsgdHlwZTogIm1vdXNlTW92ZWQiLCB4LCB5IH0sICgpID0+IHsKICAgICAgICAgICAgc2V0VGltZW91dCgoKSA9PiB7CiAgICAgICAgICAgICAgY2hyb21lLmRlYnVnZ2VyLnNlbmRDb21tYW5kKHRhcmdldCwgIklucHV0LmRpc3BhdGNoTW91c2VFdmVudCIsIHsgdHlwZTogIm1vdXNlUHJlc3NlZCIsIHgsIHksIGJ1dHRvbjogImxlZnQiLCBjbGlja0NvdW50OiAxIH0sICgpID0+IHsKICAgICAgICAgICAgICAgIHNldFRpbWVvdXQoKCkgPT4gewogICAgICAgICAgICAgICAgICBjaHJvbWUuZGVidWdnZXIuc2VuZENvbW1hbmQodGFyZ2V0LCAiSW5wdXQuZGlzcGF0Y2hNb3VzZUV2ZW50IiwgeyB0eXBlOiAibW91c2VSZWxlYXNlZCIsIHgsIHksIGJ1dHRvbjogImxlZnQiLCBjbGlja0NvdW50OiAxIH0sICgpID0+IHsKICAgICAgICAgICAgICAgICAgICBzZXRUaW1lb3V0KCgpID0+IHsKICAgICAgICAgICAgICAgICAgICAgIGNocm9tZS5kZWJ1Z2dlci5kZXRhY2godGFyZ2V0LCAoKSA9PiB7CiAgICAgICAgICAgICAgICAgICAgICAgIHNlbmRSZXNwb25zZSh7IG9rOiB0cnVlIH0pOwogICAgICAgICAgICAgICAgICAgICAgfSk7CiAgICAgICAgICAgICAgICAgICAgfSwgMTIwKTsKICAgICAgICAgICAgICAgICAgfSk7CiAgICAgICAgICAgICAgICB9LCA2MCk7CiAgICAgICAgICAgICAgfSk7CiAgICAgICAgICAgIH0sIDE0MCk7CiAgICAgICAgICB9KTsKICAgICAgICB9LCAzODApOwogICAgICB9KTsKICAgIH0pOwogICAgcmV0dXJuIHRydWU7CiAgfQoKICBpZiAobXNnLnR5cGUgPT09ICJHSEVQQ0xJUF9UUlVTVEVEX0hPVkVSIikgewogICAgY29uc3QgdGFiSWQgPSBfc2VuZGVyICYmIF9zZW5kZXIudGFiICYmIF9zZW5kZXIudGFiLmlkOwogICAgY29uc3QgeCA9IE1hdGgucm91bmQoTnVtYmVyKG1zZy54KSB8fCAwKTsKICAgIGNvbnN0IHkgPSBNYXRoLnJvdW5kKE51bWJlcihtc2cueSkgfHwgMCk7CiAgICBpZiAoIXRhYklkIHx8ICFjaHJvbWUuZGVidWdnZXIpIHsKICAgICAgc2VuZFJlc3BvbnNlKHsgb2s6IGZhbHNlLCBlcnJvcjogImRlYnVnZ2VyIHVuYXZhaWxhYmxlIiB9KTsKICAgICAgcmV0dXJuIGZhbHNlOwogICAgfQogICAgY29uc3QgdGFyZ2V0ID0geyB0YWJJZCB9OwogICAgY2hyb21lLmRlYnVnZ2VyLmF0dGFjaCh0YXJnZXQsICIxLjMiLCAoKSA9PiB7CiAgICAgIGlmIChjaHJvbWUucnVudGltZS5sYXN0RXJyb3IpIHsKICAgICAgICBzZW5kUmVzcG9uc2UoeyBvazogZmFsc2UsIGVycm9yOiBjaHJvbWUucnVudGltZS5sYXN0RXJyb3IubWVzc2FnZSB9KTsKICAgICAgICByZXR1cm47CiAgICAgIH0KICAgICAgY2hyb21lLmRlYnVnZ2VyLnNlbmRDb21tYW5kKHRhcmdldCwgIklucHV0LmRpc3BhdGNoTW91c2VFdmVudCIsIHsgdHlwZTogIm1vdXNlTW92ZWQiLCB4LCB5IH0sICgpID0+IHsKICAgICAgICBzZXRUaW1lb3V0KCgpID0+IHsKICAgICAgICAgIGNocm9tZS5kZWJ1Z2dlci5kZXRhY2godGFyZ2V0LCAoKSA9PiB7CiAgICAgICAgICAgIHNlbmRSZXNwb25zZSh7IG9rOiB0cnVlIH0pOwogICAgICAgICAgfSk7CiAgICAgICAgfSwgMTIwKTsKICAgICAgfSk7CiAgICB9KTsKICAgIHJldHVybiB0cnVlOwogIH0KCiAgaWYgKG1zZy50eXBlID09PSAiR0hFUENMSVBfVFJVU1RFRF9DTElDSyIpIHsKICAgIGNvbnN0IHRhYklkID0gX3NlbmRlciAmJiBfc2VuZGVyLnRhYiAmJiBfc2VuZGVyLnRhYi5pZDsKICAgIGNvbnN0IHggPSBNYXRoLnJvdW5kKE51bWJlcihtc2cueCkgfHwgMCk7CiAgICBjb25zdCB5ID0gTWF0aC5yb3VuZChOdW1iZXIobXNnLnkpIHx8IDApOwogICAgaWYgKCF0YWJJZCB8fCAhY2hyb21lLmRlYnVnZ2VyKSB7CiAgICAgIHNlbmRSZXNwb25zZSh7IG9rOiBmYWxzZSwgZXJyb3I6ICJkZWJ1Z2dlciB1bmF2YWlsYWJsZSIgfSk7CiAgICAgIHJldHVybiBmYWxzZTsKICAgIH0KICAgIGNvbnN0IHRhcmdldCA9IHsgdGFiSWQgfTsKICAgIGNocm9tZS5kZWJ1Z2dlci5hdHRhY2godGFyZ2V0LCAiMS4zIiwgKCkgPT4gewogICAgICBpZiAoY2hyb21lLnJ1bnRpbWUubGFzdEVycm9yKSB7CiAgICAgICAgc2VuZFJlc3BvbnNlKHsgb2s6IGZhbHNlLCBlcnJvcjogY2hyb21lLnJ1bnRpbWUubGFzdEVycm9yLm1lc3NhZ2UgfSk7CiAgICAgICAgcmV0dXJuOwogICAgICB9CiAgICAgIGNocm9tZS5kZWJ1Z2dlci5zZW5kQ29tbWFuZCh0YXJnZXQsICJJbnB1dC5kaXNwYXRjaE1vdXNlRXZlbnQiLCB7IHR5cGU6ICJtb3VzZU1vdmVkIiwgeCwgeSB9LCAoKSA9PiB7CiAgICAgICAgY2hyb21lLmRlYnVnZ2VyLnNlbmRDb21tYW5kKHRhcmdldCwgIklucHV0LmRpc3BhdGNoTW91c2VFdmVudCIsIHsgdHlwZTogIm1vdXNlUHJlc3NlZCIsIHgsIHksIGJ1dHRvbjogImxlZnQiLCBjbGlja0NvdW50OiAxIH0sICgpID0+IHsKICAgICAgICAgIHNldFRpbWVvdXQoKCkgPT4gewogICAgICAgICAgICBjaHJvbWUuZGVidWdnZXIuc2VuZENvbW1hbmQodGFyZ2V0LCAiSW5wdXQuZGlzcGF0Y2hNb3VzZUV2ZW50IiwgeyB0eXBlOiAibW91c2VSZWxlYXNlZCIsIHgsIHksIGJ1dHRvbjogImxlZnQiLCBjbGlja0NvdW50OiAxIH0sICgpID0+IHsKICAgICAgICAgICAgICBzZXRUaW1lb3V0KCgpID0+IHsKICAgICAgICAgICAgICAgIGNocm9tZS5kZWJ1Z2dlci5kZXRhY2godGFyZ2V0LCAoKSA9PiB7CiAgICAgICAgICAgICAgICAgIHNlbmRSZXNwb25zZSh7IG9rOiB0cnVlIH0pOwogICAgICAgICAgICAgICAgfSk7CiAgICAgICAgICAgICAgfSwgMTIwKTsKICAgICAgICAgICAgfSk7CiAgICAgICAgICB9LCA2MCk7CiAgICAgICAgfSk7CiAgICAgIH0pOwogICAgfSk7CiAgICByZXR1cm4gdHJ1ZTsKICB9CgogIHJldHVybiBmYWxzZTsKfSk7Cg==")
        c_bytes = _b64.b64decode("Ly8gR2hlcENsaXAgQ2hhdEdQVCBQbHVzIEhlbHBlciDigJQgQ29udGVudCBTY3JpcHQgKHYxLjEpCi8vIFJ1bnMgT05MWSBpbnNpZGUgdGhlIHVzZXIncyBvd24gbG9nZ2VkLWluIGh0dHBzOi8vY2hhdGdwdC5jb20gdGFiLgovLyBCdWxsZXRwcm9vZiBnZW5lcmF0ZWQtaW1hZ2UgZGV0ZWN0aW9uICsgaW5kZXBlbmRlbnQga2VlcGFsaXZlIGhlYXJ0YmVhdCArIGZldGNoIHRpbWVvdXRzLgoKKGZ1bmN0aW9uICgpIHsKICBpZiAod2luZG93Ll9fZ2hlcGNsaXBDZ3B0SW5pdCkgcmV0dXJuOwogIHdpbmRvdy5fX2doZXBjbGlwQ2dwdEluaXQgPSB0cnVlOwoKICBsZXQgYnVzeSA9IGZhbHNlOwogIGxldCBjb25uZWN0ZWQgPSBmYWxzZTsKICBsZXQgbG9jYWxQYXVzZWQgPSBmYWxzZTsKICBsZXQgcGlsbEVsID0gbnVsbDsKICBsZXQgcGlsbFRleHRFbCA9IG51bGw7CiAgbGV0IHBpbGxCdG5FbCA9IG51bGw7CgogIGZ1bmN0aW9uIHNsZWVwKG1zKSB7CiAgICAvLyBVc2UgYmFja2dyb3VuZCBTZXJ2aWNlIFdvcmtlciB0aW1lciB3aGVuIHRhYi93aW5kb3cgaXMgaGlkZGVuIHNvIENocm9tZSBORVZFUiB0aHJvdHRsZXMgc2V0VGltZW91dCB0byA2MHMhCiAgICBpZiAoZG9jdW1lbnQuaGlkZGVuICYmIG1zID49IDEwMCAmJiBtcyA8PSAyNTAwMCkgewogICAgICByZXR1cm4gYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX1NMRUVQIiwgbXMgfSkudGhlbigoKSA9PiB1bmRlZmluZWQpOwogICAgfQogICAgcmV0dXJuIG5ldyBQcm9taXNlKChyZXNvbHZlKSA9PiBzZXRUaW1lb3V0KHJlc29sdmUsIG1zKSk7CiAgfQoKICBmdW5jdGlvbiBiZ1NlbmQocGF5bG9hZCkgewogICAgcmV0dXJuIG5ldyBQcm9taXNlKChyZXNvbHZlKSA9PiB7CiAgICAgIGxldCBzZXR0bGVkID0gZmFsc2U7CiAgICAgIGNvbnN0IHRpZCA9IHNldFRpbWVvdXQoKCkgPT4gewogICAgICAgIGlmICghc2V0dGxlZCkgewogICAgICAgICAgc2V0dGxlZCA9IHRydWU7CiAgICAgICAgICByZXNvbHZlKHsgb2s6IGZhbHNlLCBlcnJvcjogIkV4dGVuc2lvbiBtZXNzYWdlIHRpbWVvdXQiIH0pOwogICAgICAgIH0KICAgICAgfSwgMjgwMDApOwogICAgICB0cnkgewogICAgICAgIGNocm9tZS5ydW50aW1lLnNlbmRNZXNzYWdlKHBheWxvYWQsIChyZXNwKSA9PiB7CiAgICAgICAgICBpZiAoc2V0dGxlZCkgcmV0dXJuOwogICAgICAgICAgc2V0dGxlZCA9IHRydWU7CiAgICAgICAgICBjbGVhclRpbWVvdXQodGlkKTsKICAgICAgICAgIGlmIChjaHJvbWUucnVudGltZS5sYXN0RXJyb3IpIHsKICAgICAgICAgICAgcmVzb2x2ZSh7IG9rOiBmYWxzZSwgZXJyb3I6IGNocm9tZS5ydW50aW1lLmxhc3RFcnJvci5tZXNzYWdlIH0pOwogICAgICAgICAgfSBlbHNlIHsKICAgICAgICAgICAgcmVzb2x2ZShyZXNwIHx8IHsgb2s6IGZhbHNlLCBlcnJvcjogIkVtcHR5IHJlc3BvbnNlIiB9KTsKICAgICAgICAgIH0KICAgICAgICB9KTsKICAgICAgfSBjYXRjaCAoZSkgewogICAgICAgIGlmICghc2V0dGxlZCkgewogICAgICAgICAgc2V0dGxlZCA9IHRydWU7CiAgICAgICAgICBjbGVhclRpbWVvdXQodGlkKTsKICAgICAgICAgIHJlc29sdmUoeyBvazogZmFsc2UsIGVycm9yOiBTdHJpbmcoZSkgfSk7CiAgICAgICAgfQogICAgICB9CiAgICB9KTsKICB9CgogIGZ1bmN0aW9uIGVuc3VyZVBpbGwoKSB7CiAgICBpZiAocGlsbEVsICYmIGRvY3VtZW50LmJvZHkgJiYgZG9jdW1lbnQuYm9keS5jb250YWlucyhwaWxsRWwpKSByZXR1cm47CiAgICBpZiAoIWRvY3VtZW50LmJvZHkpIHJldHVybjsKICAgIHBpbGxFbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoImRpdiIpOwogICAgcGlsbEVsLmlkID0gImdoZXBjbGlwLWNncHQtcGlsbCI7CiAgICBPYmplY3QuYXNzaWduKHBpbGxFbC5zdHlsZSwgewogICAgICBwb3NpdGlvbjogImZpeGVkIiwKICAgICAgcmlnaHQ6ICIxOHB4IiwKICAgICAgYm90dG9tOiAiODRweCIsCiAgICAgIHpJbmRleDogIjk5OTk5OSIsCiAgICAgIGRpc3BsYXk6ICJmbGV4IiwKICAgICAgYWxpZ25JdGVtczogImNlbnRlciIsCiAgICAgIGdhcDogIjlweCIsCiAgICAgIHBhZGRpbmc6ICI4cHggMTNweCIsCiAgICAgIGJvcmRlclJhZGl1czogIjk5OXB4IiwKICAgICAgYmFja2dyb3VuZDogInJnYmEoMTgsIDI0LCAxNywgMC45NCkiLAogICAgICBib3JkZXI6ICIxLjVweCBzb2xpZCByZ2JhKDE5NSwgMjM1LCAxNTEsIDAuNTUpIiwKICAgICAgY29sb3I6ICIjZjFmNWVlIiwKICAgICAgZm9udEZhbWlseTogIi1hcHBsZS1zeXN0ZW0sIEJsaW5rTWFjU3lzdGVtRm9udCwgc2Fucy1zZXJpZiIsCiAgICAgIGZvbnRTaXplOiAiMTJweCIsCiAgICAgIGZvbnRXZWlnaHQ6ICI2MDAiLAogICAgICBib3hTaGFkb3c6ICIwIDEwcHggMzBweCByZ2JhKDAsMCwwLDAuNDUpIiwKICAgICAgYmFja2Ryb3BGaWx0ZXI6ICJibHVyKDEwcHgpIiwKICAgIH0pOwogICAgcGlsbFRleHRFbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoInNwYW4iKTsKICAgIHBpbGxUZXh0RWwudGV4dENvbnRlbnQgPSAi8J+MvyBHaGVwQ2xpcCB2MS41LjA6IMSQYW5nIGvhur90IG7hu5FpLi4uIjsKICAgIHBpbGxCdG5FbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoImJ1dHRvbiIpOwogICAgcGlsbEJ0bkVsLnRleHRDb250ZW50ID0gIuKPuCI7CiAgICBwaWxsQnRuRWwudGl0bGUgPSAiVOG6oW0gZOG7q25nIC8gVGnhur9wIHThu6VjIjsKICAgIE9iamVjdC5hc3NpZ24ocGlsbEJ0bkVsLnN0eWxlLCB7CiAgICAgIGJvcmRlcjogIjFweCBzb2xpZCByZ2JhKDE5NSwyMzUsMTUxLDAuMzUpIiwKICAgICAgYmFja2dyb3VuZDogInJnYmEoMTk1LDIzNSwxNTEsMC4xNCkiLAogICAgICBjb2xvcjogIiNjM2ViOTciLAogICAgICBib3JkZXJSYWRpdXM6ICI5OTlweCIsCiAgICAgIHBhZGRpbmc6ICIycHggOHB4IiwKICAgICAgY3Vyc29yOiAicG9pbnRlciIsCiAgICAgIGZvbnRTaXplOiAiMTFweCIsCiAgICAgIGZvbnRXZWlnaHQ6ICI3MDAiLAogICAgfSk7CiAgICBwaWxsQnRuRWwuYWRkRXZlbnRMaXN0ZW5lcigiY2xpY2siLCBhc3luYyAoKSA9PiB7CiAgICAgIGlmIChwaWxsQnRuRWwudGV4dENvbnRlbnQgPT09ICLimqEiKSB7CiAgICAgICAgc2V0UGlsbCgi4pqhIMSQYW5nIGNodXnhu4NuIHNhbmcgbmljayBDaGF0R1BUIG7DoHkuLi4iLCAi4o+4Iik7CiAgICAgICAgbG9jYWxQYXVzZWQgPSBmYWxzZTsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC90YWtlb3ZlciIsIGJvZHk6IHsgd29ya2VyX2lkOiBXT1JLRVJfSUQgfSB9KTsKICAgICAgICByZXR1cm47CiAgICAgIH0KICAgICAgbG9jYWxQYXVzZWQgPSAhbG9jYWxQYXVzZWQ7CiAgICAgIGlmIChsb2NhbFBhdXNlZCkgewogICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3BhdXNlIiwgYm9keTogeyByZWFzb246ICJU4bqhbSBk4burbmcgdOG7qyB0YWIgQ2hhdEdQVCIgfSB9KTsKICAgICAgICBzZXRQaWxsKCLij7ggR2hlcENsaXA6IMSQw6MgdOG6oW0gZOG7q25nIiwgIuKWtiIpOwogICAgICB9IGVsc2UgewogICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3Jlc3VtZSIsIGJvZHk6IHt9IH0pOwogICAgICAgIHNldFBpbGwoIvCfjL8gR2hlcENsaXA6IMSQw6MgdGnhur9wIHThu6VjLi4uIiwgIuKPuCIpOwogICAgICB9CiAgICB9KTsKICAgIHBpbGxFbC5hcHBlbmRDaGlsZChwaWxsVGV4dEVsKTsKICAgIHBpbGxFbC5hcHBlbmRDaGlsZChwaWxsQnRuRWwpOwogICAgZG9jdW1lbnQuYm9keS5hcHBlbmRDaGlsZChwaWxsRWwpOwogIH0KCiAgZnVuY3Rpb24gc2V0UGlsbCh0ZXh0LCBidG5UZXh0KSB7CiAgICBlbnN1cmVQaWxsKCk7CiAgICBpZiAocGlsbFRleHRFbCkgcGlsbFRleHRFbC50ZXh0Q29udGVudCA9IHRleHQ7CiAgICBpZiAoYnRuVGV4dCAmJiBwaWxsQnRuRWwpIHBpbGxCdG5FbC50ZXh0Q29udGVudCA9IGJ0blRleHQ7CiAgfQoKICBmdW5jdGlvbiBiYXNlNjRUb0Jsb2IoYjY0LCBtaW1lKSB7CiAgICBjb25zdCBiaW4gPSBhdG9iKGI2NCk7CiAgICBjb25zdCBhcnIgPSBuZXcgVWludDhBcnJheShiaW4ubGVuZ3RoKTsKICAgIGZvciAobGV0IGkgPSAwOyBpIDwgYmluLmxlbmd0aDsgaSsrKSBhcnJbaV0gPSBiaW4uY2hhckNvZGVBdChpKTsKICAgIHJldHVybiBuZXcgQmxvYihbYXJyXSwgeyB0eXBlOiBtaW1lIH0pOwogIH0KCiAgZnVuY3Rpb24gYmxvYlRvQmFzZTY0KGJsb2IpIHsKICAgIHJldHVybiBuZXcgUHJvbWlzZSgocmVzb2x2ZSwgcmVqZWN0KSA9PiB7CiAgICAgIGNvbnN0IHJlYWRlciA9IG5ldyBGaWxlUmVhZGVyKCk7CiAgICAgIHJlYWRlci5vbmxvYWRlbmQgPSAoKSA9PiByZXNvbHZlKFN0cmluZyhyZWFkZXIucmVzdWx0IHx8ICIiKSk7CiAgICAgIHJlYWRlci5vbmVycm9yID0gcmVqZWN0OwogICAgICByZWFkZXIucmVhZEFzRGF0YVVSTChibG9iKTsKICAgIH0pOwogIH0KCiAgZnVuY3Rpb24gZ2V0Q29tcG9zZXJFbCgpIHsKICAgIHJldHVybiAoCiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3IoIiNwcm9tcHQtdGV4dGFyZWEiKSB8fAogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdkaXZbY29udGVudGVkaXRhYmxlPSJ0cnVlIl1bcm9sZT0idGV4dGJveCJdJykgfHwKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcigidGV4dGFyZWEiKQogICAgKTsKICB9CgogIGZ1bmN0aW9uIGdldEZpbGVJbnB1dEVsKCkgewogICAgY29uc3QgYWxsID0gQXJyYXkuZnJvbShkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCdpbnB1dFt0eXBlPSJmaWxlIl0nKSk7CiAgICByZXR1cm4gYWxsLmZpbmQoKGVsKSA9PiAhZWwuZGlzYWJsZWQgJiYgKCFlbC5hY2NlcHQgfHwgZWwuYWNjZXB0LmluY2x1ZGVzKCJpbWFnZSIpIHx8IGVsLmFjY2VwdC5pbmNsdWRlcygiKiIpKSkgfHwgYWxsWzBdIHx8IG51bGw7CiAgfQoKICBmdW5jdGlvbiBnZXRTZW5kQnV0dG9uKCkgewogICAgY29uc3QgY29tcCA9IGdldENvbXBvc2VyRWwoKTsKICAgIGNvbnN0IGZvcm0gPSAoY29tcCAmJiBjb21wLmNsb3Nlc3QoImZvcm0iKSkgfHwgZG9jdW1lbnQucXVlcnlTZWxlY3RvcigiZm9ybSIpIHx8IGRvY3VtZW50OwogICAgcmV0dXJuICgKICAgICAgZm9ybS5xdWVyeVNlbGVjdG9yKCdidXR0b25bZGF0YS10ZXN0aWQ9InNlbmQtYnV0dG9uIl0nKSB8fAogICAgICBmb3JtLnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvblt0eXBlPSJzdWJtaXQiXTpub3QoW2FyaWEtbGFiZWwqPSJ2b2ljZSJdKTpub3QoW2FyaWEtbGFiZWwqPSJ0aG/huqFpIl0pJykgfHwKICAgICAgZm9ybS5xdWVyeVNlbGVjdG9yKCdidXR0b25bYXJpYS1sYWJlbCo9IlNlbmQiXScpIHx8CiAgICAgIGZvcm0ucXVlcnlTZWxlY3RvcignYnV0dG9uW2FyaWEtbGFiZWwqPSJH4butaSJdJykKICAgICk7CiAgfQoKICBhc3luYyBmdW5jdGlvbiBjbGVhckNvbXBvc2VyQXR0YWNobWVudHMoKSB7CiAgICBjb25zdCBmb3JtID0gKGdldENvbXBvc2VyRWwoKSAmJiBnZXRDb21wb3NlckVsKCkuY2xvc2VzdCgiZm9ybSIpKSB8fCBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCJmb3JtIik7CiAgICBpZiAoIWZvcm0pIHJldHVybjsKICAgIC8vIENsaWNrIGFueSBsZWZ0b3ZlciAicmVtb3ZlIGF0dGFjaG1lbnQiIGJ1dHRvbnMgc28gZmFpbGVkIGltYWdlcyBORVZFUiBwaWxlIHVwIQogICAgZm9yIChsZXQgcm91bmQgPSAwOyByb3VuZCA8IDEwOyByb3VuZCsrKSB7CiAgICAgIGNvbnN0IHJtQnRuID0gZm9ybS5xdWVyeVNlbGVjdG9yKAogICAgICAgICdidXR0b25bYXJpYS1sYWJlbCo9IlJlbW92ZSJdLCBidXR0b25bYXJpYS1sYWJlbCo9IljDs2EiXSwgYnV0dG9uW2FyaWEtbGFiZWwqPSJYb8OhIl0sIGJ1dHRvblthcmlhLWxhYmVsKj0iRGVsZXRlIl0nCiAgICAgICk7CiAgICAgIGlmICghcm1CdG4pIGJyZWFrOwogICAgICBybUJ0bi5jbGljaygpOwogICAgICBhd2FpdCBzbGVlcCgyMjApOwogICAgfQogIH0KCiAgZnVuY3Rpb24gaXNBY3RpdmVseUdlbmVyYXRpbmcoKSB7CiAgICAvLyBPTkxZIGNoZWNrIHN0b3AtYnV0dG9uIGluc2lkZSBjb21wb3NlciBmb3JtIChhdm9pZHMgZmFsc2UgcG9zaXRpdmVzIGZyb20gYXVkaW8vc2lkZWJhciBpY29ucyEpCiAgICBjb25zdCBmb3JtID0gKGdldENvbXBvc2VyRWwoKSAmJiBnZXRDb21wb3NlckVsKCkuY2xvc2VzdCgiZm9ybSIpKSB8fCBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCJmb3JtIik7CiAgICBpZiAoZm9ybSAmJiBmb3JtLnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvbltkYXRhLXRlc3RpZD0ic3RvcC1idXR0b24iXScpKSB7CiAgICAgIHJldHVybiB0cnVlOwogICAgfQogICAgcmV0dXJuIGZhbHNlOwogIH0KCiAgZnVuY3Rpb24gZGV0ZWN0QmxvY2tPclJhdGVMaW1pdCgpIHsKICAgIGNvbnN0IGJvZHlUZXh0ID0gKGRvY3VtZW50LmJvZHkgJiYgZG9jdW1lbnQuYm9keS5pbm5lclRleHQpID8gZG9jdW1lbnQuYm9keS5pbm5lclRleHQuc2xpY2UoLTIyMDApLnRvTG93ZXJDYXNlKCkgOiAiIjsKICAgIGlmIChkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdpZnJhbWVbc3JjKj0iY2hhbGxlbmdlcy5jbG91ZGZsYXJlLmNvbSJdJykgfHwgYm9keVRleHQuaW5jbHVkZXMoInZlcmlmeSB5b3UgYXJlIGh1bWFuIikpIHsKICAgICAgcmV0dXJuICJDaGF0R1BUIHnDqnUgY+G6p3UgeMOhYyBtaW5oIHRyw6puIHRyw6xuaCBkdXnhu4d0IOKAlCBow6N5IHjhu60gbMO9IHLhu5NpIGLhuqVtIFRp4bq/cCB04bulYy4iOwogICAgfQogICAgaWYgKAogICAgICBib2R5VGV4dC5pbmNsdWRlcygieW91J3ZlIHJlYWNoZWQgeW91ciBpbWFnZSBjcmVhdGlvbiBsaW1pdCIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJpbWFnZSBnZW5lcmF0aW9uIGxpbWl0IikgfHwKICAgICAgYm9keVRleHQuaW5jbHVkZXMoImNyZWF0aW5nIGltYWdlcyB0b28gcXVpY2tseSIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJnZW5lcmF0aW5nIGltYWdlcyB0b28gcXVpY2tseSIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJyZWFjaGVkIHRoZSBjdXJyZW50IHVzYWdlIGNhcCIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJ0b28gbWFueSByZXF1ZXN0cyIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJyYXRlIGxpbWl0IikgfHwKICAgICAgYm9keVRleHQuaW5jbHVkZXMoIsSR4bqhdCDEkeG6v24gZ2nhu5tpIGjhuqFuIHThuqFvIGjDrG5oIOG6o25oIikgfHwKICAgICAgYm9keVRleHQuaW5jbHVkZXMoImdp4bubaSBo4bqhbiB04bqhbyBow6xuaCDhuqNuaCIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJnaeG7m2kgaOG6oW4gdOG6oW8g4bqjbmgiKSB8fAogICAgICBib2R5VGV4dC5pbmNsdWRlcygidOG6oW8gaMOsbmgg4bqjbmggcXXDoSBuaGFuaCIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJ04bqhbyDhuqNuaCBxdcOhIG5oYW5oIikgfHwKICAgICAgYm9keVRleHQuaW5jbHVkZXMoInF1w6Egbmhp4buBdSB5w6p1IGPhuqd1IikgfHwKICAgICAgYm9keVRleHQuaW5jbHVkZXMoIsSR4bqhdCBnaeG7m2kgaOG6oW4iKSB8fAogICAgICBib2R5VGV4dC5pbmNsdWRlcygidnVpIGzDsm5nIHRo4butIGzhuqFpIHNhdSIpCiAgICApIHsKICAgICAgcmV0dXJuICJOaWNrIENoYXRHUFQgbsOgeSDEkcOjIGNo4bqhbSBnaeG7m2kgaOG6oW4gdOG6oW8g4bqjbmggdOG6oW0gdGjhu51pIOKAlCBow6N5IGLhuqVtIOKaoSB0csOqbiBDaHJvbWUgbmljayAyIMSR4buDIMSR4buVaSBuaWNrIChob+G6t2MgxJHhu6NpIHbDoGkgcGjDunQgcuG7k2kgYuG6pW0gVGnhur9wIHThu6VjKS4iOwogICAgfQogICAgcmV0dXJuIG51bGw7CiAgfQoKICBmdW5jdGlvbiBzbmFwc2hvdEV4aXN0aW5nSW1nU3JjcygpIHsKICAgIGNvbnN0IHNldCA9IG5ldyBTZXQoKTsKICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoImltZyIpLmZvckVhY2goKGltZykgPT4gewogICAgICBpZiAoaW1nLnNyYykgc2V0LmFkZChpbWcuc3JjKTsKICAgIH0pOwogICAgcmV0dXJuIHNldDsKICB9CgogIGZ1bmN0aW9uIGdldFJlbmRlcmVkSW1nU2l6ZShpbWcpIHsKICAgIGNvbnN0IHJlY3QgPSBpbWcuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICBjb25zdCBudyA9IGltZy5uYXR1cmFsV2lkdGggfHwgMDsKICAgIGNvbnN0IG5oID0gaW1nLm5hdHVyYWxIZWlnaHQgfHwgMDsKICAgIHJldHVybiB7IG53LCBuaCwgcnc6IHJlY3Qud2lkdGggfHwgMCwgcmg6IHJlY3QuaGVpZ2h0IHx8IDAgfTsKICB9CgogIGZ1bmN0aW9uIGlzTGlrZWx5R2VuZXJhdGVkSW1nKGltZykgewogICAgaWYgKCFpbWcgfHwgIWltZy5zcmMpIHJldHVybiBmYWxzZTsKICAgIGNvbnN0IHNyYyA9IGltZy5zcmM7CiAgICBpZiAoc3JjLnN0YXJ0c1dpdGgoImRhdGE6aW1hZ2Uvc3ZnIikgfHwgc3JjLmluY2x1ZGVzKCJmYXZpY29uIikgfHwgc3JjLmluY2x1ZGVzKCJhdmF0YXIiKSkgcmV0dXJuIGZhbHNlOwogICAgLy8gRXhjbHVkZSBjb21wb3NlciBhdHRhY2htZW50IHByZXZpZXdzLCBzaWRlYmFyLCBhbmQgdXNlcidzIG93biB1cGxvYWRlZCBwcm9tcHQgaW1hZ2UhCiAgICBpZiAoaW1nLmNsb3Nlc3QoImZvcm0iKSkgcmV0dXJuIGZhbHNlOwogICAgaWYgKGltZy5jbG9zZXN0KCdbZGF0YS1tZXNzYWdlLWF1dGhvci1yb2xlPSJ1c2VyIl0nKSkgcmV0dXJuIGZhbHNlOwogICAgaWYgKGltZy5jbG9zZXN0KCJuYXYiKSB8fCBpbWcuY2xvc2VzdCgiYXNpZGUiKSkgcmV0dXJuIGZhbHNlOwoKICAgIGNvbnN0IHsgbncsIG5oLCBydywgcmggfSA9IGdldFJlbmRlcmVkSW1nU2l6ZShpbWcpOwogICAgLy8gTXVzdCBiZSBhIHJlYWwgZ2VuZXJhdGVkIGltYWdlICg+PSAyNTZweCBuYXR1cmFsIEFORCA+PSAxNjBweCByZW5kZXJlZCDigJQgc2tpcHMgNzJweCB1c2VyIHVwbG9hZCB0aHVtYm5haWxzISkKICAgIGlmIChudyA8IDI1NiB8fCBuaCA8IDI1NikgcmV0dXJuIGZhbHNlOwogICAgaWYgKHJ3IDwgMTYwIHx8IHJoIDwgMTYwKSByZXR1cm4gZmFsc2U7CgogICAgLy8gRXhjbHVkZSBDaGF0R1BUJ3MgdGVtcG9yYXJ5IGJsdXJyZWQgcHJvZ3Jlc3Mgb3ZlcmxheQogICAgY29uc3QgY3MgPSB3aW5kb3cuZ2V0Q29tcHV0ZWRTdHlsZShpbWcpOwogICAgaWYgKGNzICYmIGNzLmZpbHRlciAmJiBjcy5maWx0ZXIuaW5jbHVkZXMoImJsdXIiKSkgcmV0dXJuIGZhbHNlOwoKICAgIHJldHVybiB0cnVlOwogIH0KCiAgZnVuY3Rpb24gZ2V0QXNzaXN0YW50VHVybkVscygpIHsKICAgIGNvbnN0IHR1cm5zID0gQXJyYXkuZnJvbShkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCdbZGF0YS1tZXNzYWdlLWF1dGhvci1yb2xlPSJhc3Npc3RhbnQiXScpKTsKICAgIGlmICh0dXJucy5sZW5ndGgpIHJldHVybiB0dXJuczsKICAgIHJldHVybiBBcnJheS5mcm9tKGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJ2FydGljbGVbZGF0YS10ZXN0aWRePSJjb252ZXJzYXRpb24tdHVybi0iXScpKS5maWx0ZXIoCiAgICAgIChhKSA9PiAhYS5xdWVyeVNlbGVjdG9yKCdbZGF0YS1tZXNzYWdlLWF1dGhvci1yb2xlPSJ1c2VyIl0nKQogICAgKTsKICB9CgogIGZ1bmN0aW9uIGZpbmROZXdlc3RHZW5lcmF0ZWRJbWcoZXhpc3RpbmdTcmNzLCBtaW5Bc3Npc3RhbnRUdXJuSWR4ID0gMCkgewogICAgbGV0IGFsbCA9IFtdOwogICAgaWYgKG1pbkFzc2lzdGFudFR1cm5JZHggPiAwKSB7CiAgICAgIC8vIFNUUklDVCBUVVJOIFNDT1BJTkc6IE9OTFkgaW5zcGVjdCBpbWFnZXMgaW5zaWRlIGJyYW5kLW5ldyBhc3Npc3RhbnQgcmVwbGllcyBjcmVhdGVkIEFGVEVSIHRoaXMgcHJvbXB0IQogICAgICAvLyBFbGltaW5hdGVzIDEwMCUgb2Ygc2hpZnRlZC9kdXBsaWNhdGUgb3V0Zml0cyBmcm9tIG9sZGVyIHR1cm5zIG9yIGRlbGF5ZWQgcHJldmlvdXMgcmVuZGVycy4KICAgICAgY29uc3QgdHVybnMgPSBnZXRBc3Npc3RhbnRUdXJuRWxzKCk7CiAgICAgIGlmICh0dXJucy5sZW5ndGggPD0gbWluQXNzaXN0YW50VHVybklkeCkgcmV0dXJuIG51bGw7CiAgICAgIGZvciAobGV0IGkgPSBtaW5Bc3Npc3RhbnRUdXJuSWR4OyBpIDwgdHVybnMubGVuZ3RoOyBpKyspIHsKICAgICAgICB0dXJuc1tpXS5xdWVyeVNlbGVjdG9yQWxsKCJpbWciKS5mb3JFYWNoKChpbWcpID0+IGFsbC5wdXNoKGltZykpOwogICAgICB9CiAgICB9IGVsc2UgewogICAgICBhbGwgPSBBcnJheS5mcm9tKGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoImltZyIpKTsKICAgIH0KICAgIGNvbnN0IGZyZXNoID0gW107CiAgICBmb3IgKGNvbnN0IGltZyBvZiBhbGwpIHsKICAgICAgaWYgKCFpbWcuY29tcGxldGUpIGNvbnRpbnVlOwogICAgICBpZiAoIWlzTGlrZWx5R2VuZXJhdGVkSW1nKGltZykpIGNvbnRpbnVlOwogICAgICBpZiAoZXhpc3RpbmdTcmNzLmhhcyhpbWcuc3JjKSkgY29udGludWU7CiAgICAgIGZyZXNoLnB1c2goaW1nKTsKICAgIH0KICAgIGlmICghZnJlc2gubGVuZ3RoKSByZXR1cm4gbnVsbDsKICAgIC8vIEFsd2F5cyBwaWNrIHRoZSBuZXdlc3QgKGJvdHRvbS1tb3N0KSBoaWdoLXJlcyBnZW5lcmF0ZWQgaW1hZ2UgaW4gdGhlIGNoYXQhCiAgICBjb25zdCBoaWdoUmVzID0gZnJlc2guZmlsdGVyKChpbWcpID0+IChpbWcubmF0dXJhbFdpZHRoIHx8IDApID49IDQwMCAmJiAoaW1nLm5hdHVyYWxIZWlnaHQgfHwgMCkgPj0gNDAwKTsKICAgIGNvbnN0IHBvb2wgPSBoaWdoUmVzLmxlbmd0aCA/IGhpZ2hSZXMgOiBmcmVzaDsKICAgIHJldHVybiBwb29sW3Bvb2wubGVuZ3RoIC0gMV07CiAgfQoKICBhc3luYyBmdW5jdGlvbiBmZXRjaExvY2FsVGltZW91dCh1cmwsIG9wdHMsIHRpbWVvdXRNcyA9IDE1MDAwKSB7CiAgICBjb25zdCBjdHJsID0gbmV3IEFib3J0Q29udHJvbGxlcigpOwogICAgY29uc3QgdGlkID0gc2V0VGltZW91dCgoKSA9PiBjdHJsLmFib3J0KCksIHRpbWVvdXRNcyk7CiAgICB0cnkgewogICAgICByZXR1cm4gYXdhaXQgZmV0Y2godXJsLCB7IC4uLm9wdHMsIHNpZ25hbDogY3RybC5zaWduYWwgfSk7CiAgICB9IGZpbmFsbHkgewogICAgICBjbGVhclRpbWVvdXQodGlkKTsKICAgIH0KICB9CgogIGFzeW5jIGZ1bmN0aW9uIGV4dHJhY3RJbWFnZUFzRGF0YVVybChpbWcpIHsKICAgIGNvbnN0IHNyYyA9IGltZy5zcmM7CiAgICAvLyBNZXRob2QgMTogU2FtZS1vcmlnaW4gZmV0Y2ggd2l0aCBjcmVkZW50aWFscyAoZmFzdCAmIGZ1bGwtcmVzb2x1dGlvbiBmb3IgY2hhdGdwdC5jb20vYmFja2VuZC1hcGkvZXN0dWFyeSkKICAgIGlmIChzcmMuc3RhcnRzV2l0aCgiaHR0cHM6Ly9jaGF0Z3B0LmNvbS8iKSB8fCBzcmMuc3RhcnRzV2l0aCgiYmxvYjoiKSkgewogICAgICB0cnkgewogICAgICAgIGNvbnN0IHIgPSBhd2FpdCBmZXRjaExvY2FsVGltZW91dChzcmMsIHsgY3JlZGVudGlhbHM6ICJpbmNsdWRlIiB9LCAxODAwMCk7CiAgICAgICAgaWYgKHIub2spIHsKICAgICAgICAgIGNvbnN0IGJsb2IgPSBhd2FpdCByLmJsb2IoKTsKICAgICAgICAgIGlmIChibG9iLnNpemUgPiA0MDk2KSByZXR1cm4gYXdhaXQgYmxvYlRvQmFzZTY0KGJsb2IpOwogICAgICAgIH0KICAgICAgfSBjYXRjaCAoZSkge30KICAgIH0KICAgIC8vIE1ldGhvZCAyOiBCYWNrZ3JvdW5kIFNlcnZpY2UgV29ya2VyIGZldGNoIChoYW5kbGVzICoub2FpdXNlcmNvbnRlbnQuY29tIGNsZWFubHkpCiAgICBpZiAoc3JjLnN0YXJ0c1dpdGgoImh0dHBzOi8vIikpIHsKICAgICAgY29uc3QgciA9IGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9GRVRDSF9FWFRFUk5BTF9JTUciLCB1cmw6IHNyYyB9KTsKICAgICAgaWYgKHIgJiYgci5vayAmJiByLmI2NCAmJiByLmI2NC5sZW5ndGggPiA0MDAwKSB7CiAgICAgICAgcmV0dXJuIGBkYXRhOiR7ci5taW1lIHx8ICJpbWFnZS9wbmcifTtiYXNlNjQsJHtyLmI2NH1gOwogICAgICB9CiAgICB9CiAgICAvLyBNZXRob2QgMzogQ2FudmFzIHNuYXBzaG90IG9mIHRoZSBhbHJlYWR5LXJlbmRlcmVkIGZ1bGwtcmVzb2x1dGlvbiBET00gaW1hZ2UKICAgIHRyeSB7CiAgICAgIGNvbnN0IGMgPSBkb2N1bWVudC5jcmVhdGVFbGVtZW50KCJjYW52YXMiKTsKICAgICAgYy53aWR0aCA9IGltZy5uYXR1cmFsV2lkdGggfHwgaW1nLndpZHRoOwogICAgICBjLmhlaWdodCA9IGltZy5uYXR1cmFsSGVpZ2h0IHx8IGltZy5oZWlnaHQ7CiAgICAgIGNvbnN0IGN0eCA9IGMuZ2V0Q29udGV4dCgiMmQiKTsKICAgICAgY3R4LmRyYXdJbWFnZShpbWcsIDAsIDApOwogICAgICBjb25zdCBkdSA9IGMudG9EYXRhVVJMKCJpbWFnZS9wbmciKTsKICAgICAgaWYgKGR1ICYmIGR1Lmxlbmd0aCA+IDQwMDApIHJldHVybiBkdTsKICAgIH0gY2F0Y2ggKGUpIHt9CiAgICB0aHJvdyBuZXcgRXJyb3IoIktow7RuZyB0csOtY2ggxJHGsOG7o2MgZOG7ryBsaeG7h3Ug4bqjbmggdOG7qyBDaGF0R1BUIChDT1JTL3ThuqNpIGNo4bqtbSkuIik7CiAgfQoKICBhc3luYyBmdW5jdGlvbiBhdHRhY2hGaWxlVG9Db21wb3NlcihmaWxlKSB7CiAgICBjb25zdCBjb21wb3NlciA9IGdldENvbXBvc2VyRWwoKTsKICAgIGNvbnN0IGZpbGVJbnB1dCA9IGdldEZpbGVJbnB1dEVsKCk7CiAgICBpZiAoZmlsZUlucHV0KSB7CiAgICAgIGNvbnN0IGR0ID0gbmV3IERhdGFUcmFuc2ZlcigpOwogICAgICBkdC5pdGVtcy5hZGQoZmlsZSk7CiAgICAgIGZpbGVJbnB1dC5maWxlcyA9IGR0LmZpbGVzOwogICAgICBmaWxlSW5wdXQuZGlzcGF0Y2hFdmVudChuZXcgRXZlbnQoImlucHV0IiwgeyBidWJibGVzOiB0cnVlIH0pKTsKICAgICAgZmlsZUlucHV0LmRpc3BhdGNoRXZlbnQobmV3IEV2ZW50KCJjaGFuZ2UiLCB7IGJ1YmJsZXM6IHRydWUgfSkpOwogICAgICBhd2FpdCBzbGVlcCg5MDApOwogICAgICBjb25zdCBmb3JtID0gY29tcG9zZXIgPyBjb21wb3Nlci5jbG9zZXN0KCJmb3JtIikgOiBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCJmb3JtIik7CiAgICAgIGlmIChmb3JtICYmIChmb3JtLnF1ZXJ5U2VsZWN0b3IoJ2ltZ1tzcmNePSJibG9iOiJdJykgfHwgZm9ybS5xdWVyeVNlbGVjdG9yKCdpbWdbc3JjXj0iaHR0cHM6Ly8iXScpIHx8IGZvcm0ucXVlcnlTZWxlY3RvcignW2FyaWEtbGFiZWwqPSJSZW1vdmUiXScpKSkgewogICAgICAgIHJldHVybiB0cnVlOwogICAgICB9CiAgICB9CiAgICBpZiAoY29tcG9zZXIpIHsKICAgICAgY29tcG9zZXIuZm9jdXMoKTsKICAgICAgY29uc3QgZHQgPSBuZXcgRGF0YVRyYW5zZmVyKCk7CiAgICAgIGR0Lml0ZW1zLmFkZChmaWxlKTsKICAgICAgY29uc3QgcGFzdGVFdiA9IG5ldyBDbGlwYm9hcmRFdmVudCgicGFzdGUiLCB7CiAgICAgICAgYnViYmxlczogdHJ1ZSwKICAgICAgICBjYW5jZWxhYmxlOiB0cnVlLAogICAgICAgIGNsaXBib2FyZERhdGE6IGR0LAogICAgICB9KTsKICAgICAgY29tcG9zZXIuZGlzcGF0Y2hFdmVudChwYXN0ZUV2KTsKICAgICAgYXdhaXQgc2xlZXAoMTAwMCk7CiAgICAgIHJldHVybiB0cnVlOwogICAgfQogICAgcmV0dXJuIGZhbHNlOwogIH0KCiAgYXN5bmMgZnVuY3Rpb24gd2FpdFVwbG9hZFJlYWR5KG1heFdhaXRNcyA9IDI1MDAwKSB7CiAgICBjb25zdCB0MCA9IERhdGUubm93KCk7CiAgICB3aGlsZSAoRGF0ZS5ub3coKSAtIHQwIDwgbWF4V2FpdE1zKSB7CiAgICAgIGNvbnN0IHNlbmRCdG4gPSBnZXRTZW5kQnV0dG9uKCk7CiAgICAgIGNvbnN0IGZvcm0gPSBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCJmb3JtIik7CiAgICAgIGNvbnN0IHVwbG9hZGluZyA9IGZvcm0gJiYgZm9ybS5xdWVyeVNlbGVjdG9yKCdbcm9sZT0icHJvZ3Jlc3NiYXIiXSwgLmFuaW1hdGUtc3BpbicpOwogICAgICBpZiAoIXVwbG9hZGluZyAmJiBzZW5kQnRuICYmICFzZW5kQnRuLmRpc2FibGVkKSByZXR1cm4gdHJ1ZTsKICAgICAgYXdhaXQgc2xlZXAoNTAwKTsKICAgIH0KICAgIHJldHVybiBmYWxzZTsKICB9CgogIGZ1bmN0aW9uIHNldFByb21wdFRleHQoY29tcG9zZXIsIHRleHQpIHsKICAgIGNvbXBvc2VyLmZvY3VzKCk7CiAgICBpZiAoY29tcG9zZXIudGFnTmFtZSA9PT0gIlRFWFRBUkVBIikgewogICAgICBjb25zdCBzZXR0ZXIgPSBPYmplY3QuZ2V0T3duUHJvcGVydHlEZXNjcmlwdG9yKHdpbmRvdy5IVE1MVGV4dEFyZWFFbGVtZW50LnByb3RvdHlwZSwgInZhbHVlIikuc2V0OwogICAgICBzZXR0ZXIuY2FsbChjb21wb3NlciwgdGV4dCk7CiAgICAgIGNvbXBvc2VyLmRpc3BhdGNoRXZlbnQobmV3IEV2ZW50KCJpbnB1dCIsIHsgYnViYmxlczogdHJ1ZSB9KSk7CiAgICAgIHJldHVybjsKICAgIH0KICAgIC8vIFByb3NlTWlycm9yIGNvbnRlbnRlZGl0YWJsZSBkaXY6IGV4ZWNDb21tYW5kKCJpbnNlcnRUZXh0IikgdXBkYXRlcyBSZWFjdC9Qcm9zZU1pcnJvciBpbnRlcm5hbCBzdGF0ZSBjbGVhbmx5IQogICAgdHJ5IHsKICAgICAgY29uc3Qgc2VsID0gd2luZG93LmdldFNlbGVjdGlvbigpOwogICAgICBjb25zdCByYW5nZSA9IGRvY3VtZW50LmNyZWF0ZVJhbmdlKCk7CiAgICAgIHJhbmdlLnNlbGVjdE5vZGVDb250ZW50cyhjb21wb3Nlcik7CiAgICAgIHNlbC5yZW1vdmVBbGxSYW5nZXMoKTsKICAgICAgc2VsLmFkZFJhbmdlKHJhbmdlKTsKICAgICAgZG9jdW1lbnQuZXhlY0NvbW1hbmQoImRlbGV0ZSIsIGZhbHNlKTsKICAgICAgY29uc3Qgb2sgPSBkb2N1bWVudC5leGVjQ29tbWFuZCgiaW5zZXJ0VGV4dCIsIGZhbHNlLCB0ZXh0KTsKICAgICAgaWYgKG9rICYmIChjb21wb3Nlci5pbm5lclRleHQgfHwgIiIpLnRyaW0oKS5sZW5ndGggPj0gTWF0aC5taW4oMTAsIHRleHQubGVuZ3RoKSkgewogICAgICAgIGNvbXBvc2VyLmRpc3BhdGNoRXZlbnQobmV3IEV2ZW50KCJpbnB1dCIsIHsgYnViYmxlczogdHJ1ZSB9KSk7CiAgICAgICAgcmV0dXJuOwogICAgICB9CiAgICB9IGNhdGNoIChlKSB7fQogICAgLy8gRmFsbGJhY2sKICAgIGNvbXBvc2VyLmlubmVySFRNTCA9ICIiOwogICAgY29uc3QgcCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoInAiKTsKICAgIHAudGV4dENvbnRlbnQgPSB0ZXh0OwogICAgY29tcG9zZXIuYXBwZW5kQ2hpbGQocCk7CiAgICBjb21wb3Nlci5kaXNwYXRjaEV2ZW50KG5ldyBJbnB1dEV2ZW50KCJpbnB1dCIsIHsgYnViYmxlczogdHJ1ZSwgaW5wdXRUeXBlOiAiaW5zZXJ0VGV4dCIsIGRhdGE6IHRleHQgfSkpOwogIH0KCiAgZnVuY3Rpb24gZ2V0QWxsU2lkZWJhckNoYXRMaW5rcygpIHsKICAgIGNvbnN0IGFsbCA9IEFycmF5LmZyb20oZG9jdW1lbnQucXVlcnlTZWxlY3RvckFsbCgnYVtocmVmKj0iL2MvIl0nKSk7CiAgICBjb25zdCB2aXNpYmxlID0gYWxsLmZpbHRlcigoYSkgPT4gYS5vZmZzZXRQYXJlbnQgIT09IG51bGwpOwogICAgcmV0dXJuIHZpc2libGUubGVuZ3RoID8gdmlzaWJsZSA6IGFsbDsKICB9CgogIGZ1bmN0aW9uIGdldFRvcFNpZGViYXJDaGF0TGluayhwcmV2VG9wSHJlZiA9ICIiKSB7CiAgICBjb25zdCBsaW5rcyA9IGdldEFsbFNpZGViYXJDaGF0TGlua3MoKTsKICAgIGlmICghbGlua3MubGVuZ3RoKSByZXR1cm4gbnVsbDsKICAgIC8vIDEuIFByZWZlciBhIHNpZGViYXIgaXRlbSB0aGF0IGlzIGFjdGl2ZWx5IHNwaW5uaW5nL2dlbmVyYXRpbmcgcmlnaHQgbm93IQogICAgY29uc3Qgc3Bpbm5pbmcgPSBsaW5rcy5maW5kKChhKSA9PgogICAgICBhLnF1ZXJ5U2VsZWN0b3IoJy5hbmltYXRlLXNwaW4sIFtjbGFzcyo9InNwaW4iXSwgY2lyY2xlLCBbZGF0YS10ZXN0aWQqPSJsb2FkaW5nIl0sIFthcmlhLWJ1c3k9InRydWUiXScpCiAgICApOwogICAgaWYgKHNwaW5uaW5nKSByZXR1cm4gc3Bpbm5pbmc7CiAgICAvLyAyLiBQcmVmZXIgYSBicmFuZC1uZXcgdG9wIGNoYXQgd2hvc2UgaHJlZiBkaWZmZXJzIGZyb20gYmVmb3JlIFNlbmQhCiAgICBpZiAocHJldlRvcEhyZWYpIHsKICAgICAgY29uc3QgbmV3ZXIgPSBsaW5rcy5maW5kKChhKSA9PiAoYS5nZXRBdHRyaWJ1dGUoImhyZWYiKSB8fCAiIikgIT09IHByZXZUb3BIcmVmKTsKICAgICAgaWYgKG5ld2VyKSByZXR1cm4gbmV3ZXI7CiAgICB9CiAgICByZXR1cm4gbGlua3NbMF07CiAgfQoKICBmdW5jdGlvbiBnZXRUb3BTaWRlYmFyQ2hhdEhyZWYoKSB7CiAgICBjb25zdCBsaW5rcyA9IGdldEFsbFNpZGViYXJDaGF0TGlua3MoKTsKICAgIHJldHVybiBsaW5rcy5sZW5ndGggPyAobGlua3NbMF0uZ2V0QXR0cmlidXRlKCJocmVmIikgfHwgIiIpIDogIiI7CiAgfQoKICBhc3luYyBmdW5jdGlvbiBlbnN1cmVTaWRlYmFyT3BlbklmTmVlZGVkKCkgewogICAgY29uc3QgdmlzID0gQXJyYXkuZnJvbShkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCdhW2hyZWYqPSIvYy8iXScpKS5maWx0ZXIoKGEpID0+IGEub2Zmc2V0UGFyZW50ICE9PSBudWxsKTsKICAgIGlmICh2aXMubGVuZ3RoKSByZXR1cm4gdHJ1ZTsKICAgIGNvbnN0IG9wZW5TYiA9CiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvbltkYXRhLXRlc3RpZD0ib3Blbi1zaWRlYmFyLWJ1dHRvbiJdJykgfHwKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcignYnV0dG9uW2RhdGEtdGVzdGlkKj0ic2lkZWJhciIgaV0nKSB8fAogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdidXR0b25bYXJpYS1sYWJlbCo9Im9wZW4gc2lkZWJhciIgaV0nKSB8fAogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdidXR0b25bYXJpYS1sYWJlbCo9InNpZGViYXIiIGldJykgfHwKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcignYnV0dG9uW2FyaWEtbGFiZWwqPSJ0aGFuaCBiw6puIiBpXScpIHx8CiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvblthcmlhLWxhYmVsKj0ibmF2aWdhdGlvbiIgaV0nKTsKICAgIGlmIChvcGVuU2IgJiYgb3BlblNiLm9mZnNldFBhcmVudCAhPT0gbnVsbCkgewogICAgICBvcGVuU2IuY2xpY2soKTsKICAgICAgYXdhaXQgc2xlZXAoOTAwKTsKICAgICAgcmV0dXJuIHRydWU7CiAgICB9CiAgICByZXR1cm4gZmFsc2U7CiAgfQoKICBhc3luYyBmdW5jdGlvbiB0cnlSZWpvaW5Cb3VuY2VkQ2hhdChwcmV2VG9wSHJlZikgewogICAgLy8gT25seSBhY3QgaWYgd2UgZ290IGJvdW5jZWQgYmFjayB0byB0aGUgZW1wdHkgaG9tZSBzY3JlZW4gKGNoYXRncHQuY29tLykgd2l0aCAwIGFzc2lzdGFudCB0dXJucyEKICAgIGlmICh3aW5kb3cubG9jYXRpb24ucGF0aG5hbWUuc3RhcnRzV2l0aCgiL2MvIikgfHwgZ2V0QXNzaXN0YW50VHVybkVscygpLmxlbmd0aCA+IDApIHJldHVybiBmYWxzZTsKICAgIGF3YWl0IGVuc3VyZVNpZGViYXJPcGVuSWZOZWVkZWQoKTsKICAgIGNvbnN0IHRhcmdldCA9IGdldFRvcFNpZGViYXJDaGF0TGluayhwcmV2VG9wSHJlZik7CiAgICBpZiAoIXRhcmdldCkgcmV0dXJuIGZhbHNlOwogICAgY29uc3QgaHJlZiA9IHRhcmdldC5nZXRBdHRyaWJ1dGUoImhyZWYiKSB8fCAiIjsKICAgIGNvbnN0IGlzU3Bpbm5pbmcgPSBCb29sZWFuKAogICAgICB0YXJnZXQucXVlcnlTZWxlY3RvcignLmFuaW1hdGUtc3BpbiwgW2NsYXNzKj0ic3BpbiJdLCBjaXJjbGUsIFtkYXRhLXRlc3RpZCo9ImxvYWRpbmciXSwgW2FyaWEtYnVzeT0idHJ1ZSJdJykKICAgICk7CiAgICBpZiAoIWlzU3Bpbm5pbmcgJiYgcHJldlRvcEhyZWYgJiYgaHJlZiA9PT0gcHJldlRvcEhyZWYpIHJldHVybiBmYWxzZTsKICAgIHRyeSB7IHRhcmdldC5zY3JvbGxJbnRvVmlldyh7IGJsb2NrOiAibmVhcmVzdCIgfSk7IH0gY2F0Y2ggKGUpIHt9CiAgICB0YXJnZXQuY2xpY2soKTsKICAgIGF3YWl0IHNsZWVwKDkwMCk7CiAgICBpZiAoIXdpbmRvdy5sb2NhdGlvbi5wYXRobmFtZS5zdGFydHNXaXRoKCIvYy8iKSkgewogICAgICB0YXJnZXQuZGlzcGF0Y2hFdmVudChuZXcgTW91c2VFdmVudCgiY2xpY2siLCB7IGJ1YmJsZXM6IHRydWUsIGNhbmNlbGFibGU6IHRydWUsIHZpZXc6IHdpbmRvdyB9KSk7CiAgICAgIGF3YWl0IHNsZWVwKDExMDApOwogICAgfQogICAgcmV0dXJuIHdpbmRvdy5sb2NhdGlvbi5wYXRobmFtZS5zdGFydHNXaXRoKCIvYy8iKTsKICB9CgogIGFzeW5jIGZ1bmN0aW9uIHRyeU9wZW5OZXdDaGF0KCkgewogICAgY29uc3QgYnRuID0KICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcignYVtkYXRhLXRlc3RpZD0iY3JlYXRlLW5ldy1jaGF0LWJ1dHRvbiJdJykgfHwKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcignYnV0dG9uW2RhdGEtdGVzdGlkPSJjcmVhdGUtbmV3LWNoYXQtYnV0dG9uIl0nKSB8fAogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdhW2hyZWY9Ii8iXScpOwogICAgaWYgKGJ0bikgewogICAgICBidG4uY2xpY2soKTsKICAgICAgYXdhaXQgc2xlZXAoMjUwMCk7CiAgICAgIC8vIFdhaXQgdXAgdG8gOHMgZm9yIGZyZXNoIGNvbXBvc2VyIHRvIGZpbmlzaCBtb3VudGluZwogICAgICBjb25zdCB0MCA9IERhdGUubm93KCk7CiAgICAgIHdoaWxlIChEYXRlLm5vdygpIC0gdDAgPCA4MDAwKSB7CiAgICAgICAgaWYgKGdldENvbXBvc2VyRWwoKSkgYnJlYWs7CiAgICAgICAgYXdhaXQgc2xlZXAoMzAwKTsKICAgICAgfQogICAgICBhd2FpdCBzbGVlcCg2MDApOwogICAgfQogIH0KCiAgYXN5bmMgZnVuY3Rpb24gcnVuT25lVGFzayh0YXNrKSB7CiAgICBidXN5ID0gdHJ1ZTsKICAgIGNvbnN0IGxhYmVsID0gYFske3Rhc2suaW5kZXggKyAxfS8ke3Rhc2sudG90YWx9XSAke3Rhc2suaW1hZ2VfbmFtZS5zbGljZSgwLCAyMil9YDsKCiAgICB0cnkgewogICAgICBjb25zdCBibG9ja2VkID0gZGV0ZWN0QmxvY2tPclJhdGVMaW1pdCgpOwogICAgICBpZiAoYmxvY2tlZCkgewogICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L2Vycm9yIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIGVycm9yOiBibG9ja2VkLCBwYXVzZV9xdWV1ZTogdHJ1ZSB9IH0pOwogICAgICAgIHNldFBpbGwoIuKPuCBD4bqnbiBraeG7g20gdHJhIHRhYiBDaGF0R1BUIiwgIuKWtiIpOwogICAgICAgIHJldHVybjsKICAgICAgfQoKICAgICAgaWYgKHRhc2submVlZF9uZXdfY2hhdCkgewogICAgICAgIHNldFBpbGwoYPCfjL8gJHtsYWJlbH0g4oCiIE3hu58gY2hhdCBt4bubaS4uLmAsICLij7giKTsKICAgICAgICBhd2FpdCB0cnlPcGVuTmV3Q2hhdCgpOwogICAgICB9CgogICAgICBjb25zdCBjb21wb3NlciA9IGdldENvbXBvc2VyRWwoKTsKICAgICAgaWYgKCFjb21wb3NlcikgewogICAgICAgIGF3YWl0IGJnU2VuZCh7CiAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvZXJyb3IiLAogICAgICAgICAgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIGVycm9yOiAiQ2jGsGEgdGjhuqV5IMO0IG5o4bqtcCBDaGF0R1BUIChow6N5IMSRxINuZyBuaOG6rXAgQ2hhdEdQVCBQbHVzIHRyxrDhu5tjKS4iLCBwYXVzZV9xdWV1ZTogdHJ1ZSB9LAogICAgICAgIH0pOwogICAgICAgIHNldFBpbGwoIuKPuCBIw6N5IMSRxINuZyBuaOG6rXAgQ2hhdEdQVCBQbHVzIiwgIuKWtiIpOwogICAgICAgIHJldHVybjsKICAgICAgfQoKICAgICAgc2V0UGlsbChg8J+TpCAke2xhYmVsfSDigKIgxJBhbmcgdOG6o2kg4bqjbmggbMOqbi4uLmAsICLij7giKTsKICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgbWVzc2FnZTogIsSQYW5nIHThuqNpIOG6o25oIGzDqm4gQ2hhdEdQVC4uLiIgfSB9KTsKCiAgICAgIGNvbnN0IGltZ1Jlc3AgPSBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfRkVUQ0hfSU5QVVRfSU1BR0UiLCBwYXRoOiB0YXNrLmltYWdlX3BhdGggfSk7CiAgICAgIGlmICghaW1nUmVzcCB8fCAhaW1nUmVzcC5vayB8fCAhaW1nUmVzcC5iNjQpIHsKICAgICAgICB0aHJvdyBuZXcgRXJyb3IoIktow7RuZyDEkeG7jWMgxJHGsOG7o2MgZmlsZSDhuqNuaCBn4buRYzogIiArIChpbWdSZXNwICYmIGltZ1Jlc3AuZXJyb3IpKTsKICAgICAgfQogICAgICBjb25zdCBibG9iID0gYmFzZTY0VG9CbG9iKGltZ1Jlc3AuYjY0LCBpbWdSZXNwLm1pbWUgfHwgImltYWdlL2pwZWciKTsKICAgICAgY29uc3QgZmlsZSA9IG5ldyBGaWxlKFtibG9iXSwgdGFzay5pbWFnZV9uYW1lLCB7IHR5cGU6IGltZ1Jlc3AubWltZSB8fCAiaW1hZ2UvanBlZyIgfSk7CgogICAgICAvLyBBbHdheXMgY2xlYXIgYW55IHN0YWxlIGF0dGFjaG1lbnRzIGxlZnQgb3ZlciBmcm9tIGEgcHJldmlvdXMgZmFpbGVkIGF0dGVtcHQKICAgICAgYXdhaXQgY2xlYXJDb21wb3NlckF0dGFjaG1lbnRzKCk7CgogICAgICBjb25zdCBleGlzdGluZ0ltZ3MgPSBzbmFwc2hvdEV4aXN0aW5nSW1nU3JjcygpOwogICAgICBjb25zdCBhdHRhY2hlZCA9IGF3YWl0IGF0dGFjaEZpbGVUb0NvbXBvc2VyKGZpbGUpOwogICAgICBpZiAoIWF0dGFjaGVkKSB0aHJvdyBuZXcgRXJyb3IoIktow7RuZyDEkcOtbmgga8OobSDEkcaw4bujYyDhuqNuaCB2w6BvIMO0IGNoYXQgQ2hhdEdQVC4iKTsKCiAgICAgIC8vIFJlLXF1ZXJ5IGNvbXBvc2VyIEFGVEVSIGF0dGFjaGluZyBmaWxlIChSZWFjdCBtYXkgcmVtb3VudCBjb21wb3NlciBvbiBmaXJzdCBhdHRhY2htZW50ISkKICAgICAgY29uc3QgYWN0aXZlQ29tcG9zZXIgPSBnZXRDb21wb3NlckVsKCkgfHwgY29tcG9zZXI7CiAgICAgIHNldFByb21wdFRleHQoYWN0aXZlQ29tcG9zZXIsIHRhc2sucHJvbXB0KTsKICAgICAgYXdhaXQgc2xlZXAoODAwKTsKICAgICAgLy8gRG91YmxlLWNoZWNrIHByb21wdCB0ZXh0IGFjdHVhbGx5IHN0dWNrIGluc2lkZSBQcm9zZU1pcnJvcgogICAgICBpZiAoKChhY3RpdmVDb21wb3Nlci5pbm5lclRleHQgfHwgYWN0aXZlQ29tcG9zZXIudmFsdWUgfHwgIiIpLnRyaW0oKS5sZW5ndGggPCA1KSkgewogICAgICAgIHNldFByb21wdFRleHQoYWN0aXZlQ29tcG9zZXIsIHRhc2sucHJvbXB0KTsKICAgICAgICBhd2FpdCBzbGVlcCg2MDApOwogICAgICB9CiAgICAgIGF3YWl0IHdhaXRVcGxvYWRSZWFkeSgzMDAwMCk7CgogICAgICAvLyBSZWZyZXNoIHNuYXBzaG90IHJpZ2h0IGJlZm9yZSBjbGlja2luZyBTZW5kIChjYXB0dXJlcyB1c2VyJ3MgdXBsb2FkZWQgcHJldmlldyBzcmMgJiBleGFjdCB0dXJuIGNvdW50ISkKICAgICAgY29uc3QgcHJlU2VuZEltZ3MgPSBzbmFwc2hvdEV4aXN0aW5nSW1nU3JjcygpOwogICAgICBleGlzdGluZ0ltZ3MuZm9yRWFjaCgocykgPT4gcHJlU2VuZEltZ3MuYWRkKHMpKTsKICAgICAgbGV0IHByZVNlbmRUdXJuQ291bnQgPSBnZXRBc3Npc3RhbnRUdXJuRWxzKCkubGVuZ3RoOwogICAgICBjb25zdCBwcmVTZW5kVG9wQ2hhdEhyZWYgPSBnZXRUb3BTaWRlYmFyQ2hhdEhyZWYoKTsKCiAgICAgIGNvbnN0IHNlbmRCdG4gPSBnZXRTZW5kQnV0dG9uKCk7CiAgICAgIHNldFBpbGwoYOKcqCAke2xhYmVsfSDigKIgxJBhbmcgduG6vSDhuqNuaC4uLmAsICLij7giKTsKICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgbWVzc2FnZTogIkNoYXRHUFQgUGx1cyDEkWFuZyB24bq9IOG6o25oICh0aMaw4budbmcgbeG6pXQgMzDigJM3NXMpLi4uIiB9IH0pOwogICAgICBpZiAoc2VuZEJ0biAmJiAhc2VuZEJ0bi5kaXNhYmxlZCkgewogICAgICAgIHNlbmRCdG4uY2xpY2soKTsKICAgICAgfSBlbHNlIHsKICAgICAgICAvLyBGYWxsYmFjazogc3VibWl0IHZpYSBFbnRlciBrZXkgaW5zaWRlIGNvbXBvc2VyIQogICAgICAgIGFjdGl2ZUNvbXBvc2VyLmZvY3VzKCk7CiAgICAgICAgYWN0aXZlQ29tcG9zZXIuZGlzcGF0Y2hFdmVudChuZXcgS2V5Ym9hcmRFdmVudCgia2V5ZG93biIsIHsga2V5OiAiRW50ZXIiLCBjb2RlOiAiRW50ZXIiLCBrZXlDb2RlOiAxMywgd2hpY2g6IDEzLCBidWJibGVzOiB0cnVlLCBjYW5jZWxhYmxlOiB0cnVlIH0pKTsKICAgICAgfQoKICAgICAgLy8gV2FpdCBmb3IgZ2VuZXJhdGVkIGltYWdlICh1cCB0byAzLjUgbWludXRlcyksIFNUUklDVExZIHNjb3BlZCB0byBuZXcgYXNzaXN0YW50IHR1cm4gPj0gcHJlU2VuZFR1cm5Db3VudCEKICAgICAgYXdhaXQgc2xlZXAoMzAwMCk7CiAgICAgIGNvbnN0IHRTdGFydCA9IERhdGUubm93KCk7CiAgICAgIGNvbnN0IG1heEdlbk1zID0gMjEwMDAwOwogICAgICBsZXQgc2F3R2VuZXJhdGluZyA9IGZhbHNlOwogICAgICBsZXQgc3RvcHBlZFNpbmNlID0gMDsKICAgICAgbGV0IGZvdW5kSW1nID0gbnVsbDsKICAgICAgbGV0IGxhc3RDYW5kaWRhdGVTcmMgPSAiIjsKICAgICAgbGV0IHN0YWJsZVNpbmNlID0gMDsKICAgICAgbGV0IGxhc3RTdGFnZVB1c2ggPSAwOwogICAgICBsZXQgcmVib3VuZEF0dGVtcHRzID0gMDsKICAgICAgbGV0IGxhc3RSZWJvdW5kQXQgPSAwOwoKICAgICAgd2hpbGUgKERhdGUubm93KCkgLSB0U3RhcnQgPCBtYXhHZW5NcykgewogICAgICAgIGlmIChsb2NhbFBhdXNlZCkgcmV0dXJuOwogICAgICAgIGNvbnN0IGJsayA9IGRldGVjdEJsb2NrT3JSYXRlTGltaXQoKTsKICAgICAgICBpZiAoYmxrKSB7CiAgICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9lcnJvciIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBlcnJvcjogYmxrLCBwYXVzZV9xdWV1ZTogdHJ1ZSB9IH0pOwogICAgICAgICAgc2V0UGlsbCgi4o+4IENoYXRHUFQgZ2nhu5tpIGjhuqFuIHThuqFtIHRo4budaSIsICLilrYiKTsKICAgICAgICAgIHJldHVybjsKICAgICAgICB9CgogICAgICAgIGNvbnN0IHN0b3BwaW5nID0gaXNBY3RpdmVseUdlbmVyYXRpbmcoKTsKICAgICAgICBpZiAoc3RvcHBpbmcpIHsKICAgICAgICAgIHNhd0dlbmVyYXRpbmcgPSB0cnVlOwogICAgICAgICAgc3RvcHBlZFNpbmNlID0gMDsKICAgICAgICB9IGVsc2UgaWYgKHNhd0dlbmVyYXRpbmcgJiYgIXN0b3BwZWRTaW5jZSkgewogICAgICAgICAgc3RvcHBlZFNpbmNlID0gRGF0ZS5ub3coKTsKICAgICAgICB9CgogICAgICAgIGNvbnN0IGVsYXBzZWQgPSBNYXRoLnJvdW5kKChEYXRlLm5vdygpIC0gdFN0YXJ0KSAvIDEwMDApOwogICAgICAgIGlmIChlbGFwc2VkID49IDUgJiYgKERhdGUubm93KCkgLSBsYXN0UmVib3VuZEF0ID49IDYwMDApKSB7CiAgICAgICAgICBjb25zdCBjdXJUdXJucyA9IGdldEFzc2lzdGFudFR1cm5FbHMoKS5sZW5ndGg7CiAgICAgICAgICBjb25zdCBvbkVtcHR5SG9tZSA9ICF3aW5kb3cubG9jYXRpb24ucGF0aG5hbWUuc3RhcnRzV2l0aCgiL2MvIikgJiYgY3VyVHVybnMgPT09IDA7CiAgICAgICAgICAvLyBDYXNlIEM6IFN0aWxsIG9uIGFuIE9MRCAvYy8uLi4gY2hhdCB3aXRoIE5PIG5ldyB0dXJuIGFmdGVyID49IDEwcywgd2hpbGUgQ2hhdEdQVCBjcmVhdGVkIGEgYnJhbmQtbmV3IGNoYXQgYXQgdG9wIG9mIHNpZGViYXIgKGJsdWUgZG90IC8gc3Bpbm5lcikhCiAgICAgICAgICBsZXQgc3Bhd25lZFRvcExpbmsgPSBudWxsOwogICAgICAgICAgaWYgKCFvbkVtcHR5SG9tZSAmJiBlbGFwc2VkID49IDEwICYmICFzdG9wcGluZyAmJiBjdXJUdXJucyA8PSBwcmVTZW5kVHVybkNvdW50KSB7CiAgICAgICAgICAgIGNvbnN0IHRvcExpbmtzID0gZ2V0QWxsU2lkZWJhckNoYXRMaW5rcygpOwogICAgICAgICAgICBpZiAodG9wTGlua3MubGVuZ3RoKSB7CiAgICAgICAgICAgICAgY29uc3QgY2FuZCA9IHRvcExpbmtzWzBdOwogICAgICAgICAgICAgIGNvbnN0IGNhbmRIcmVmID0gY2FuZC5nZXRBdHRyaWJ1dGUoImhyZWYiKSB8fCAiIjsKICAgICAgICAgICAgICBpZiAoY2FuZEhyZWYgJiYgY2FuZEhyZWYgIT09IHdpbmRvdy5sb2NhdGlvbi5wYXRobmFtZSkgewogICAgICAgICAgICAgICAgc3Bhd25lZFRvcExpbmsgPSBjYW5kOwogICAgICAgICAgICAgIH0KICAgICAgICAgICAgfQogICAgICAgICAgfQoKICAgICAgICAgIGlmIChvbkVtcHR5SG9tZSkgewogICAgICAgICAgICBsYXN0UmVib3VuZEF0ID0gRGF0ZS5ub3coKTsKICAgICAgICAgICAgcmVib3VuZEF0dGVtcHRzKys7CiAgICAgICAgICAgIC8vIENhc2UgQTogUHJvbXB0IHRleHQgaXMgc3RpbGwgc3R1Y2sgaW4gY29tcG9zZXIgKFNlbmQgY2xpY2sgd2FzIHN3YWxsb3dlZCBieSBSZWFjdCkgLT4gcmUtc3VibWl0IQogICAgICAgICAgICBjb25zdCBjb21wTm93ID0gZ2V0Q29tcG9zZXJFbCgpOwogICAgICAgICAgICBjb25zdCBjb21wVHh0ID0gY29tcE5vdyA/IChjb21wTm93LmlubmVyVGV4dCB8fCBjb21wTm93LnZhbHVlIHx8ICIiKS50cmltKCkgOiAiIjsKICAgICAgICAgICAgaWYgKGNvbXBUeHQubGVuZ3RoID4gMTUgJiYgcmVib3VuZEF0dGVtcHRzIDw9IDMpIHsKICAgICAgICAgICAgICBzZXRQaWxsKGDwn5OkICR7bGFiZWx9IOKAoiBH4butaSBs4bqhaSB2w6BvIENoYXRHUFQgKGzhuqduICR7cmVib3VuZEF0dGVtcHRzfSkuLi5gLCAi4o+4Iik7CiAgICAgICAgICAgICAgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgbWVzc2FnZTogYMSQYW5nIGLhuqVtIEfhu61pIGzhuqFpIHbDoG8gQ2hhdEdQVCAobOG6p24gJHtyZWJvdW5kQXR0ZW1wdHN9KS4uLmAgfSB9KTsKICAgICAgICAgICAgICBjb25zdCBzYjIgPSBnZXRTZW5kQnV0dG9uKCk7CiAgICAgICAgICAgICAgaWYgKHNiMiAmJiAhc2IyLmRpc2FibGVkKSB7CiAgICAgICAgICAgICAgICBzYjIuY2xpY2soKTsKICAgICAgICAgICAgICB9IGVsc2UgaWYgKGNvbXBOb3cpIHsKICAgICAgICAgICAgICAgIGNvbXBOb3cuZm9jdXMoKTsKICAgICAgICAgICAgICAgIGNvbXBOb3cuZGlzcGF0Y2hFdmVudChuZXcgS2V5Ym9hcmRFdmVudCgia2V5ZG93biIsIHsga2V5OiAiRW50ZXIiLCBjb2RlOiAiRW50ZXIiLCBrZXlDb2RlOiAxMywgd2hpY2g6IDEzLCBidWJibGVzOiB0cnVlLCBjYW5jZWxhYmxlOiB0cnVlIH0pKTsKICAgICAgICAgICAgICB9CiAgICAgICAgICAgICAgYXdhaXQgc2xlZXAoMTIwMCk7CiAgICAgICAgICAgIH0gZWxzZSB7CiAgICAgICAgICAgICAgLy8gQ2FzZSBCOiBQcm9tcHQgV0FTIHNlbnQsIENoYXRHUFQgYm91bmNlZCBVSSBiYWNrIHRvIC8gd2hpbGUgZ2VuZXJhdGluZyBpbiBzaWRlYmFyIC0+IGNsaWNrIHRvcCBjaGF0IQogICAgICAgICAgICAgIHNldFBpbGwoYPCflIQgJHtsYWJlbH0g4oCiIELhu4sgdsSDbmcgcmEgdHJhbmcgY2jhu6csIHThu7EgdsOgbyBs4bqhaSDEkW/huqFuIGNoYXQuLi5gLCAi4o+4Iik7CiAgICAgICAgICAgICAgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgbWVzc2FnZTogYPCflIQgQuG7iyB2xINuZyByYSB0cmFuZyBjaOG7pyDigJQgxJFhbmcgdOG7sSB2w6BvIGzhuqFpIMSRb+G6oW4gY2hhdCAoJHtlbGFwc2VkfXMpLi4uYCB9IH0pOwogICAgICAgICAgICAgIGNvbnN0IHJlam9pbmVkID0gYXdhaXQgdHJ5UmVqb2luQm91bmNlZENoYXQocHJlU2VuZFRvcENoYXRIcmVmKTsKICAgICAgICAgICAgICBpZiAocmVqb2luZWQpIHsKICAgICAgICAgICAgICAgIHByZVNlbmRUdXJuQ291bnQgPSAwOwogICAgICAgICAgICAgICAgc3RvcHBlZFNpbmNlID0gMDsKICAgICAgICAgICAgICAgIGF3YWl0IHNsZWVwKDgwMCk7CiAgICAgICAgICAgICAgfQogICAgICAgICAgICB9CiAgICAgICAgICB9IGVsc2UgaWYgKHNwYXduZWRUb3BMaW5rKSB7CiAgICAgICAgICAgIGxhc3RSZWJvdW5kQXQgPSBEYXRlLm5vdygpOwogICAgICAgICAgICBzZXRQaWxsKGDwn5SEICR7bGFiZWx9IOKAoiDhuqJuaCDEkcOjIHThuqFvIOG7nyBjaGF0IG3hu5tpIHRyw6puIGPDuW5nLCB04buxIG3hu58uLi5gLCAi4o+4Iik7CiAgICAgICAgICAgIGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIG1lc3NhZ2U6IGDwn5SEIFBow6F0IGhp4buHbiDEkW/huqFuIGNoYXQgbeG7m2kgdHLDqm4gY8O5bmcgKGNo4bqlbSB4YW5oKSDigJQgdOG7sSBi4bqlbSB2w6BvIGzhuqV5IOG6o25oICgke2VsYXBzZWR9cykuLi5gIH0gfSk7CiAgICAgICAgICAgIHRyeSB7IHNwYXduZWRUb3BMaW5rLnNjcm9sbEludG9WaWV3KHsgYmxvY2s6ICJuZWFyZXN0IiB9KTsgfSBjYXRjaCAoZSkge30KICAgICAgICAgICAgc3Bhd25lZFRvcExpbmsuY2xpY2soKTsKICAgICAgICAgICAgYXdhaXQgc2xlZXAoOTAwKTsKICAgICAgICAgICAgaWYgKHdpbmRvdy5sb2NhdGlvbi5wYXRobmFtZSAhPT0gKHNwYXduZWRUb3BMaW5rLmdldEF0dHJpYnV0ZSgiaHJlZiIpIHx8ICIiKSkgewogICAgICAgICAgICAgIHNwYXduZWRUb3BMaW5rLmRpc3BhdGNoRXZlbnQobmV3IE1vdXNlRXZlbnQoImNsaWNrIiwgeyBidWJibGVzOiB0cnVlLCBjYW5jZWxhYmxlOiB0cnVlLCB2aWV3OiB3aW5kb3cgfSkpOwogICAgICAgICAgICAgIGF3YWl0IHNsZWVwKDEwMDApOwogICAgICAgICAgICB9CiAgICAgICAgICAgIHByZVNlbmRUdXJuQ291bnQgPSAwOwogICAgICAgICAgICBzdG9wcGVkU2luY2UgPSAwOwogICAgICAgICAgfQogICAgICAgIH0KICAgICAgICBjb25zdCBuZXdlc3QgPSBmaW5kTmV3ZXN0R2VuZXJhdGVkSW1nKHByZVNlbmRJbWdzLCBwcmVTZW5kVHVybkNvdW50KTsKCiAgICAgICAgaWYgKG5ld2VzdCkgewogICAgICAgICAgY29uc3QgbncgPSBuZXdlc3QubmF0dXJhbFdpZHRoIHx8IDA7CiAgICAgICAgICBjb25zdCBuaCA9IG5ld2VzdC5uYXR1cmFsSGVpZ2h0IHx8IDA7CiAgICAgICAgICBpZiAobmV3ZXN0LnNyYyAhPT0gbGFzdENhbmRpZGF0ZVNyYykgewogICAgICAgICAgICBsYXN0Q2FuZGlkYXRlU3JjID0gbmV3ZXN0LnNyYzsKICAgICAgICAgICAgc3RhYmxlU2luY2UgPSBEYXRlLm5vdygpOwogICAgICAgICAgfQogICAgICAgICAgY29uc3Qgc3RhYmxlTXMgPSBEYXRlLm5vdygpIC0gc3RhYmxlU2luY2U7CiAgICAgICAgICAvLyBBY2NlcHQgaW1tZWRpYXRlbHkgMi41cyBhZnRlciBzdG9wLWJ1dHRvbiBkaXNhcHBlYXJzLCBPUiBpZiBoaWdoLXJlcyAoPj0gNTEycHgpIGhhcyBiZWVuIHN0YWJsZSA+PSA2LjVzIQogICAgICAgICAgaWYgKCghc3RvcHBpbmcgJiYgc3RhYmxlTXMgPj0gMjUwMCkgfHwgKG53ID49IDUxMiAmJiBuaCA+PSA1MTIgJiYgc3RhYmxlTXMgPj0gNjUwMCkpIHsKICAgICAgICAgICAgZm91bmRJbWcgPSBuZXdlc3Q7CiAgICAgICAgICAgIGJyZWFrOwogICAgICAgICAgfQogICAgICAgICAgc2V0UGlsbChg4pyoICR7bGFiZWx9IOKAoiDEkMOjIHRo4bqleSDhuqNuaCAoJHtud314JHtuaH0pLCDEkeG7o2kgbsOpdCBo4bqzbi4uLmAsICLij7giKTsKICAgICAgICB9IGVsc2UgewogICAgICAgICAgLy8gQ2hlY2sgaWYgQ2hhdEdQVCBpcyBTVElMTCBkcmF3aW5nIChwcm9ncmVzcyB0ZXh0IG9yIGJsdXJyZWQgcGxhY2Vob2xkZXIpIHNvIHdlIE5FVkVSIGtpbGwgYSBzbG93IGltYWdlIGVhcmx5IQogICAgICAgICAgY29uc3QgdHVybnNOb3cgPSBnZXRBc3Npc3RhbnRUdXJuRWxzKCk7CiAgICAgICAgICBjb25zdCBsYXN0VHVybkVsID0gdHVybnNOb3cubGVuZ3RoID4gcHJlU2VuZFR1cm5Db3VudCA/IHR1cm5zTm93W3R1cm5zTm93Lmxlbmd0aCAtIDFdIDogbnVsbDsKICAgICAgICAgIGNvbnN0IGxhc3RUdXJuVHh0ID0gbGFzdFR1cm5FbCA/IChsYXN0VHVybkVsLmlubmVyVGV4dCB8fCAiIikudHJpbSgpIDogIiI7CiAgICAgICAgICBjb25zdCBsYXN0VHVybkxvdyA9IGxhc3RUdXJuVHh0LnRvTG93ZXJDYXNlKCk7CiAgICAgICAgICBjb25zdCBzdGlsbERyYXdpbmdIaW50ID0KICAgICAgICAgICAgIWxhc3RUdXJuRWwgfHwKICAgICAgICAgICAgbGFzdFR1cm5Mb3cuaW5jbHVkZXMoImNyZWF0aW5nIGltYWdlIikgfHwKICAgICAgICAgICAgbGFzdFR1cm5Mb3cuaW5jbHVkZXMoImdldHRpbmcgc3RhcnRlZCIpIHx8CiAgICAgICAgICAgIGxhc3RUdXJuTG93LmluY2x1ZGVzKCLEkWFuZyB04bqhbyBow6xuaCDhuqNuaCIpIHx8CiAgICAgICAgICAgIGxhc3RUdXJuTG93LmluY2x1ZGVzKCLEkWFuZyB04bqhbyDhuqNuaCIpIHx8CiAgICAgICAgICAgIGxhc3RUdXJuTG93LmluY2x1ZGVzKCJi4bqvdCDEkeG6p3UgdOG6oW8iKSB8fAogICAgICAgICAgICBCb29sZWFuKGxhc3RUdXJuRWwucXVlcnlTZWxlY3RvcignW3JvbGU9InByb2dyZXNzYmFyIl0sIC5hbmltYXRlLXB1bHNlLCAuYW5pbWF0ZS1zcGluLCBbc3R5bGUqPSJibHVyIl0nKSk7CgogICAgICAgICAgLy8gV2FpdCBhdCBsZWFzdCAyMHMgYWZ0ZXIgc3RvcC1idXR0b24gZGlzYXBwZWFycyAoYW5kIGVsYXBzZWQgPiA0NXMpIEFORCBvbmx5IGJyZWFrIGVhcmx5IGlmIE5PVCBzdGlsbCBkcmF3aW5nIQogICAgICAgICAgaWYgKHNhd0dlbmVyYXRpbmcgJiYgIXN0b3BwaW5nICYmICFzdGlsbERyYXdpbmdIaW50ICYmIGVsYXBzZWQgPiA0NSAmJiBzdG9wcGVkU2luY2UgJiYgKERhdGUubm93KCkgLSBzdG9wcGVkU2luY2UgPj0gMjAwMDApKSB7CiAgICAgICAgICAgIGNvbnN0IGxhdGUgPSBmaW5kTmV3ZXN0R2VuZXJhdGVkSW1nKHByZVNlbmRJbWdzLCBwcmVTZW5kVHVybkNvdW50KTsKICAgICAgICAgICAgaWYgKGxhdGUpIHsKICAgICAgICAgICAgICBmb3VuZEltZyA9IGxhdGU7CiAgICAgICAgICAgICAgYnJlYWs7CiAgICAgICAgICAgIH0KICAgICAgICAgICAgYnJlYWs7CiAgICAgICAgICB9CiAgICAgICAgICBzZXRQaWxsKGDinKggJHtsYWJlbH0g4oCiIMSQYW5nIHbhur0gKCR7ZWxhcHNlZH1zKS4uLmAsICLij7giKTsKICAgICAgICB9CgogICAgICAgIC8vIFB1c2ggc3RhZ2UgaGVhcnRiZWF0IGV2ZXJ5IDhzIHNvIEdoZXBDbGlwIFVJIHNob3dzIGxpdmUgc2Vjb25kcyAmIHN0YXlzIPCfn6IgY29ubmVjdGVkIQogICAgICAgIGlmIChEYXRlLm5vdygpIC0gbGFzdFN0YWdlUHVzaCA+PSA4MDAwKSB7CiAgICAgICAgICBsYXN0U3RhZ2VQdXNoID0gRGF0ZS5ub3coKTsKICAgICAgICAgIGJnU2VuZCh7CiAgICAgICAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwKICAgICAgICAgICAgYm9keTogewogICAgICAgICAgICAgIHRhc2tfaWQ6IHRhc2sudGFza19pZCwKICAgICAgICAgICAgICBtZXNzYWdlOiBuZXdlc3QKICAgICAgICAgICAgICAgID8gYMSQw6MgdGjhuqV5IOG6o25oIGvhur90IHF14bqjICgke25ld2VzdC5uYXR1cmFsV2lkdGh9eCR7bmV3ZXN0Lm5hdHVyYWxIZWlnaHR9KSwgxJHhu6NpIGhvw6BuIHThuqV0ICgke2VsYXBzZWR9cykuLi5gCiAgICAgICAgICAgICAgICA6IGBDaGF0R1BUIFBsdXMgxJFhbmcgduG6vSDhuqNuaCAoJHtlbGFwc2VkfXMpLi4uYCwKICAgICAgICAgICAgfSwKICAgICAgICAgIH0pOwogICAgICAgIH0KICAgICAgICBhd2FpdCBzbGVlcCgxMjAwKTsKICAgICAgfQoKICAgICAgaWYgKCFmb3VuZEltZykgewogICAgICAgIGNvbnN0IHR1cm5zRW5kID0gZ2V0QXNzaXN0YW50VHVybkVscygpOwogICAgICAgIGNvbnN0IGxhc3RFbCA9IHR1cm5zRW5kLmxlbmd0aCA+IHByZVNlbmRUdXJuQ291bnQgPyB0dXJuc0VuZFt0dXJuc0VuZC5sZW5ndGggLSAxXSA6IG51bGw7CiAgICAgICAgY29uc3Qgc25pcHBldCA9IGxhc3RFbCA/IChsYXN0RWwuaW5uZXJUZXh0IHx8ICIiKS5yZXBsYWNlKC9ccysvZywgIiAiKS50cmltKCkuc2xpY2UoMCwgMTQwKSA6ICIiOwogICAgICAgIGNvbnN0IGVyck1zZyA9IHNuaXBwZXQKICAgICAgICAgID8gYENoYXRHUFQga2jDtG5nIHRy4bqjIOG6o25oICgke3NuaXBwZXR9KWAKICAgICAgICAgIDogIktow7RuZyBuaOG6rW4gxJHGsOG7o2Mg4bqjbmgga+G6v3QgcXXhuqMgdOG7qyBDaGF0R1BUICho4bq/dCBnaeG7nSBob+G6t2MgdOG7qyBjaOG7kWkpLiI7CiAgICAgICAgYXdhaXQgYmdTZW5kKHsKICAgICAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICAgICAgcGF0aDogIi9hcGkvY2dwdC9lcnJvciIsCiAgICAgICAgICBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgZXJyb3I6IGVyck1zZywgcGF1c2VfcXVldWU6IGZhbHNlLCB3b3JrZXJfaWQ6IFdPUktFUl9JRCB9LAogICAgICAgIH0pOwogICAgICAgIHNldFBpbGwoYOKaoO+4jyAke2xhYmVsfSDigKIgQuG7jyBxdWEsIHNhbmcgdOG6pW0ga+G6vy4uLmAsICLij7giKTsKICAgICAgfSBlbHNlIHsKICAgICAgICBzZXRQaWxsKGDwn5K+ICR7bGFiZWx9IOKAoiDEkGFuZyBsxrB1IOG6o25oIGfhu5FjLi4uYCwgIuKPuCIpOwogICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIG1lc3NhZ2U6ICLEkGFuZyB04bqjaSAmIGzGsHUg4bqjbmggZ+G7kWMgdsOgbyB0aMawIG3hu6VjLi4uIiB9IH0pOwogICAgICAgIGNvbnN0IGRhdGFVcmwgPSBhd2FpdCBleHRyYWN0SW1hZ2VBc0RhdGFVcmwoZm91bmRJbWcpOwogICAgICAgIGNvbnN0IHN1YiA9IGF3YWl0IGJnU2VuZCh7CiAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvc3VibWl0IiwKICAgICAgICAgIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBkYXRhX2I2NDogZGF0YVVybCB9LAogICAgICAgIH0pOwogICAgICAgIGlmICghc3ViIHx8ICFzdWIub2spIHsKICAgICAgICAgIHRocm93IG5ldyBFcnJvcigiTOG7l2kgbMawdSDhuqNuaCB24buBIEdoZXBDbGlwOiAiICsgKHN1YiAmJiAoc3ViLmVycm9yIHx8IChzdWIuZGF0YSAmJiBzdWIuZGF0YS5lcnJvcikpKSk7CiAgICAgICAgfQogICAgICAgIHNldFBpbGwoYOKckyDEkMOjIGzGsHUgJHt0YXNrLmluZGV4ICsgMX0vJHt0YXNrLnRvdGFsfSEgTmdo4buJICR7dGFzay5kZWxheV9zZWN9cy4uLmAsICLij7giKTsKICAgICAgfQoKICAgICAgY29uc3Qgd2FpdE1zID0gTWF0aC5tYXgoMywgdGFzay5kZWxheV9zZWMgfHwgMTApICogMTAwMDsKICAgICAgY29uc3QgdENvb2wgPSBEYXRlLm5vdygpOwogICAgICB3aGlsZSAoRGF0ZS5ub3coKSAtIHRDb29sIDwgd2FpdE1zICYmICFsb2NhbFBhdXNlZCkgewogICAgICAgIGNvbnN0IHJlbSA9IE1hdGguY2VpbCgod2FpdE1zIC0gKERhdGUubm93KCkgLSB0Q29vbCkpIC8gMTAwMCk7CiAgICAgICAgc2V0UGlsbChg4o+zIFhvbmcgJHt0YXNrLmluZGV4ICsgMX0vJHt0YXNrLnRvdGFsfSDigKIgxJDhu6NpICR7cmVtfXMgc2FuZyB04bqlbSBr4bq/Li4uYCwgIuKPuCIpOwogICAgICAgIGF3YWl0IHNsZWVwKDUwMCk7CiAgICAgIH0KICAgIH0gY2F0Y2ggKGVycikgewogICAgICBhd2FpdCBiZ1NlbmQoewogICAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICAgIHBhdGg6ICIvYXBpL2NncHQvZXJyb3IiLAogICAgICAgIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBlcnJvcjogU3RyaW5nKGVyciAmJiBlcnIubWVzc2FnZSA/IGVyci5tZXNzYWdlIDogZXJyKSwgcGF1c2VfcXVldWU6IGZhbHNlLCB3b3JrZXJfaWQ6IFdPUktFUl9JRCB9LAogICAgICB9KTsKICAgICAgc2V0UGlsbChg4pqg77iPIEzhu5dpOiAke1N0cmluZyhlcnIpLnNsaWNlKDAsIDM4KX1gLCAi4o+4Iik7CiAgICAgIGF3YWl0IHNsZWVwKDMwMDApOwogICAgfSBmaW5hbGx5IHsKICAgICAgYnVzeSA9IGZhbHNlOwogICAgfQogIH0KCiAgY29uc3QgV09SS0VSX0lEID0gInRhYl8iICsgTWF0aC5yYW5kb20oKS50b1N0cmluZygzNikuc2xpY2UoMiwgMTApICsgIl8iICsgRGF0ZS5ub3coKS50b1N0cmluZygzNik7CiAgd2luZG93LmFkZEV2ZW50TGlzdGVuZXIoImJlZm9yZXVubG9hZCIsICgpID0+IHsKICAgIHRyeSB7CiAgICAgIG5hdmlnYXRvci5zZW5kQmVhY29uKCJodHRwOi8vMTI3LjAuMC4xOjg3NjUvYXBpL2NncHQvcmVsZWFzZSIsIEpTT04uc3RyaW5naWZ5KHsgd29ya2VyX2lkOiBXT1JLRVJfSUQgfSkpOwogICAgfSBjYXRjaCAoZSkge30KICB9KTsKICAvLyBJbmRlcGVuZGVudCBrZWVwYWxpdmUgaGVhcnRiZWF0IGV2ZXJ5IDRzIOKAlCBrZWVwcyDwn5+iIENvbm5lY3RlZCAmIE1WMyBTZXJ2aWNlIFdvcmtlciBhd2FrZSEKICBzZXRJbnRlcnZhbCgoKSA9PiB7CiAgICBiZ1NlbmQoewogICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgcGF0aDogIi9hcGkvY2dwdC9oZWFydGJlYXQiLAogICAgICBib2R5OiB7IHVybDogd2luZG93LmxvY2F0aW9uLmhyZWYsIHdvcmtlcl9pZDogV09SS0VSX0lELCB2aXNpYmxlOiAhZG9jdW1lbnQuaGlkZGVuLCBlbmdpbmU6ICJjaGF0Z3B0IiB9LAogICAgfSkudGhlbigoaGIpID0+IHsKICAgICAgaWYgKGhiICYmIGhiLm9rICYmIGhiLmRhdGEpIHsKICAgICAgICBjb25uZWN0ZWQgPSB0cnVlOwogICAgICAgIGxvY2FsUGF1c2VkID0gQm9vbGVhbihoYi5kYXRhLnBhdXNlZCk7CiAgICAgIH0gZWxzZSB7CiAgICAgICAgY29ubmVjdGVkID0gZmFsc2U7CiAgICAgIH0KICAgIH0pOwogIH0sIDQwMDApOwoKICBhc3luYyBmdW5jdGlvbiBwb2xsTG9vcCgpIHsKICAgIGVuc3VyZVBpbGwoKTsKICAgIC8vIE9uIGZyZXNoIHBhZ2UgbG9hZC9yZWxvYWQsIGNsZWFubHkgcmVjb3ZlciBhbnkgb3JwaGFuZWQgcnVubmluZyB0YXNrIGZyb20gYmVmb3JlIHJlbG9hZAogICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvcmVjb3ZlciIsIGJvZHk6IHsgd29ya2VyX2lkOiBXT1JLRVJfSUQgfSB9KTsKCiAgICB3aGlsZSAodHJ1ZSkgewogICAgICB0cnkgewogICAgICAgIGlmICghYnVzeSkgewogICAgICAgICAgY29uc3QgaGIgPSBhd2FpdCBiZ1NlbmQoewogICAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgICAgcGF0aDogIi9hcGkvY2dwdC9oZWFydGJlYXQiLAogICAgICAgICAgICBib2R5OiB7IHVybDogd2luZG93LmxvY2F0aW9uLmhyZWYsIHdvcmtlcl9pZDogV09SS0VSX0lELCB2aXNpYmxlOiAhZG9jdW1lbnQuaGlkZGVuLCBlbmdpbmU6ICJjaGF0Z3B0IiB9LAogICAgICAgICAgfSk7CiAgICAgICAgICBpZiAoaGIgJiYgaGIub2sgJiYgaGIuZGF0YSkgewogICAgICAgICAgICBjb25uZWN0ZWQgPSB0cnVlOwogICAgICAgICAgICBjb25zdCBzdCA9IGhiLmRhdGE7CiAgICAgICAgICAgIGxvY2FsUGF1c2VkID0gQm9vbGVhbihzdC5wYXVzZWQpOwogICAgICAgICAgICBpZiAoc3QucnVubmluZyAmJiAhc3QucGF1c2VkICYmIChzdC5lbmdpbmUgfHwgImNoYXRncHQiKSA9PT0gImNoYXRncHQiKSB7CiAgICAgICAgICAgICAgY29uc3QgbmV4dCA9IGF3YWl0IGJnU2VuZCh7CiAgICAgICAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvY2xhaW0iLAogICAgICAgICAgICAgICAgYm9keTogeyB3b3JrZXJfaWQ6IFdPUktFUl9JRCwgdmlzaWJsZTogIWRvY3VtZW50LmhpZGRlbiwgZW5naW5lOiAiY2hhdGdwdCIgfSwKICAgICAgICAgICAgICB9KTsKICAgICAgICAgICAgICBpZiAobmV4dCAmJiBuZXh0Lm9rICYmIG5leHQuZGF0YSAmJiBuZXh0LmRhdGEuYWN0aW9uID09PSAicnVuIikgewogICAgICAgICAgICAgICAgYXdhaXQgcnVuT25lVGFzayhuZXh0LmRhdGEpOwogICAgICAgICAgICAgICAgY29udGludWU7CiAgICAgICAgICAgICAgfSBlbHNlIGlmIChuZXh0ICYmIG5leHQub2sgJiYgbmV4dC5kYXRhICYmIG5leHQuZGF0YS5hY3Rpb24gPT09ICJzdGFuZGJ5IikgewogICAgICAgICAgICAgICAgc2V0UGlsbCgi8J+SpCBOaWNrIGtpYSDEkWFuZyBjaOG6oXkg4oCiIGLhuqVtIOKaoSDEkeG7gyDEkeG7lWkiLCAi4pqhIik7CiAgICAgICAgICAgICAgfQogICAgICAgICAgICB9IGVsc2UgaWYgKHN0LnJ1bm5pbmcgJiYgc3QucGF1c2VkKSB7CiAgICAgICAgICAgICAgc2V0UGlsbChg4o+4IMSQYW5nIHThuqFtIGThu6tuZyAoJHtzdC5jb21wbGV0ZWR9LyR7c3QudG90YWx9KWAsICLilrYiKTsKICAgICAgICAgICAgfSBlbHNlIGlmIChzdC5kb25lICYmIHN0LnRvdGFsID4gMCkgewogICAgICAgICAgICAgIHNldFBpbGwoYOKckyDEkMOjIHhvbmcgJHtzdC5zdWNjZWVkZWR9LyR7c3QudG90YWx9IOG6o25oIWAsICLij7giKTsKICAgICAgICAgICAgfSBlbHNlIHsKICAgICAgICAgICAgICBzZXRQaWxsKCLwn4y/IEdoZXBDbGlwIHYxLjUuMDogxJDDoyBu4buRaSDigKIgU+G6tW4gc8OgbmciLCAi4o+4Iik7CiAgICAgICAgICAgIH0KICAgICAgICAgIH0gZWxzZSB7CiAgICAgICAgICAgIGNvbm5lY3RlZCA9IGZhbHNlOwogICAgICAgICAgICBzZXRQaWxsKCLimqogR2hlcENsaXAgY2jGsGEgYuG6rXQgKHThu7EgdMOsbSA4NzY14oCTODc3MikiLCAi4o+4Iik7CiAgICAgICAgICB9CiAgICAgICAgfQogICAgICB9IGNhdGNoIChlKSB7fQogICAgICBhd2FpdCBzbGVlcChjb25uZWN0ZWQgPyAyMDAwIDogNDAwMCk7CiAgICB9CiAgfQoKICBwb2xsTG9vcCgpOwp9KSgpOwo=")
        f_bytes = _b64.b64decode("Ly8gR2hlcENsaXAg4oCUIEdvb2dsZSBGbG93IChmbG93Lmdvb2dsZS5jb20pIEJhdGNoIEltYWdlIEF1dG9tYXRpb24gQ29udGVudCBTY3JpcHQgKHYxLjUuMCkKLy8gQXV0b21hdGVzOiBjbGljayAnKycgLT4gdXBsb2FkIDEgcHJvZHVjdCBpbWFnZSAtPiAnVGjDqm0gdsOgbyBjw6J1IGzhu4duaCcgLT4gcGFzdGUgcHJvbXB0IC0+IGNsaWNrICfihpInIC0+IHNhdmUgZ2VuZXJhdGVkIGltYWdlIQoKKGZ1bmN0aW9uICgpIHsKICBpZiAod2luZG93Ll9fR0hFUENMSVBfRkxPV19IRUxQRVJfTE9BREVEX18pIHJldHVybjsKICB3aW5kb3cuX19HSEVQQ0xJUF9GTE9XX0hFTFBFUl9MT0FERURfXyA9IHRydWU7CgogIGxldCBidXN5ID0gZmFsc2U7CiAgbGV0IGxvY2FsUGF1c2VkID0gZmFsc2U7CiAgbGV0IGNvbm5lY3RlZCA9IGZhbHNlOwogIGxldCBwaWxsRWwgPSBudWxsOwogIGxldCBwaWxsVGV4dEVsID0gbnVsbDsKICBsZXQgcGlsbEJ0bkVsID0gbnVsbDsKCiAgY29uc3Qgc2xlZXAgPSAobXMpID0+CiAgICBuZXcgUHJvbWlzZSgocmVzb2x2ZSkgPT4gewogICAgICB0cnkgewogICAgICAgIGNocm9tZS5ydW50aW1lLnNlbmRNZXNzYWdlKHsgdHlwZTogIkdIRVBDTElQX1NMRUVQIiwgbXMgfSwgKCkgPT4gewogICAgICAgICAgaWYgKGNocm9tZS5ydW50aW1lLmxhc3RFcnJvcikgc2V0VGltZW91dChyZXNvbHZlLCBtcyk7CiAgICAgICAgICBlbHNlIHJlc29sdmUoKTsKICAgICAgICB9KTsKICAgICAgfSBjYXRjaCAoX2UpIHsKICAgICAgICBzZXRUaW1lb3V0KHJlc29sdmUsIG1zKTsKICAgICAgfQogICAgfSk7CgogIGZ1bmN0aW9uIGJnU2VuZChwYXlsb2FkKSB7CiAgICByZXR1cm4gbmV3IFByb21pc2UoKHJlc29sdmUpID0+IHsKICAgICAgdHJ5IHsKICAgICAgICBjaHJvbWUucnVudGltZS5zZW5kTWVzc2FnZShwYXlsb2FkLCAocmVzcCkgPT4gewogICAgICAgICAgaWYgKGNocm9tZS5ydW50aW1lLmxhc3RFcnJvcikgewogICAgICAgICAgICByZXNvbHZlKHsgb2s6IGZhbHNlLCBlcnJvcjogY2hyb21lLnJ1bnRpbWUubGFzdEVycm9yLm1lc3NhZ2UgfSk7CiAgICAgICAgICB9IGVsc2UgewogICAgICAgICAgICByZXNvbHZlKHJlc3AgfHwgeyBvazogZmFsc2UsIGVycm9yOiAiZW1wdHkgcmVzcG9uc2UiIH0pOwogICAgICAgICAgfQogICAgICAgIH0pOwogICAgICB9IGNhdGNoIChlKSB7CiAgICAgICAgcmVzb2x2ZSh7IG9rOiBmYWxzZSwgZXJyb3I6IFN0cmluZyhlKSB9KTsKICAgICAgfQogICAgfSk7CiAgfQoKICBmdW5jdGlvbiBlbnN1cmVQaWxsKCkgewogICAgaWYgKHBpbGxFbCAmJiBkb2N1bWVudC5ib2R5ICYmIGRvY3VtZW50LmJvZHkuY29udGFpbnMocGlsbEVsKSkgcmV0dXJuOwogICAgaWYgKCFkb2N1bWVudC5ib2R5KSByZXR1cm47CiAgICBwaWxsRWwgPSBkb2N1bWVudC5jcmVhdGVFbGVtZW50KCJkaXYiKTsKICAgIHBpbGxFbC5pZCA9ICJnaGVwY2xpcC1mbG93LXBpbGwiOwogICAgT2JqZWN0LmFzc2lnbihwaWxsRWwuc3R5bGUsIHsKICAgICAgcG9zaXRpb246ICJmaXhlZCIsCiAgICAgIHJpZ2h0OiAiMThweCIsCiAgICAgIHRvcDogIjE0cHgiLAogICAgICB6SW5kZXg6ICI5OTk5OTkiLAogICAgICBkaXNwbGF5OiAiZmxleCIsCiAgICAgIGFsaWduSXRlbXM6ICJjZW50ZXIiLAogICAgICBnYXA6ICI5cHgiLAogICAgICBwYWRkaW5nOiAiN3B4IDEzcHgiLAogICAgICBib3JkZXJSYWRpdXM6ICI5OTlweCIsCiAgICAgIGJhY2tncm91bmQ6ICJyZ2JhKDEzLCAyNSwgMzgsIDAuOTQpIiwKICAgICAgYm9yZGVyOiAiMS41cHggc29saWQgcmdiYSg1NiwgMTg5LCAyNDgsIDAuNjUpIiwKICAgICAgY29sb3I6ICIjZjBmOWZmIiwKICAgICAgZm9udEZhbWlseTogIi1hcHBsZS1zeXN0ZW0sIEJsaW5rTWFjU3lzdGVtRm9udCwgc2Fucy1zZXJpZiIsCiAgICAgIGZvbnRTaXplOiAiMTJweCIsCiAgICAgIGZvbnRXZWlnaHQ6ICI2MDAiLAogICAgICBib3hTaGFkb3c6ICIwIDEwcHggMzBweCByZ2JhKDAsMCwwLDAuNDUpIiwKICAgICAgYmFja2Ryb3BGaWx0ZXI6ICJibHVyKDEwcHgpIiwKICAgIH0pOwogICAgcGlsbFRleHRFbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoInNwYW4iKTsKICAgIHBpbGxUZXh0RWwudGV4dENvbnRlbnQgPSAi8J+MiiBHaGVwQ2xpcCBGbG93IHYxLjcuMTogxJBhbmcga+G6v3QgbuG7kWkuLi4iOwogICAgcGlsbEJ0bkVsID0gZG9jdW1lbnQuY3JlYXRlRWxlbWVudCgiYnV0dG9uIik7CiAgICBwaWxsQnRuRWwudGV4dENvbnRlbnQgPSAi4o+4IjsKICAgIHBpbGxCdG5FbC50aXRsZSA9ICJU4bqhbSBk4burbmcgLyBUaeG6v3AgdOG7pWMgLyDEkOG7lWkgbmljayI7CiAgICBPYmplY3QuYXNzaWduKHBpbGxCdG5FbC5zdHlsZSwgewogICAgICBib3JkZXI6ICIxcHggc29saWQgcmdiYSg1NiwgMTg5LCAyNDgsIDAuNDUpIiwKICAgICAgYmFja2dyb3VuZDogInJnYmEoNTYsIDE4OSwgMjQ4LCAwLjE4KSIsCiAgICAgIGNvbG9yOiAiIzdkZDNmYyIsCiAgICAgIGJvcmRlclJhZGl1czogIjk5OXB4IiwKICAgICAgcGFkZGluZzogIjJweCA4cHgiLAogICAgICBjdXJzb3I6ICJwb2ludGVyIiwKICAgICAgZm9udFNpemU6ICIxMXB4IiwKICAgICAgZm9udFdlaWdodDogIjcwMCIsCiAgICB9KTsKICAgIHBpbGxCdG5FbC5hZGRFdmVudExpc3RlbmVyKCJjbGljayIsIGFzeW5jICgpID0+IHsKICAgICAgaWYgKHBpbGxCdG5FbC50ZXh0Q29udGVudCA9PT0gIuKaoSIpIHsKICAgICAgICBzZXRQaWxsKCLimqEgxJBhbmcgY2h1eeG7g24gc2FuZyBuaWNrIEZsb3cgbsOgeS4uLiIsICLij7giKTsKICAgICAgICBsb2NhbFBhdXNlZCA9IGZhbHNlOwogICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3Rha2VvdmVyIiwgYm9keTogeyB3b3JrZXJfaWQ6IFdPUktFUl9JRCB9IH0pOwogICAgICAgIHJldHVybjsKICAgICAgfQogICAgICBsb2NhbFBhdXNlZCA9ICFsb2NhbFBhdXNlZDsKICAgICAgaWYgKGxvY2FsUGF1c2VkKSB7CiAgICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvcGF1c2UiLCBib2R5OiB7IHJlYXNvbjogIlThuqFtIGThu6tuZyB04burIHRhYiBHb29nbGUgRmxvdyIgfSB9KTsKICAgICAgICBzZXRQaWxsKCLij7ggR2hlcENsaXAgRmxvdzogxJDDoyB04bqhbSBk4burbmciLCAi4pa2Iik7CiAgICAgIH0gZWxzZSB7CiAgICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvcmVzdW1lIiwgYm9keToge30gfSk7CiAgICAgICAgc2V0UGlsbCgi8J+MiiBHaGVwQ2xpcCBGbG93OiDEkMOjIHRp4bq/cCB04bulYy4uLiIsICLij7giKTsKICAgICAgfQogICAgfSk7CiAgICBwaWxsRWwuYXBwZW5kQ2hpbGQocGlsbFRleHRFbCk7CiAgICBwaWxsRWwuYXBwZW5kQ2hpbGQocGlsbEJ0bkVsKTsKICAgIGRvY3VtZW50LmJvZHkuYXBwZW5kQ2hpbGQocGlsbEVsKTsKICB9CgogIGZ1bmN0aW9uIHNldFBpbGwodGV4dCwgYnRuVGV4dCkgewogICAgZW5zdXJlUGlsbCgpOwogICAgaWYgKHBpbGxUZXh0RWwpIHBpbGxUZXh0RWwudGV4dENvbnRlbnQgPSB0ZXh0OwogICAgaWYgKGJ0blRleHQgJiYgcGlsbEJ0bkVsKSBwaWxsQnRuRWwudGV4dENvbnRlbnQgPSBidG5UZXh0OwogIH0KCiAgZnVuY3Rpb24gYmFzZTY0VG9CbG9iKGI2NCwgbWltZSkgewogICAgY29uc3QgYmluID0gYXRvYihiNjQpOwogICAgY29uc3QgYXJyID0gbmV3IFVpbnQ4QXJyYXkoYmluLmxlbmd0aCk7CiAgICBmb3IgKGxldCBpID0gMDsgaSA8IGJpbi5sZW5ndGg7IGkrKykgYXJyW2ldID0gYmluLmNoYXJDb2RlQXQoaSk7CiAgICByZXR1cm4gbmV3IEJsb2IoW2Fycl0sIHsgdHlwZTogbWltZSB9KTsKICB9CgogIGZ1bmN0aW9uIGJsb2JUb0Jhc2U2NChibG9iKSB7CiAgICByZXR1cm4gbmV3IFByb21pc2UoKHJlc29sdmUsIHJlamVjdCkgPT4gewogICAgICBjb25zdCByZWFkZXIgPSBuZXcgRmlsZVJlYWRlcigpOwogICAgICByZWFkZXIub25sb2FkZW5kID0gKCkgPT4gcmVzb2x2ZShTdHJpbmcocmVhZGVyLnJlc3VsdCB8fCAiIikpOwogICAgICByZWFkZXIub25lcnJvciA9IHJlamVjdDsKICAgICAgcmVhZGVyLnJlYWRBc0RhdGFVUkwoYmxvYik7CiAgICB9KTsKICB9CgogIGZ1bmN0aW9uIHF1ZXJ5QWxsRGVlcChzZWxlY3Rvciwgcm9vdCA9IGRvY3VtZW50KSB7CiAgICBjb25zdCBvdXQgPSBbXTsKICAgIGNvbnN0IHdhbGsgPSAobm9kZSkgPT4gewogICAgICBpZiAoIW5vZGUgfHwgIW5vZGUucXVlcnlTZWxlY3RvckFsbCkgcmV0dXJuOwogICAgICB0cnkgewogICAgICAgIG5vZGUucXVlcnlTZWxlY3RvckFsbChzZWxlY3RvcikuZm9yRWFjaCgoZWwpID0+IG91dC5wdXNoKGVsKSk7CiAgICAgIH0gY2F0Y2ggKF9lKSB7fQogICAgICB0cnkgewogICAgICAgIG5vZGUucXVlcnlTZWxlY3RvckFsbCgiKiIpLmZvckVhY2goKGVsKSA9PiB7CiAgICAgICAgICBpZiAoZWwuc2hhZG93Um9vdCkgd2FsayhlbC5zaGFkb3dSb290KTsKICAgICAgICB9KTsKICAgICAgfSBjYXRjaCAoX2UpIHt9CiAgICB9OwogICAgd2Fsayhyb290KTsKICAgIHJldHVybiBvdXQ7CiAgfQoKICBmdW5jdGlvbiBpc1Zpc2libGUoZWwpIHsKICAgIGlmICghZWwpIHJldHVybiBmYWxzZTsKICAgIGNvbnN0IHIgPSBlbC5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgIHJldHVybiByLndpZHRoID4gMCAmJiByLmhlaWdodCA+IDA7CiAgfQoKICBhc3luYyBmdW5jdGlvbiB0cnVzdGVkQ2xpY2tFbChlbCkgewogICAgaWYgKCFlbCkgcmV0dXJuIGZhbHNlOwogICAgdHJ5IHsgZWwuc2Nyb2xsSW50b1ZpZXcoeyBibG9jazogIm5lYXJlc3QiIH0pOyB9IGNhdGNoIChfZSkge30KICAgIGNvbnN0IHIgPSBlbC5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgIGNvbnN0IGN4ID0gTWF0aC5yb3VuZChyLmxlZnQgKyByLndpZHRoIC8gMik7CiAgICBjb25zdCBjeSA9IE1hdGgucm91bmQoci50b3AgKyByLmhlaWdodCAvIDIpOwogICAgY29uc3QgcmVzID0gYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX1RSVVNURURfQ0xJQ0siLCB4OiBjeCwgeTogY3kgfSk7CiAgICBpZiAocmVzICYmIHJlcy5vaykgcmV0dXJuIHRydWU7CiAgICAvLyBGYWxsYmFjayBpZiBkZWJ1Z2dlciBhdHRhY2ggd2FzIGRlY2xpbmVkL2J1c3kKICAgIGNsaWNrRWwoZWwpOwogICAgcmV0dXJuIHRydWU7CiAgfQoKICBmdW5jdGlvbiBjbGlja0VsKGVsKSB7CiAgICBpZiAoIWVsKSByZXR1cm4gZmFsc2U7CiAgICB0cnkgeyBlbC5zY3JvbGxJbnRvVmlldyh7IGJsb2NrOiAibmVhcmVzdCIgfSk7IH0gY2F0Y2ggKF9lKSB7fQogICAgdHJ5IHsKICAgICAgY29uc3QgciA9IGVsLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICBjb25zdCBjeCA9IHIubGVmdCArIHIud2lkdGggLyAyOwogICAgICBjb25zdCBjeSA9IHIudG9wICsgci5oZWlnaHQgLyAyOwogICAgICBjb25zdCBvcHRzID0geyBidWJibGVzOiB0cnVlLCBjYW5jZWxhYmxlOiB0cnVlLCBjb21wb3NlZDogdHJ1ZSwgdmlldzogd2luZG93LCBjbGllbnRYOiBjeCwgY2xpZW50WTogY3ksIGJ1dHRvbjogMCwgYnV0dG9uczogMSB9OwogICAgICBlbC5mb2N1cyAmJiBlbC5mb2N1cygpOwogICAgICBlbC5kaXNwYXRjaEV2ZW50KG5ldyBQb2ludGVyRXZlbnQoInBvaW50ZXJkb3duIiwgb3B0cykpOwogICAgICBlbC5kaXNwYXRjaEV2ZW50KG5ldyBNb3VzZUV2ZW50KCJtb3VzZWRvd24iLCBvcHRzKSk7CiAgICAgIGVsLmRpc3BhdGNoRXZlbnQobmV3IFBvaW50ZXJFdmVudCgicG9pbnRlcnVwIiwgeyAuLi5vcHRzLCBidXR0b25zOiAwIH0pKTsKICAgICAgZWwuZGlzcGF0Y2hFdmVudChuZXcgTW91c2VFdmVudCgibW91c2V1cCIsIHsgLi4ub3B0cywgYnV0dG9uczogMCB9KSk7CiAgICB9IGNhdGNoIChfZSkge30KICAgIGVsLmNsaWNrKCk7CiAgICByZXR1cm4gdHJ1ZTsKICB9CgogIGZ1bmN0aW9uIGdldFByb21wdElucHV0KCkgewogICAgLy8gUHJlZmVyIHZpc2libGUgdGV4dGFyZWEgb3IgY29udGVudGVkaXRhYmxlIGluIHRoZSBsb3dlciBoYWxmIG9mIHRoZSB2aWV3cG9ydCAoRmxvdydzIGJvdHRvbSBwcm9tcHQgYmFyKQogICAgY29uc3QgY2FuZHMgPSBBcnJheS5mcm9tKAogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCd0ZXh0YXJlYSwgZGl2W2NvbnRlbnRlZGl0YWJsZT0idHJ1ZSJdW3JvbGU9InRleHRib3giXSwgZGl2W2NvbnRlbnRlZGl0YWJsZT0idHJ1ZSJdJykKICAgICkuZmlsdGVyKChlbCkgPT4gewogICAgICBpZiAoIWlzVmlzaWJsZShlbCkpIHJldHVybiBmYWxzZTsKICAgICAgY29uc3QgcGggPSAoKGVsLmdldEF0dHJpYnV0ZSgicGxhY2Vob2xkZXIiKSB8fCAiIikgKyAiICIgKyAoZWwuZ2V0QXR0cmlidXRlKCJhcmlhLWxhYmVsIikgfHwgIiIpKS50b0xvd2VyQ2FzZSgpOwogICAgICBpZiAocGguaW5jbHVkZXMoInTDrG0ga2nhur9tIikgfHwgcGguaW5jbHVkZXMoInNlYXJjaCIpKSByZXR1cm4gZmFsc2U7CiAgICAgIHJldHVybiB0cnVlOwogICAgfSk7CiAgICBpZiAoIWNhbmRzLmxlbmd0aCkgcmV0dXJuIG51bGw7CiAgICAvLyBQcmVmZXIgdGhlIG9uZSBsb3dlc3Qgb24gc2NyZWVuIChwcm9tcHQgY29tcG9zZXIgYmFyKQogICAgY2FuZHMuc29ydCgoYSwgYikgPT4gYi5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKS50b3AgLSBhLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpLnRvcCk7CiAgICByZXR1cm4gY2FuZHNbMF07CiAgfQoKICBmdW5jdGlvbiBnZXRDb21wb3NlckNvbnRhaW5lcihwcm9tcHRFbCkgewogICAgaWYgKCFwcm9tcHRFbCkgcmV0dXJuIGRvY3VtZW50LmJvZHk7CiAgICBsZXQgY3VyID0gcHJvbXB0RWwucGFyZW50RWxlbWVudDsKICAgIGxldCBiZXN0ID0gY3VyIHx8IGRvY3VtZW50LmJvZHk7CiAgICBmb3IgKGxldCBpID0gMDsgaSA8IDEwICYmIGN1ciAmJiBjdXIgIT09IGRvY3VtZW50LmJvZHk7IGkrKykgewogICAgICBjb25zdCByID0gY3VyLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICBpZiAoci5oZWlnaHQgPiBNYXRoLm1pbig2MjAsIHdpbmRvdy5pbm5lckhlaWdodCAqIDAuODUpKSBicmVhazsKICAgICAgY29uc3QgYnRucyA9IHF1ZXJ5QWxsRGVlcCgiYnV0dG9uLCBbcm9sZT1cImJ1dHRvblwiXSIsIGN1cikuZmlsdGVyKGlzVmlzaWJsZSk7CiAgICAgIGlmIChidG5zLmxlbmd0aCA+PSAyKSBiZXN0ID0gY3VyOwogICAgICBjb25zdCBoYXNUb29sYmFyID0gYnRucy5zb21lKChiKSA9PiB7CiAgICAgICAgY29uc3QgdCA9IChiLmlubmVyVGV4dCB8fCAiIikudHJpbSgpLnRvTG93ZXJDYXNlKCk7CiAgICAgICAgcmV0dXJuIHQuaW5jbHVkZXMoInRpw6p1IGNodeG6qW4iKSB8fCB0LmluY2x1ZGVzKCJzdGFuZGFyZCIpIHx8IHQuaW5jbHVkZXMoIm9tbmkiKSB8fCB0ID09PSAiKyIgfHwgdCA9PT0gImFkZCI7CiAgICAgIH0pOwogICAgICBpZiAoaGFzVG9vbGJhciAmJiBidG5zLmxlbmd0aCA+PSAzKSByZXR1cm4gY3VyOwogICAgICBjdXIgPSBjdXIucGFyZW50RWxlbWVudDsKICAgIH0KICAgIHJldHVybiBiZXN0OwogIH0KCiAgZnVuY3Rpb24gZmluZEFkZEJ1dHRvbihjb21wb3NlckJveCkgewogICAgY29uc3QgYnRucyA9IEFycmF5LmZyb20oY29tcG9zZXJCb3gucXVlcnlTZWxlY3RvckFsbCgiYnV0dG9uIikpLmZpbHRlcihpc1Zpc2libGUpOwogICAgY29uc3QgYm94UmVjdCA9IGNvbXBvc2VyQm94LmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgLy8gTG9vayBmb3IgJysnIGJ1dHRvbiBvbiB0aGUgbGVmdCBzaWRlIG9mIHRoZSBwcm9tcHQgYmFyCiAgICBmb3IgKGNvbnN0IGIgb2YgYnRucykgewogICAgICBjb25zdCB0eHQgPSAoYi5pbm5lclRleHQgfHwgIiIpLnRyaW0oKS50b0xvd2VyQ2FzZSgpOwogICAgICBjb25zdCBhcmlhID0gKGIuZ2V0QXR0cmlidXRlKCJhcmlhLWxhYmVsIikgfHwgIiIpLnRvTG93ZXJDYXNlKCk7CiAgICAgIGlmICh0eHQgPT09ICIrIiB8fCB0eHQgPT09ICJhZGQiIHx8IGFyaWEuaW5jbHVkZXMoInRow6ptIikgfHwgYXJpYS5pbmNsdWRlcygiYWRkIikgfHwgYXJpYS5pbmNsdWRlcygiYXR0YWNoIikpIHsKICAgICAgICByZXR1cm4gYjsKICAgICAgfQogICAgfQogICAgLy8gRmFsbGJhY2s6IGxlZnQtbW9zdCBib3R0b20gYnV0dG9uIGluc2lkZSBjb21wb3NlckJveAogICAgY29uc3QgbG93ZXJCdG5zID0gYnRucy5maWx0ZXIoKGIpID0+IGIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCkuYm90dG9tID49IGJveFJlY3QuYm90dG9tIC0gNzApOwogICAgaWYgKGxvd2VyQnRucy5sZW5ndGgpIHsKICAgICAgbG93ZXJCdG5zLnNvcnQoKGEsIGIpID0+IGEuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCkubGVmdCAtIGIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCkubGVmdCk7CiAgICAgIHJldHVybiBsb3dlckJ0bnNbMF07CiAgICB9CiAgICByZXR1cm4gbnVsbDsKICB9CgogIGZ1bmN0aW9uIF9pc1doaXRlUm91bmRTZW5kQnRuKGIpIHsKICAgIHRyeSB7CiAgICAgIGNvbnN0IHIgPSBiLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICBpZiAoci53aWR0aCA8IDI0IHx8IHIud2lkdGggPiA3MiB8fCByLmhlaWdodCA8IDI0IHx8IHIuaGVpZ2h0ID4gNzIpIHJldHVybiBmYWxzZTsKICAgICAgY29uc3QgYmcgPSB3aW5kb3cuZ2V0Q29tcHV0ZWRTdHlsZShiKS5iYWNrZ3JvdW5kQ29sb3IgfHwgIiI7CiAgICAgIGNvbnN0IG0gPSBiZy5tYXRjaCgvcmdiYT9cKChcZCspLFxzKihcZCspLFxzKihcZCspLyk7CiAgICAgIGlmIChtICYmIE51bWJlcihtWzFdKSA+PSAyMDAgJiYgTnVtYmVyKG1bMl0pID49IDIwMCAmJiBOdW1iZXIobVszXSkgPj0gMjAwKSByZXR1cm4gdHJ1ZTsKICAgIH0gY2F0Y2ggKF9lKSB7fQogICAgcmV0dXJuIGZhbHNlOwogIH0KCiAgZnVuY3Rpb24gZmluZFNlbmRCdXR0b24oY29tcG9zZXJCb3gsIGlucHV0RWwpIHsKICAgIGNvbnN0IGlucCA9IGlucHV0RWwgfHwgZ2V0UHJvbXB0SW5wdXQoKTsKICAgIGNvbnN0IGlyID0gaW5wID8gaW5wLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpIDogY29tcG9zZXJCb3guZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICBjb25zdCBtaW5ZID0gTWF0aC5tYXgoaXIudG9wICsgTWF0aC5taW4oMjAsIGlyLmhlaWdodCAqIDAuMzUpLCBpci5ib3R0b20gLSA1NSk7CiAgICBjb25zdCBtYXhZID0gaXIuYm90dG9tICsgMTAwOwogICAgY29uc3QgbWluWCA9IGlyLmxlZnQgKyBpci53aWR0aCAqIDAuNjsKICAgIGNvbnN0IG1heFggPSBpci5yaWdodCArIDcwOwoKICAgIGNvbnN0IGFsbCA9IHF1ZXJ5QWxsRGVlcCgiYnV0dG9uLCBbcm9sZT1cImJ1dHRvblwiXSwgW3RhYmluZGV4PVwiMFwiXSIpLmZpbHRlcigoYikgPT4gewogICAgICBpZiAoIWlzVmlzaWJsZShiKSB8fCBiLmRpc2FibGVkIHx8IGIuZ2V0QXR0cmlidXRlKCJhcmlhLWRpc2FibGVkIikgPT09ICJ0cnVlIikgcmV0dXJuIGZhbHNlOwogICAgICBpZiAoYi5jbG9zZXN0KCIjZ2hlcGNsaXAtZmxvdy1waWxsIikpIHJldHVybiBmYWxzZTsKICAgICAgY29uc3QgciA9IGIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICAgIC8vIFNUUklDVExZIGF0IHRoZSBib3R0b20tcmlnaHQgc3RyaXAgb2YgYWN0aXZlSW5wdXQgKGltcG9zc2libGUgdG8gaGl0IGdhbGxlcnkgY2FyZHMgYWJvdmUhKQogICAgICBpZiAoci50b3AgPCBtaW5ZIHx8IHIudG9wID4gbWF4WSkgcmV0dXJuIGZhbHNlOwogICAgICBpZiAoci5sZWZ0IDwgbWluWCB8fCByLnJpZ2h0ID4gbWF4WCkgcmV0dXJuIGZhbHNlOwogICAgICBpZiAoci53aWR0aCA8IDIwIHx8IHIud2lkdGggPiA3NiB8fCByLmhlaWdodCA8IDIwIHx8IHIuaGVpZ2h0ID4gNzYpIHJldHVybiBmYWxzZTsKICAgICAgY29uc3QgdHh0ID0gKChiLmlubmVyVGV4dCB8fCAiIikgKyAiICIgKyAoYi5nZXRBdHRyaWJ1dGUoImFyaWEtbGFiZWwiKSB8fCAiIikpLnRvTG93ZXJDYXNlKCk7CiAgICAgIGlmICh0eHQuaW5jbHVkZXMoInThuqFvIOG6o25oIMSR4buZbmciKSB8fCB0eHQuaW5jbHVkZXMoInRpw6p1IGNodeG6qW4iKSB8fCB0eHQuaW5jbHVkZXMoInN0YW5kYXJkIikgfHwgdHh0LmluY2x1ZGVzKCJ0aMOgbmggcGjhuqduIikgfHwgdHh0LmluY2x1ZGVzKCJvbW5pIikgfHwgdHh0LmluY2x1ZGVzKCLEkcOzbmciKSB8fCB0eHQuaW5jbHVkZXMoImNsb3NlIikgfHwgdHh0LmluY2x1ZGVzKCJ0deG7syBjaOG7jW4iKSB8fCB0eHQuaW5jbHVkZXMoInTDuXkgY2jhu41uIikgfHwgdHh0LmluY2x1ZGVzKCJtb3JlIG9wdGlvbiIpKSB7CiAgICAgICAgcmV0dXJuIGZhbHNlOwogICAgICB9CiAgICAgIHJldHVybiB0cnVlOwogICAgfSk7CiAgICBpZiAoIWFsbC5sZW5ndGgpIHJldHVybiBudWxsOwogICAgLy8gUGljayB0aGUgcmlnaHQtbW9zdCwgYm90dG9tLW1vc3Qgcm91bmQgaWNvbiBidXR0b24gcmlnaHQgYXQgdGhlIGJvdHRvbS1yaWdodCBjb3JuZXIgb2YgYWN0aXZlSW5wdXQhCiAgICBhbGwuc29ydCgoYSwgYikgPT4gKGIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCkucmlnaHQgLSBhLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpLnJpZ2h0KSB8fCAoYi5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKS5ib3R0b20gLSBhLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpLmJvdHRvbSkpOwogICAgcmV0dXJuIGFsbFswXTsKICB9CgogIGZ1bmN0aW9uIGZpbmRCdXR0b25CeVRleHQocGF0dGVybnMpIHsKICAgIGNvbnN0IGVscyA9IEFycmF5LmZyb20oZG9jdW1lbnQucXVlcnlTZWxlY3RvckFsbCgnYnV0dG9uLCBbcm9sZT0iYnV0dG9uIl0nKSkuZmlsdGVyKGlzVmlzaWJsZSk7CiAgICBmb3IgKGNvbnN0IGVsIG9mIGVscykgewogICAgICBjb25zdCB0ID0gKGVsLmlubmVyVGV4dCB8fCBlbC50ZXh0Q29udGVudCB8fCAiIikucmVwbGFjZSgvXHMrL2csICIgIikudHJpbSgpLnRvTG93ZXJDYXNlKCk7CiAgICAgIGNvbnN0IGEgPSAoZWwuZ2V0QXR0cmlidXRlKCJhcmlhLWxhYmVsIikgfHwgIiIpLnRvTG93ZXJDYXNlKCk7CiAgICAgIGZvciAoY29uc3QgcGF0IG9mIHBhdHRlcm5zKSB7CiAgICAgICAgaWYgKHQuaW5jbHVkZXMocGF0KSB8fCBhLmluY2x1ZGVzKHBhdCkpIHJldHVybiBlbDsKICAgICAgfQogICAgfQogICAgcmV0dXJuIG51bGw7CiAgfQoKICBmdW5jdGlvbiBnZXRDb21wb3NlclRodW1iSW1ncyhjb21wb3NlckJveCkgewogICAgcmV0dXJuIHF1ZXJ5QWxsRGVlcCgiaW1nIiwgY29tcG9zZXJCb3gpLmZpbHRlcigoaW0pID0+IHsKICAgICAgY29uc3QgciA9IGltLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICByZXR1cm4gci53aWR0aCA+PSAyNCAmJiByLndpZHRoIDw9IDEyMCAmJiByLmhlaWdodCA+PSAyNCAmJiByLmhlaWdodCA8PSAxMjA7CiAgICB9KTsKICB9CgogIGFzeW5jIGZ1bmN0aW9uIG9wZW5OZXdGbG93Q2hhdCgpIHsKICAgIC8vIEFMV0FZUyBjbGljayB0aGUgIisiIGJ1dHRvbiByaWdodCBuZXh0IHRvICJDdeG7mWMgdHLDsiBjaHV54buHbiIgaW4gdGhlIGxlZnQgc2lkZWJhciBzbyBFVkVSWSBpbWFnZSBzdGFydHMgaW4gYSAxMDAlIGZyZXNoIGNoYXQhCiAgICBjb25zdCBjaGF0TGJsID0gcXVlcnlBbGxEZWVwKCJkaXYsIHNwYW4sIHAsIGJ1dHRvbiwgYSIpLmZpbmQoKGVsKSA9PiB7CiAgICAgIGlmICghaXNWaXNpYmxlKGVsKSB8fCBlbC5jaGlsZHJlbi5sZW5ndGggPiAzKSByZXR1cm4gZmFsc2U7CiAgICAgIGNvbnN0IHIgPSBlbC5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgaWYgKHIubGVmdCA+IDI4MCB8fCByLmhlaWdodCA+IDU1KSByZXR1cm4gZmFsc2U7CiAgICAgIGNvbnN0IHQgPSAoZWwuaW5uZXJUZXh0IHx8ICIiKS50cmltKCkudG9Mb3dlckNhc2UoKTsKICAgICAgcmV0dXJuIHQgPT09ICJjdeG7mWMgdHLDsiBjaHV54buHbiIgfHwgdCA9PT0gImNoYXRzIiB8fCB0ID09PSAiY29udmVyc2F0aW9ucyI7CiAgICB9KTsKICAgIGlmICghY2hhdExibCkgcmV0dXJuIGZhbHNlOwogICAgY29uc3QgY3IgPSBjaGF0TGJsLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgY29uc3Qgcm93QnRucyA9IHF1ZXJ5QWxsRGVlcCgiYnV0dG9uLCBbcm9sZT1cImJ1dHRvblwiXSIpLmZpbHRlcigoYikgPT4gewogICAgICBpZiAoIWlzVmlzaWJsZShiKSkgcmV0dXJuIGZhbHNlOwogICAgICBjb25zdCByID0gYi5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgaWYgKE1hdGguYWJzKChyLnRvcCArIHIuaGVpZ2h0IC8gMikgLSAoY3IudG9wICsgY3IuaGVpZ2h0IC8gMikpID4gMjYpIHJldHVybiBmYWxzZTsKICAgICAgaWYgKHIubGVmdCA8IGNyLnJpZ2h0IC0gMTIgfHwgci5sZWZ0ID4gY3IucmlnaHQgKyAxNDApIHJldHVybiBmYWxzZTsKICAgICAgcmV0dXJuIHIud2lkdGggPD0gNDggJiYgci5oZWlnaHQgPD0gNDg7CiAgICB9KTsKICAgIGlmICghcm93QnRucy5sZW5ndGgpIHJldHVybiBmYWxzZTsKICAgIC8vIFRoZSAiKyIgYnV0dG9uIGlzIEFMV0FZUyB0aGUgbGVmdC1tb3N0IGljb24gaW1tZWRpYXRlbHkgdG8gdGhlIHJpZ2h0IG9mICJDdeG7mWMgdHLDsiBjaHV54buHbiIgKGJlZm9yZSB0aGUgIl4iIGNoZXZyb24hKQogICAgcm93QnRucy5zb3J0KChhLCBiKSA9PiBhLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpLmxlZnQgLSBiLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpLmxlZnQpOwogICAgY2xpY2tFbChyb3dCdG5zWzBdKTsKICAgIGF3YWl0IHNsZWVwKDEyMDApOwogICAgcmV0dXJuIHRydWU7CiAgfQoKICBhc3luYyBmdW5jdGlvbiBjbGVhckxlZnRvdmVyQXR0YWNobWVudHMoY29tcG9zZXJCb3gpIHsKICAgIC8vIFRyeSBjbGlja2luZyB0aGUgcmVtb3ZlL1ggYnV0dG9uIGRpcmVjdGx5IG9uIGFueSBsZWZ0b3ZlciBhdHRhY2hlZCB0aHVtYm5haWwKICAgIGZvciAobGV0IHJvdW5kID0gMDsgcm91bmQgPCA1OyByb3VuZCsrKSB7CiAgICAgIGNvbnN0IGJveE5vdyA9IGdldENvbXBvc2VyQ29udGFpbmVyKGdldFByb21wdElucHV0KCkgfHwgY29tcG9zZXJCb3gpOwogICAgICBjb25zdCB0aHVtYnMgPSBnZXRDb21wb3NlclRodW1iSW1ncyhib3hOb3cpOwogICAgICBpZiAoIXRodW1icy5sZW5ndGgpIGJyZWFrOwogICAgICBsZXQgcmVtb3ZlZE9uZSA9IGZhbHNlOwogICAgICBmb3IgKGNvbnN0IGltIG9mIHRodW1icykgewogICAgICAgIHRyeSB7IGltLmRpc3BhdGNoRXZlbnQobmV3IE1vdXNlRXZlbnQoIm1vdXNlZW50ZXIiLCB7IGJ1YmJsZXM6IHRydWUgfSkpOyB9IGNhdGNoIChfZSkge30KICAgICAgICBhd2FpdCBzbGVlcCgxNTApOwogICAgICAgIGNvbnN0IHdyYXAgPSBpbS5wYXJlbnRFbGVtZW50ICYmIGltLnBhcmVudEVsZW1lbnQucGFyZW50RWxlbWVudCA/IGltLnBhcmVudEVsZW1lbnQucGFyZW50RWxlbWVudCA6IGltLnBhcmVudEVsZW1lbnQ7CiAgICAgICAgaWYgKHdyYXApIHsKICAgICAgICAgIGNvbnN0IHJtQnRuID0gcXVlcnlBbGxEZWVwKCJidXR0b24sIFtyb2xlPVwiYnV0dG9uXCJdIiwgd3JhcCkuZmluZCgoYikgPT4gaXNWaXNpYmxlKGIpKTsKICAgICAgICAgIGlmIChybUJ0bikgewogICAgICAgICAgICBybUJ0bi5jbGljaygpOwogICAgICAgICAgICByZW1vdmVkT25lID0gdHJ1ZTsKICAgICAgICAgICAgYXdhaXQgc2xlZXAoMzUwKTsKICAgICAgICAgICAgYnJlYWs7CiAgICAgICAgICB9CiAgICAgICAgfQogICAgICB9CiAgICAgIGlmICghcmVtb3ZlZE9uZSkgYnJlYWs7CiAgICB9CiAgfQoKICBmdW5jdGlvbiBnZXRGbG93UHJvZ3Jlc3NQZXJjZW50KCkgewogICAgLy8gRGV0ZWN0IEZsb3cgZ2VuZXJhdGluZyBjYXJkIG92ZXJsYXkgbGlrZSAiNDAlIiwgIjc1JSIgaW4gdGhlIGdhbGxlcnkKICAgIGNvbnN0IGVscyA9IHF1ZXJ5QWxsRGVlcCgiZGl2LCBzcGFuLCBwIik7CiAgICBmb3IgKGNvbnN0IGVsIG9mIGVscykgewogICAgICBpZiAoZWwuY2hpbGRyZW4ubGVuZ3RoID4gMCB8fCAhaXNWaXNpYmxlKGVsKSkgY29udGludWU7CiAgICAgIGNvbnN0IHQgPSAoZWwudGV4dENvbnRlbnQgfHwgIiIpLnRyaW0oKTsKICAgICAgaWYgKC9eXGR7MSwyfSUkLy50ZXN0KHQpKSB7CiAgICAgICAgY29uc3QgciA9IGVsLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICAgIGlmIChyLnRvcCA8IHdpbmRvdy5pbm5lckhlaWdodCAqIDAuNzUpIHJldHVybiB0OwogICAgICB9CiAgICB9CiAgICByZXR1cm4gIiI7CiAgfQoKICBmdW5jdGlvbiBzZXRQcm9tcHRUZXh0KGlucHV0RWwsIHRleHQpIHsKICAgIGlucHV0RWwuZm9jdXMoKTsKICAgIGlmIChpbnB1dEVsLnRhZ05hbWUgPT09ICJURVhUQVJFQSIgfHwgaW5wdXRFbC50YWdOYW1lID09PSAiSU5QVVQiKSB7CiAgICAgIGNvbnN0IHByb3RvID0gaW5wdXRFbC50YWdOYW1lID09PSAiVEVYVEFSRUEiID8gd2luZG93LkhUTUxUZXh0QXJlYUVsZW1lbnQucHJvdG90eXBlIDogd2luZG93LkhUTUxJbnB1dEVsZW1lbnQucHJvdG90eXBlOwogICAgICBjb25zdCBzZXR0ZXIgPSBPYmplY3QuZ2V0T3duUHJvcGVydHlEZXNjcmlwdG9yKHByb3RvLCAidmFsdWUiKS5zZXQ7CiAgICAgIHNldHRlci5jYWxsKGlucHV0RWwsIHRleHQpOwogICAgICBpbnB1dEVsLmRpc3BhdGNoRXZlbnQobmV3IEV2ZW50KCJpbnB1dCIsIHsgYnViYmxlczogdHJ1ZSB9KSk7CiAgICAgIGlucHV0RWwuZGlzcGF0Y2hFdmVudChuZXcgRXZlbnQoImNoYW5nZSIsIHsgYnViYmxlczogdHJ1ZSB9KSk7CiAgICAgIHJldHVybjsKICAgIH0KICAgIHRyeSB7CiAgICAgIGNvbnN0IHNlbCA9IHdpbmRvdy5nZXRTZWxlY3Rpb24oKTsKICAgICAgY29uc3QgcmFuZ2UgPSBkb2N1bWVudC5jcmVhdGVSYW5nZSgpOwogICAgICByYW5nZS5zZWxlY3ROb2RlQ29udGVudHMoaW5wdXRFbCk7CiAgICAgIHNlbC5yZW1vdmVBbGxSYW5nZXMoKTsKICAgICAgc2VsLmFkZFJhbmdlKHJhbmdlKTsKICAgICAgZG9jdW1lbnQuZXhlY0NvbW1hbmQoImRlbGV0ZSIsIGZhbHNlKTsKICAgICAgY29uc3Qgb2sgPSBkb2N1bWVudC5leGVjQ29tbWFuZCgiaW5zZXJ0VGV4dCIsIGZhbHNlLCB0ZXh0KTsKICAgICAgaWYgKG9rICYmIChpbnB1dEVsLmlubmVyVGV4dCB8fCAiIikudHJpbSgpLmxlbmd0aCA+PSBNYXRoLm1pbigxMCwgdGV4dC5sZW5ndGgpKSB7CiAgICAgICAgaW5wdXRFbC5kaXNwYXRjaEV2ZW50KG5ldyBFdmVudCgiaW5wdXQiLCB7IGJ1YmJsZXM6IHRydWUgfSkpOwogICAgICAgIHJldHVybjsKICAgICAgfQogICAgfSBjYXRjaCAoX2UpIHt9CiAgICBpbnB1dEVsLnRleHRDb250ZW50ID0gdGV4dDsKICAgIGlucHV0RWwuZGlzcGF0Y2hFdmVudChuZXcgSW5wdXRFdmVudCgiaW5wdXQiLCB7IGJ1YmJsZXM6IHRydWUsIGlucHV0VHlwZTogImluc2VydFRleHQiLCBkYXRhOiB0ZXh0IH0pKTsKICB9CgogIGZ1bmN0aW9uIGlzR2FsbGVyeUdlbmVyYXRlZEltZyhpbWcsIGNvbXBvc2VyQm94KSB7CiAgICBpZiAoIWltZyB8fCAhaW1nLnNyYykgcmV0dXJuIGZhbHNlOwogICAgY29uc3Qgc3JjID0gaW1nLnNyYzsKICAgIGlmIChzcmMuc3RhcnRzV2l0aCgiZGF0YTppbWFnZS9zdmciKSB8fCBzcmMuaW5jbHVkZXMoImZhdmljb24iKSB8fCBzcmMuaW5jbHVkZXMoImF2YXRhciIpIHx8IHNyYy5pbmNsdWRlcygiZ29vZ2xldXNlcmNvbnRlbnQuY29tL2EvIikpIHsKICAgICAgcmV0dXJuIGZhbHNlOwogICAgfQogICAgaWYgKGltZy5jbG9zZXN0KCJuYXYiKSB8fCBpbWcuY2xvc2VzdCgiYXNpZGUiKSB8fCBpbWcuY2xvc2VzdCgnW3JvbGU9ImRpYWxvZyJdJykgfHwgaW1nLmNsb3Nlc3QoIiNnaGVwY2xpcC1mbG93LXBpbGwiKSkgcmV0dXJuIGZhbHNlOwogICAgY29uc3QgciA9IGltZy5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgIC8vIEV4Y2x1ZGUgdGlueSBzcXVhcmUgdGh1bWJuYWlscyBpbnNpZGUgdGhlIHByb21wdCBib3gsIGJ1dCBBTExPVyBuYXJyb3cgOToxNiBwb3J0cmFpdCBjYXJkcyAod2lkdGggPj0gNTVweCwgaGVpZ2h0ID49IDg1cHgpIQogICAgaWYgKHIud2lkdGggPCA1NSB8fCByLmhlaWdodCA8IDg1KSByZXR1cm4gZmFsc2U7CiAgICBjb25zdCBudyA9IGltZy5uYXR1cmFsV2lkdGggfHwgMDsKICAgIGNvbnN0IG5oID0gaW1nLm5hdHVyYWxIZWlnaHQgfHwgMDsKICAgIGlmIChudyA8IDIwMCB8fCBuaCA8IDIwMCkgcmV0dXJuIGZhbHNlOwogICAgY29uc3QgY3MgPSB3aW5kb3cuZ2V0Q29tcHV0ZWRTdHlsZShpbWcpOwogICAgaWYgKGNzICYmIGNzLmZpbHRlciAmJiBjcy5maWx0ZXIuaW5jbHVkZXMoImJsdXIiKSkgcmV0dXJuIGZhbHNlOwogICAgcmV0dXJuIHRydWU7CiAgfQoKICBmdW5jdGlvbiBzbmFwc2hvdEdhbGxlcnlJbWdTcmNzKGNvbXBvc2VyQm94KSB7CiAgICBjb25zdCBzZXQgPSBuZXcgU2V0KCk7CiAgICBxdWVyeUFsbERlZXAoImltZyIpLmZvckVhY2goKGltZykgPT4gewogICAgICBpZiAoaW1nLnNyYykgc2V0LmFkZChpbWcuc3JjKTsKICAgIH0pOwogICAgcmV0dXJuIHNldDsKICB9CgogIGZ1bmN0aW9uIGZpbmROZXdlc3RGbG93SW1nKHByZVNlbmRTcmNzLCBjb21wb3NlckJveCkgewogICAgY29uc3QgZnJlc2ggPSBbXTsKICAgIGZvciAoY29uc3QgaW1nIG9mIHF1ZXJ5QWxsRGVlcCgiaW1nIikpIHsKICAgICAgaWYgKCFpbWcuY29tcGxldGUpIGNvbnRpbnVlOwogICAgICBpZiAoIWlzR2FsbGVyeUdlbmVyYXRlZEltZyhpbWcsIGNvbXBvc2VyQm94KSkgY29udGludWU7CiAgICAgIGlmIChwcmVTZW5kU3Jjcy5oYXMoaW1nLnNyYykpIGNvbnRpbnVlOwogICAgICBmcmVzaC5wdXNoKGltZyk7CiAgICB9CiAgICBpZiAoIWZyZXNoLmxlbmd0aCkgcmV0dXJuIG51bGw7CiAgICAvLyBBbHdheXMgcGljayB0aGUgVE9QLUxFRlQtTU9TVCBicmFuZC1uZXcgY2FyZCBpbiAnSMO0bSBuYXknICh3aGVyZSBGbG93IHBsYWNlcyB0aGUgZnJlc2hseSBnZW5lcmF0ZWQgaW1hZ2UhKQogICAgZnJlc2guc29ydCgoYSwgYikgPT4gewogICAgICBjb25zdCByYSA9IGEuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICAgIGNvbnN0IHJiID0gYi5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgaWYgKE1hdGguYWJzKHJhLnRvcCAtIHJiLnRvcCkgPiA0MCkgcmV0dXJuIHJhLnRvcCAtIHJiLnRvcDsKICAgICAgcmV0dXJuIHJhLmxlZnQgLSByYi5sZWZ0OwogICAgfSk7CiAgICByZXR1cm4gZnJlc2hbMF07CiAgfQoKICBhc3luYyBmdW5jdGlvbiBleHRyYWN0SW1hZ2VBc0RhdGFVcmwoaW1nKSB7CiAgICBjb25zdCBzcmMgPSBpbWcuc3JjOwogICAgLy8gVXBncmFkZSBHb29nbGUgRmxvdyBwcmV2aWV3IHRodW1ibmFpbCBVUkxzIHRvIGZ1bGwgMUsrIHJlc29sdXRpb24hCiAgICAvLyBIYW5kbGVzOiAuLi49dzI4Ni1oNTEyLXJ3LCAuLi49dzI4Nj9hdXRodXNlcj0xLCAuLi4/dz0yODYmaD01MTIsIC4uLiZ3aWR0aD0yODYKICAgIGNvbnN0IGhpQ2FuZHMgPSBbXTsKICAgIGlmIChzcmMuc3RhcnRzV2l0aCgiaHR0cHM6Ly8iKSkgewogICAgICBpZiAoLz0oW3doc11cZCtbXiY/XSopLy50ZXN0KHNyYykpIHsKICAgICAgICBoaUNhbmRzLnB1c2goc3JjLnJlcGxhY2UoLz0oW3doc11cZCtbXiY/XSopLywgIj1zMCIpKTsKICAgICAgfQogICAgICBpZiAoLyhbPyZdKSh3fHdpZHRoKT1cZCsvaS50ZXN0KHNyYykpIHsKICAgICAgICBoaUNhbmRzLnB1c2goc3JjLnJlcGxhY2UoLyhbPyZdKSh3fHdpZHRoKT1cZCsvZ2ksICIkMSQyPTIwNDgiKS5yZXBsYWNlKC8oWz8mXSkoaHxoZWlnaHQpPVxkKy9naSwgIiQxJDI9MjA0OCIpKTsKICAgICAgICBoaUNhbmRzLnB1c2goc3JjLnJlcGxhY2UoLyhbPyZdKSh3fHdpZHRofGh8aGVpZ2h0fHN6KT1cZCsvZ2ksICIiKS5yZXBsYWNlKC9bPyZdJC8sICIiKSk7CiAgICAgIH0KICAgIH0KICAgIGZvciAoY29uc3QgdSBvZiBoaUNhbmRzKSB7CiAgICAgIGlmICghdSB8fCB1ID09PSBzcmMpIGNvbnRpbnVlOwogICAgICB0cnkgewogICAgICAgIGNvbnN0IHJIaSA9IGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9GRVRDSF9FWFRFUk5BTF9JTUciLCB1cmw6IHUgfSk7CiAgICAgICAgaWYgKHJIaSAmJiBySGkub2sgJiYgckhpLmI2NCAmJiBySGkuYjY0Lmxlbmd0aCA+IDgwMDAwKSB7CiAgICAgICAgICByZXR1cm4gYGRhdGE6JHtySGkubWltZSB8fCAiaW1hZ2UvcG5nIn07YmFzZTY0LCR7ckhpLmI2NH1gOwogICAgICAgIH0KICAgICAgfSBjYXRjaCAoX2UpIHt9CiAgICB9CiAgICBpZiAoc3JjLnN0YXJ0c1dpdGgoImJsb2I6IikgfHwgc3JjLnN0YXJ0c1dpdGgoImh0dHBzOi8vZmxvdy5nb29nbGUuY29tLyIpKSB7CiAgICAgIHRyeSB7CiAgICAgICAgY29uc3QgciA9IGF3YWl0IGZldGNoKHNyYywgeyBjcmVkZW50aWFsczogImluY2x1ZGUiIH0pOwogICAgICAgIGlmIChyLm9rKSB7CiAgICAgICAgICBjb25zdCBibG9iID0gYXdhaXQgci5ibG9iKCk7CiAgICAgICAgICBpZiAoYmxvYi5zaXplID4gNDA5NikgcmV0dXJuIGF3YWl0IGJsb2JUb0Jhc2U2NChibG9iKTsKICAgICAgICB9CiAgICAgIH0gY2F0Y2ggKF9lKSB7fQogICAgfQogICAgaWYgKHNyYy5zdGFydHNXaXRoKCJodHRwczovLyIpKSB7CiAgICAgIGNvbnN0IHIgPSBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfRkVUQ0hfRVhURVJOQUxfSU1HIiwgdXJsOiBzcmMgfSk7CiAgICAgIGlmIChyICYmIHIub2sgJiYgci5iNjQgJiYgci5iNjQubGVuZ3RoID4gNDAwMCkgewogICAgICAgIHJldHVybiBgZGF0YToke3IubWltZSB8fCAiaW1hZ2UvcG5nIn07YmFzZTY0LCR7ci5iNjR9YDsKICAgICAgfQogICAgfQogICAgdHJ5IHsKICAgICAgY29uc3QgYyA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoImNhbnZhcyIpOwogICAgICBjLndpZHRoID0gaW1nLm5hdHVyYWxXaWR0aCB8fCBpbWcud2lkdGg7CiAgICAgIGMuaGVpZ2h0ID0gaW1nLm5hdHVyYWxIZWlnaHQgfHwgaW1nLmhlaWdodDsKICAgICAgY29uc3QgY3R4ID0gYy5nZXRDb250ZXh0KCIyZCIpOwogICAgICBjdHguZHJhd0ltYWdlKGltZywgMCwgMCk7CiAgICAgIGNvbnN0IGR1ID0gYy50b0RhdGFVUkwoImltYWdlL3BuZyIpOwogICAgICBpZiAoZHUgJiYgZHUubGVuZ3RoID4gNDAwMCkgcmV0dXJuIGR1OwogICAgfSBjYXRjaCAoX2UpIHt9CiAgICB0aHJvdyBuZXcgRXJyb3IoIktow7RuZyB0csOtY2ggxJHGsOG7o2MgZOG7ryBsaeG7h3Ug4bqjbmggdOG7qyBHb29nbGUgRmxvdy4iKTsKICB9CgogIGZ1bmN0aW9uIGRldGVjdEZsb3dCbG9jaygpIHsKICAgIGNvbnN0IHR4dCA9IChkb2N1bWVudC5ib2R5ICYmIGRvY3VtZW50LmJvZHkuaW5uZXJUZXh0KSA/IGRvY3VtZW50LmJvZHkuaW5uZXJUZXh0LnNsaWNlKDAsIDM1MDApLnRvTG93ZXJDYXNlKCkgOiAiIjsKICAgIGlmICh0eHQuaW5jbHVkZXMoIsSRw6MgZMO5bmcgaOG6v3QgdMOtbiBk4bulbmciKSB8fCB0eHQuaW5jbHVkZXMoIm91dCBvZiBjcmVkaXRzIikgfHwgdHh0LmluY2x1ZGVzKCJubyBjcmVkaXRzIHJlbWFpbmluZyIpKSB7CiAgICAgIHJldHVybiAiVMOgaSBraG/huqNuIEdvb2dsZSBGbG93IMSRw6MgaOG6v3QgdMOtbiBk4bulbmcgQUkg4oCUIGjDo3kgxJHhu5VpIG5pY2sgRmxvdyBy4buTaSBi4bqlbSBUaeG6v3AgdOG7pWMuIjsKICAgIH0KICAgIHJldHVybiBudWxsOwogIH0KCiAgYXN5bmMgZnVuY3Rpb24gdXBsb2FkQW5kQXR0YWNoRmxvd0ltYWdlKGZpbGUsIGNvbXBvc2VyQm94KSB7CiAgICAvLyBTdGVwIDE6IENsaWNrICcrJyBidXR0b24gdG8gb3BlbiBtZWRpYSBwaWNrZXIgcG9wdXAKICAgIGNvbnN0IGFkZEJ0biA9IGZpbmRBZGRCdXR0b24oY29tcG9zZXJCb3gpOwogICAgaWYgKCFhZGRCdG4pIHRocm93IG5ldyBFcnJvcigiS2jDtG5nIHTDrG0gdGjhuqV5IG7DunQgJysnIHRyb25nIGtodW5nIG5o4bqtcCBHb29nbGUgRmxvdy4iKTsKICAgIGNsaWNrRWwoYWRkQnRuKTsKICAgIGF3YWl0IHNsZWVwKDgwMCk7CgogICAgLy8gU3RlcCAyOiBGaW5kIDxpbnB1dCB0eXBlPSJmaWxlIj4gKEdvb2dsZSBGbG93IG1vdW50cyBpdCBpbnNpZGUgdGhlIHBpY2tlciBwb3B1cCBvciBib2R5KQogICAgbGV0IGZpbGVJbnB1dCA9IEFycmF5LmZyb20oZG9jdW1lbnQucXVlcnlTZWxlY3RvckFsbCgnaW5wdXRbdHlwZT0iZmlsZSJdJykpLmZpbmQoKGVsKSA9PiAhZWwuZGlzYWJsZWQpIHx8IG51bGw7CiAgICBpZiAoIWZpbGVJbnB1dCkgewogICAgICAvLyBXYWl0IGJyaWVmbHkgaW4gY2FzZSBwb3B1cCBtb3VudHMgaW5wdXQgbGF6aWx5CiAgICAgIGZvciAobGV0IGkgPSAwOyBpIDwgNiAmJiAhZmlsZUlucHV0OyBpKyspIHsKICAgICAgICBhd2FpdCBzbGVlcCgzMDApOwogICAgICAgIGZpbGVJbnB1dCA9IEFycmF5LmZyb20oZG9jdW1lbnQucXVlcnlTZWxlY3RvckFsbCgnaW5wdXRbdHlwZT0iZmlsZSJdJykpLmZpbmQoKGVsKSA9PiAhZWwuZGlzYWJsZWQpIHx8IG51bGw7CiAgICAgIH0KICAgIH0KCiAgICBjb25zdCBwcmVQb3B1cEltZ3MgPSBuZXcgU2V0KHF1ZXJ5QWxsRGVlcCgiaW1nIikubWFwKChpbSkgPT4gaW0uc3JjKS5maWx0ZXIoQm9vbGVhbikpOwogICAgY29uc3QgcHJlQm94SW1nU3JjcyA9IG5ldyBTZXQoZ2V0Q29tcG9zZXJUaHVtYkltZ3MoZ2V0Q29tcG9zZXJDb250YWluZXIoZ2V0UHJvbXB0SW5wdXQoKSB8fCBjb21wb3NlckJveCkpLm1hcCgoaW0pID0+IGltLnNyYykuZmlsdGVyKEJvb2xlYW4pKTsKICAgIGlmIChmaWxlSW5wdXQpIHsKICAgICAgY29uc3QgZHQgPSBuZXcgRGF0YVRyYW5zZmVyKCk7CiAgICAgIGR0Lml0ZW1zLmFkZChmaWxlKTsKICAgICAgZmlsZUlucHV0LmZpbGVzID0gZHQuZmlsZXM7CiAgICAgIGZpbGVJbnB1dC5kaXNwYXRjaEV2ZW50KG5ldyBFdmVudCgiaW5wdXQiLCB7IGJ1YmJsZXM6IHRydWUgfSkpOwogICAgICBmaWxlSW5wdXQuZGlzcGF0Y2hFdmVudChuZXcgRXZlbnQoImNoYW5nZSIsIHsgYnViYmxlczogdHJ1ZSB9KSk7CiAgICB9IGVsc2UgewogICAgICBjb25zdCBwRWwgPSBnZXRQcm9tcHRJbnB1dCgpOwogICAgICBpZiAocEVsKSB7CiAgICAgICAgcEVsLmZvY3VzKCk7CiAgICAgICAgY29uc3QgZHQgPSBuZXcgRGF0YVRyYW5zZmVyKCk7CiAgICAgICAgZHQuaXRlbXMuYWRkKGZpbGUpOwogICAgICAgIHBFbC5kaXNwYXRjaEV2ZW50KG5ldyBDbGlwYm9hcmRFdmVudCgicGFzdGUiLCB7IGJ1YmJsZXM6IHRydWUsIGNhbmNlbGFibGU6IHRydWUsIGNsaXBib2FyZERhdGE6IGR0IH0pKTsKICAgICAgfSBlbHNlIHsKICAgICAgICB0aHJvdyBuZXcgRXJyb3IoIktow7RuZyB0w6xtIHRo4bqleSDDtCB04bqjaSDhuqNuaCAoaW5wdXQgZmlsZSkgdHLDqm4gR29vZ2xlIEZsb3cuIik7CiAgICAgIH0KICAgIH0KCiAgICAvLyBTdGVwIDM6IEdvb2dsZSBGbG93IEFMV0FZUyBhdXRvLWF0dGFjaGVzIGZpbGVzIHVwbG9hZGVkIHZpYSA8aW5wdXQgdHlwZT0iZmlsZSI+IGRpcmVjdGx5IGludG8gdGhlIHByb21wdCBib3ghCiAgICAvLyBORVZFUiBjbGljayAiVGjDqm0gdsOgbyBjw6J1IGzhu4duaCIgb24gYW55IG90aGVyIHBvcHVwIGl0ZW0gKHRoYXQgY2F1c2VkIDIgaW1hZ2VzIHRvIGJlIGF0dGFjaGVkISkuCiAgICAvLyBKdXN0IGNsb3NlIHRoZSBwb3B1cCBpbW1lZGlhdGVseSB3aXRoIEVzY2FwZSBhbmQgd2FpdCBmb3IgT05MWSBvdXIgYnJhbmQtbmV3IHVwbG9hZGVkIHRodW1ibmFpbCB0byBmaW5pc2ggbG9hZGluZyEKICAgIGF3YWl0IHNsZWVwKDYwMCk7CiAgICBpZiAoZmluZEJ1dHRvbkJ5VGV4dChbInRow6ptIHbDoG8gY8OidSBs4buHbmgiLCAiYWRkIHRvIHByb21wdCJdKSkgewogICAgICBkb2N1bWVudC5kaXNwYXRjaEV2ZW50KG5ldyBLZXlib2FyZEV2ZW50KCJrZXlkb3duIiwgeyBrZXk6ICJFc2NhcGUiLCBjb2RlOiAiRXNjYXBlIiwga2V5Q29kZTogMjcsIGJ1YmJsZXM6IHRydWUgfSkpOwogICAgICBhd2FpdCBzbGVlcCgzMDApOwogICAgfQogICAgY29uc3QgdDAgPSBEYXRlLm5vdygpOwogICAgbGV0IGF0dGFjaGVkT2sgPSBmYWxzZTsKICAgIHdoaWxlIChEYXRlLm5vdygpIC0gdDAgPCAyMjAwMCkgewogICAgICBhd2FpdCBzbGVlcCg3MDApOwogICAgICBjb25zdCBib3hOb3cgPSBnZXRDb21wb3NlckNvbnRhaW5lcihnZXRQcm9tcHRJbnB1dCgpIHx8IGNvbXBvc2VyQm94KTsKICAgICAgY29uc3QgbmV3VGh1bWJzID0gZ2V0Q29tcG9zZXJUaHVtYkltZ3MoYm94Tm93KS5maWx0ZXIoCiAgICAgICAgKGltKSA9PiBpbS5zcmMgJiYgIXByZUJveEltZ1NyY3MuaGFzKGltLnNyYykgJiYgaW0uY29tcGxldGUgJiYgKGltLm5hdHVyYWxXaWR0aCB8fCAwKSA+IDIwCiAgICAgICk7CiAgICAgIGlmIChuZXdUaHVtYnMubGVuZ3RoKSB7CiAgICAgICAgYXR0YWNoZWRPayA9IHRydWU7CiAgICAgICAgYnJlYWs7CiAgICAgIH0KICAgIH0KCiAgICBpZiAoIWF0dGFjaGVkT2spIHsKICAgICAgdGhyb3cgbmV3IEVycm9yKCLhuqJuaCBt4bubaSB04bqjaSBsw6puIGNoxrBhIGfhuq9uIMSRw7puZyB2w6BvIMO0IGPDonUgbOG7h25oIEdvb2dsZSBGbG93ICjEkcOjIGNo4bq3biB04bqhbyBuaOG6p20g4bqjbmggY8WpISkuIik7CiAgICB9CiAgICBhd2FpdCBzbGVlcCg5MDApOwogIH0KCiAgYXN5bmMgZnVuY3Rpb24gcnVuT25lVGFzayh0YXNrKSB7CiAgICBidXN5ID0gdHJ1ZTsKICAgIGNvbnN0IGxhYmVsID0gYFske3Rhc2suaW5kZXggKyAxfS8ke3Rhc2sudG90YWx9XSAke3Rhc2suaW1hZ2VfbmFtZS5zbGljZSgwLCAyMil9YDsKCiAgICB0cnkgewogICAgICBjb25zdCBibG9ja2VkID0gZGV0ZWN0Rmxvd0Jsb2NrKCk7CiAgICAgIGlmIChibG9ja2VkKSB7CiAgICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvZXJyb3IiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgZXJyb3I6IGJsb2NrZWQsIHBhdXNlX3F1ZXVlOiB0cnVlLCB3b3JrZXJfaWQ6IFdPUktFUl9JRCB9IH0pOwogICAgICAgIHNldFBpbGwoIuKPuCBHb29nbGUgRmxvdyBo4bq/dCB0w61uIGThu6VuZyIsICLilrYiKTsKICAgICAgICByZXR1cm47CiAgICAgIH0KCiAgICAgIC8vIEFMV0FZUyBvcGVuIGEgYnJhbmQtbmV3IGNvbnZlcnNhdGlvbiAoIisgQ3Xhu5ljIHRyw7IgY2h1eeG7h24iKSBCRUZPUkUgRVZFUlkgSU1BR0Ugc28gRmxvdyBuZXZlciByZW1lbWJlcnMgdGhlIHByZXZpb3VzIG91dGZpdCEKICAgICAgc2V0UGlsbChg8J+MvyAke2xhYmVsfSDigKIgTeG7nyBjdeG7mWMgdHLDsiBjaHV54buHbiBt4bubaS4uLmAsICLij7giKTsKICAgICAgYXdhaXQgb3Blbk5ld0Zsb3dDaGF0KCk7CgogICAgICBjb25zdCBwcm9tcHRJbnB1dCA9IGdldFByb21wdElucHV0KCk7CiAgICAgIGlmICghcHJvbXB0SW5wdXQpIHsKICAgICAgICBhd2FpdCBiZ1NlbmQoewogICAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L2Vycm9yIiwKICAgICAgICAgIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBlcnJvcjogIkNoxrBhIHRo4bqleSDDtCBuaOG6rXAgR29vZ2xlIEZsb3cgKGjDo3kgbeG7nyBz4bq1biAxIGThu7Egw6FuIHRyw6puIGZsb3cuZ29vZ2xlLmNvbSkuIiwgcGF1c2VfcXVldWU6IHRydWUsIHdvcmtlcl9pZDogV09SS0VSX0lEIH0sCiAgICAgICAgfSk7CiAgICAgICAgc2V0UGlsbCgi4o+4IEjDo3kgbeG7nyBk4buxIMOhbiBHb29nbGUgRmxvdyIsICLilrYiKTsKICAgICAgICByZXR1cm47CiAgICAgIH0KCiAgICAgIGNvbnN0IGNvbXBvc2VyQm94ID0gZ2V0Q29tcG9zZXJDb250YWluZXIocHJvbXB0SW5wdXQpOwogICAgICBhd2FpdCBjbGVhckxlZnRvdmVyQXR0YWNobWVudHMoY29tcG9zZXJCb3gpOwoKICAgICAgc2V0UGlsbChg8J+TpCAke2xhYmVsfSDigKIgVOG6o2kg4bqjbmggbMOqbiBGbG93Li4uYCwgIuKPuCIpOwogICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9zdGFnZSIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBtZXNzYWdlOiAixJBhbmcgdOG6o2kg4bqjbmggc+G6o24gcGjhuqltIGzDqm4gR29vZ2xlIEZsb3cuLi4iIH0gfSk7CgogICAgICBjb25zdCBpbWdSZXNwID0gYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0ZFVENIX0lOUFVUX0lNQUdFIiwgcGF0aDogdGFzay5pbWFnZV9wYXRoIH0pOwogICAgICBpZiAoIWltZ1Jlc3AgfHwgIWltZ1Jlc3Aub2sgfHwgIWltZ1Jlc3AuYjY0KSB7CiAgICAgICAgdGhyb3cgbmV3IEVycm9yKCJLaMO0bmcgxJHhu41jIMSRxrDhu6NjIGZpbGUg4bqjbmggZ+G7kWM6ICIgKyAoaW1nUmVzcCAmJiBpbWdSZXNwLmVycm9yKSk7CiAgICAgIH0KICAgICAgY29uc3QgYmxvYiA9IGJhc2U2NFRvQmxvYihpbWdSZXNwLmI2NCwgaW1nUmVzcC5taW1lIHx8ICJpbWFnZS9qcGVnIik7CiAgICAgIGNvbnN0IGZpbGUgPSBuZXcgRmlsZShbYmxvYl0sIHRhc2suaW1hZ2VfbmFtZSwgeyB0eXBlOiBpbWdSZXNwLm1pbWUgfHwgImltYWdlL2pwZWciIH0pOwoKICAgICAgYXdhaXQgdXBsb2FkQW5kQXR0YWNoRmxvd0ltYWdlKGZpbGUsIGNvbXBvc2VyQm94KTsKCiAgICAgIC8vIFJlLXF1ZXJ5IHByb21wdCBpbnB1dCBhZnRlciBhdHRhY2hpbmcgaW1hZ2UKICAgICAgY29uc3QgYWN0aXZlSW5wdXQgPSBnZXRQcm9tcHRJbnB1dCgpIHx8IHByb21wdElucHV0OwogICAgICBjb25zdCBhY3RpdmVCb3ggPSBnZXRDb21wb3NlckNvbnRhaW5lcihhY3RpdmVJbnB1dCk7CiAgICAgIHNldFByb21wdFRleHQoYWN0aXZlSW5wdXQsIHRhc2sucHJvbXB0KTsKICAgICAgLy8gV2FpdCAzLjhzIHNvIHRoZSB1cGxvYWRlZCBzb3VyY2UgaW1hZ2UgZmluaXNoZXMgYXBwZWFyaW5nIGluICdIw7RtIG5heScgYmVmb3JlIHNuYXBzaG90dGluZyBwcmVTZW5kU3JjcyEKICAgICAgYXdhaXQgc2xlZXAoMzgwMCk7CgogICAgICAvLyBTbmFwc2hvdCBBTEwgZXhpc3RpbmcgaW1ncyBSSUdIVCBCRUZPUkUgU2VuZCAoZXhjbHVkZXMgdGhlIHVwbG9hZGVkIHByb2R1Y3QgaW1hZ2UgaW4gJ0jDtG0gbmF5JyEpCiAgICAgIGNvbnN0IHByZVNlbmRTcmNzID0gc25hcHNob3RHYWxsZXJ5SW1nU3JjcyhhY3RpdmVCb3gpOwoKICAgICAgc2V0UGlsbChg4pyoICR7bGFiZWx9IOKAoiBGbG93IMSRYW5nIHbhur0g4bqjbmguLi5gLCAi4o+4Iik7CiAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIG1lc3NhZ2U6ICJHb29nbGUgRmxvdyDEkWFuZyB24bq9IOG6o25oLi4uIiB9IH0pOwoKICAgICAgbGV0IHNlbmRCdG4gPSBudWxsOwogICAgICBmb3IgKGxldCB3ID0gMDsgdyA8IDEwICYmICFzZW5kQnRuOyB3KyspIHsKICAgICAgICBzZW5kQnRuID0gZmluZFNlbmRCdXR0b24oYWN0aXZlQm94LCBhY3RpdmVJbnB1dCk7CiAgICAgICAgaWYgKCFzZW5kQnRuKSBhd2FpdCBzbGVlcCg0MDApOwogICAgICB9CiAgICAgIGxldCBsYXN0U2VuZERpYWcgPSAibm8tYnRuIjsKICAgICAgaWYgKHNlbmRCdG4gJiYgIXNlbmRCdG4uZGlzYWJsZWQpIHsKICAgICAgICBjb25zdCByID0gc2VuZEJ0bi5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgICBjb25zdCBiVGFnID0gKHNlbmRCdG4uZ2V0QXR0cmlidXRlKCJhcmlhLWxhYmVsIikgfHwgc2VuZEJ0bi5pbm5lclRleHQgfHwgc2VuZEJ0bi50YWdOYW1lIHx8ICIiKS5yZXBsYWNlKC9ccysvZywgIiAiKS50cmltKCkuc2xpY2UoMCwgMjIpOwogICAgICAgIGxhc3RTZW5kRGlhZyA9IGBidG49JHtzZW5kQnRuLnRhZ05hbWV9OiR7YlRhZ31AJHtNYXRoLnJvdW5kKHIubGVmdCl9LCR7TWF0aC5yb3VuZChyLnRvcCl9YDsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9zdGFnZSIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBtZXNzYWdlOiBgR29vZ2xlIEZsb3cgxJFhbmcgduG6vSAoJHtsYXN0U2VuZERpYWd9KS4uLmAgfSB9KTsKICAgICAgICBhd2FpdCB0cnVzdGVkQ2xpY2tFbChzZW5kQnRuKTsKICAgICAgfSBlbHNlIHsKICAgICAgICBsYXN0U2VuZERpYWcgPSAiZW50ZXItZmFsbGJhY2siOwogICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIG1lc3NhZ2U6ICJHb29nbGUgRmxvdyDEkWFuZyBn4butaSBi4bqxbmcgcGjDrW0gRW50ZXIuLi4iIH0gfSk7CiAgICAgICAgYWN0aXZlSW5wdXQuZm9jdXMoKTsKICAgICAgICBhY3RpdmVJbnB1dC5kaXNwYXRjaEV2ZW50KG5ldyBLZXlib2FyZEV2ZW50KCJrZXlkb3duIiwgeyBrZXk6ICJFbnRlciIsIGNvZGU6ICJFbnRlciIsIGtleUNvZGU6IDEzLCB3aGljaDogMTMsIGJ1YmJsZXM6IHRydWUsIGNhbmNlbGFibGU6IHRydWUgfSkpOwogICAgICAgIGFjdGl2ZUlucHV0LmRpc3BhdGNoRXZlbnQobmV3IEtleWJvYXJkRXZlbnQoImtleXVwIiwgeyBrZXk6ICJFbnRlciIsIGNvZGU6ICJFbnRlciIsIGtleUNvZGU6IDEzLCB3aGljaDogMTMsIGJ1YmJsZXM6IHRydWUsIGNhbmNlbGFibGU6IHRydWUgfSkpOwogICAgICB9CgogICAgICBhd2FpdCBzbGVlcCgzMDAwKTsKICAgICAgY29uc3QgdFN0YXJ0ID0gRGF0ZS5ub3coKTsKICAgICAgY29uc3QgbWF4R2VuTXMgPSAxODAwMDA7CiAgICAgIGxldCBmb3VuZEltZyA9IG51bGw7CiAgICAgIGxldCBsYXN0U3JjID0gIiI7CiAgICAgIGxldCBzdGFibGVTaW5jZSA9IDA7CiAgICAgIGxldCBsYXN0U3RhZ2VQdXNoID0gMDsKICAgICAgbGV0IHJlc2VuZFRyaWVzID0gMDsKICAgICAgbGV0IGZsb3dSZXRyeUNsaWNrcyA9IDA7CiAgICAgIGxldCBsYXN0Rmxvd1JldHJ5QXQgPSAwOwoKICAgICAgd2hpbGUgKERhdGUubm93KCkgLSB0U3RhcnQgPCBtYXhHZW5NcykgewogICAgICAgIGlmIChsb2NhbFBhdXNlZCkgcmV0dXJuOwogICAgICAgIGNvbnN0IGVsYXBzZWQgPSBNYXRoLnJvdW5kKChEYXRlLm5vdygpIC0gdFN0YXJ0KSAvIDEwMDApOwoKICAgICAgICAvLyBBdXRvLWNsaWNrIEdvb2dsZSBGbG93IHRyYW5zaWVudCBlcnJvciB3aGl0ZSBidXR0b24gIlRo4butIGzhuqFpIiAvICJUcnkgYWdhaW4iICgixJDDoyB44bqjeSByYSBs4buXaS4gSMOjeSB0aOG7rSBs4bqhaS4iKQogICAgICAgIGlmIChlbGFwc2VkID49IDQgJiYgZmxvd1JldHJ5Q2xpY2tzIDwgMiAmJiAoRGF0ZS5ub3coKSAtIGxhc3RGbG93UmV0cnlBdCA+PSA4MDAwKSkgewogICAgICAgICAgY29uc3QgcmV0cnlCdG4gPSBxdWVyeUFsbERlZXAoImJ1dHRvbiwgW3JvbGU9XCJidXR0b25cIl0iKS5maW5kKChiKSA9PiB7CiAgICAgICAgICAgIGlmICghaXNWaXNpYmxlKGIpIHx8IGIuZGlzYWJsZWQpIHJldHVybiBmYWxzZTsKICAgICAgICAgICAgY29uc3QgciA9IGIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICAgICAgICAgIGlmIChyLnRvcCA8IDEwMCB8fCByLmhlaWdodCA8IDI4IHx8IHIuaGVpZ2h0ID4gNjQgfHwgci53aWR0aCA8IDEyMCkgcmV0dXJuIGZhbHNlOwogICAgICAgICAgICBjb25zdCB0ID0gKGIuaW5uZXJUZXh0IHx8ICIiKS50cmltKCkudG9Mb3dlckNhc2UoKTsKICAgICAgICAgICAgcmV0dXJuIHQgPT09ICJ0aOG7rSBs4bqhaSIgfHwgdCA9PT0gInRyeSBhZ2FpbiIgfHwgdCA9PT0gInJldHJ5IjsKICAgICAgICAgIH0pOwogICAgICAgICAgaWYgKHJldHJ5QnRuKSB7CiAgICAgICAgICAgIGZsb3dSZXRyeUNsaWNrcysrOwogICAgICAgICAgICBsYXN0Rmxvd1JldHJ5QXQgPSBEYXRlLm5vdygpOwogICAgICAgICAgICBzZXRQaWxsKGDihrsgJHtsYWJlbH0g4oCiIEZsb3cgYsOhbyBs4buXaSB04bqhbSwgdOG7sSBi4bqlbSBUaOG7rSBs4bqhaSAoJHtmbG93UmV0cnlDbGlja3N9LzIpLi4uYCwgIuKPuCIpOwogICAgICAgICAgICBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9zdGFnZSIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBtZXNzYWdlOiBgRmxvdyBiw6FvIGzhu5dpIHThuqFtIOKAlCB04buxIGLhuqVtIFRo4butIGzhuqFpICgke2Zsb3dSZXRyeUNsaWNrc30vMikuLi5gIH0gfSk7CiAgICAgICAgICAgIGF3YWl0IHRydXN0ZWRDbGlja0VsKHJldHJ5QnRuKTsKICAgICAgICAgICAgYXdhaXQgc2xlZXAoMjUwMCk7CiAgICAgICAgICAgIGNvbnRpbnVlOwogICAgICAgICAgfQogICAgICAgIH0KCiAgICAgICAgLy8gUmV0cnkgc2VuZCBpZiBwcm9tcHQgdGV4dCBpcyBzdGlsbCBzaXR0aW5nIHVuLXNlbnQgaW4gdGhlIGJveAogICAgICAgIGlmIChlbGFwc2VkID49IDUgJiYgZWxhcHNlZCA8PSAxOCAmJiByZXNlbmRUcmllcyA8IDIpIHsKICAgICAgICAgIGNvbnN0IGlucE5vdyA9IGdldFByb21wdElucHV0KCk7CiAgICAgICAgICBjb25zdCBjdXJUeHQgPSBpbnBOb3cgPyAoaW5wTm93LnZhbHVlIHx8IGlucE5vdy5pbm5lclRleHQgfHwgIiIpLnRyaW0oKSA6ICIiOwogICAgICAgICAgaWYgKGN1clR4dC5sZW5ndGggPiAyMCkgewogICAgICAgICAgICByZXNlbmRUcmllcysrOwogICAgICAgICAgICBjb25zdCBzYjIgPSBmaW5kU2VuZEJ1dHRvbihnZXRDb21wb3NlckNvbnRhaW5lcihpbnBOb3cpLCBpbnBOb3cpOwogICAgICAgICAgICBpZiAoc2IyICYmICFzYjIuZGlzYWJsZWQpIGF3YWl0IHRydXN0ZWRDbGlja0VsKHNiMik7CiAgICAgICAgICAgIGlucE5vdy5mb2N1cygpOwogICAgICAgICAgICBpbnBOb3cuZGlzcGF0Y2hFdmVudChuZXcgS2V5Ym9hcmRFdmVudCgia2V5ZG93biIsIHsga2V5OiAiRW50ZXIiLCBjb2RlOiAiRW50ZXIiLCBrZXlDb2RlOiAxMywgd2hpY2g6IDEzLCBidWJibGVzOiB0cnVlLCBjYW5jZWxhYmxlOiB0cnVlIH0pKTsKICAgICAgICAgICAgYXdhaXQgc2xlZXAoMjAwMCk7CiAgICAgICAgICAgIGNvbnRpbnVlOwogICAgICAgICAgfQogICAgICAgIH0KCiAgICAgICAgY29uc3QgcGN0U3RyID0gZ2V0Rmxvd1Byb2dyZXNzUGVyY2VudCgpOwogICAgICAgIGlmIChwY3RTdHIpIHsKICAgICAgICAgIC8vIFN0aWxsIGFjdGl2ZWx5IHJlbmRlcmluZyAoZS5nLiAiNDAlIikgLT4gTkVWRVIgZ3JhYiBhbiB1cGxvYWRlZCBzb3VyY2UgY2FyZCBlYXJseSEKICAgICAgICAgIHN0YWJsZVNpbmNlID0gMDsKICAgICAgICAgIGxhc3RTcmMgPSAiIjsKICAgICAgICAgIHNldFBpbGwoYPCfjIogJHtsYWJlbH0g4oCiIEZsb3cgxJFhbmcgduG6vSAke3BjdFN0cn0gKCR7ZWxhcHNlZH1zKS4uLmAsICLij7giKTsKICAgICAgICAgIGF3YWl0IHNsZWVwKDEyMDApOwogICAgICAgICAgY29udGludWU7CiAgICAgICAgfQogICAgICAgIC8vIE9ubHkgc3RhcnQgYWNjZXB0aW5nIGEgbmV3bHkgZ2VuZXJhdGVkIGltYWdlIGFmdGVyID49IDE0cyAocHJldmVudHMgZ3JhYmJpbmcgYSBkZWxheWVkIHVwbG9hZGVkIHNvdXJjZSBpbWFnZSEpCiAgICAgICAgY29uc3QgbmV3ZXN0ID0gZWxhcHNlZCA+PSAxNCA/IGZpbmROZXdlc3RGbG93SW1nKHByZVNlbmRTcmNzLCBhY3RpdmVCb3gpIDogbnVsbDsKICAgICAgICBpZiAobmV3ZXN0KSB7CiAgICAgICAgICBpZiAobmV3ZXN0LnNyYyAhPT0gbGFzdFNyYykgewogICAgICAgICAgICBsYXN0U3JjID0gbmV3ZXN0LnNyYzsKICAgICAgICAgICAgc3RhYmxlU2luY2UgPSBEYXRlLm5vdygpOwogICAgICAgICAgfQogICAgICAgICAgaWYgKERhdGUubm93KCkgLSBzdGFibGVTaW5jZSA+PSAyODAwKSB7CiAgICAgICAgICAgIGZvdW5kSW1nID0gbmV3ZXN0OwogICAgICAgICAgICBicmVhazsKICAgICAgICAgIH0KICAgICAgICAgIHNldFBpbGwoYOKcqCAke2xhYmVsfSDigKIgxJDDoyB0aOG6pXkg4bqjbmggKCR7bmV3ZXN0Lm5hdHVyYWxXaWR0aH14JHtuZXdlc3QubmF0dXJhbEhlaWdodH0pLi4uYCwgIuKPuCIpOwogICAgICAgIH0gZWxzZSB7CiAgICAgICAgICBzZXRQaWxsKGDwn4yKICR7bGFiZWx9IOKAoiBGbG93IMSRYW5nIHbhur0gKCR7ZWxhcHNlZH1zKS4uLmAsICLij7giKTsKICAgICAgICB9CgogICAgICAgIGlmIChEYXRlLm5vdygpIC0gbGFzdFN0YWdlUHVzaCA+PSA2MDAwKSB7CiAgICAgICAgICBsYXN0U3RhZ2VQdXNoID0gRGF0ZS5ub3coKTsKICAgICAgICAgIGJnU2VuZCh7CiAgICAgICAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwKICAgICAgICAgICAgYm9keTogewogICAgICAgICAgICAgIHRhc2tfaWQ6IHRhc2sudGFza19pZCwKICAgICAgICAgICAgICBtZXNzYWdlOiBuZXdlc3QKICAgICAgICAgICAgICAgID8gYEdvb2dsZSBGbG93IMSRw6MgduG6vSB4b25nICgke25ld2VzdC5uYXR1cmFsV2lkdGh9eCR7bmV3ZXN0Lm5hdHVyYWxIZWlnaHR9KSwgxJFhbmcgbMawdS4uLmAKICAgICAgICAgICAgICAgIDogYEdvb2dsZSBGbG93IMSRYW5nIHbhur0gKCR7ZWxhcHNlZH1zIOKAoiAke2xhc3RTZW5kRGlhZ30pLi4uYCwKICAgICAgICAgICAgfSwKICAgICAgICAgIH0pOwogICAgICAgIH0KICAgICAgICBhd2FpdCBzbGVlcCgxMjAwKTsKICAgICAgfQoKICAgICAgaWYgKCFmb3VuZEltZykgewogICAgICAgIGF3YWl0IGJnU2VuZCh7CiAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvZXJyb3IiLAogICAgICAgICAgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIGVycm9yOiAiS2jDtG5nIG5o4bqtbiDEkcaw4bujYyDhuqNuaCBr4bq/dCBxdeG6oyB04burIEdvb2dsZSBGbG93ICho4bq/dCBnaeG7nSBob+G6t2MgYuG7iyB04burIGNo4buRaSkuIiwgcGF1c2VfcXVldWU6IGZhbHNlLCB3b3JrZXJfaWQ6IFdPUktFUl9JRCB9LAogICAgICAgIH0pOwogICAgICAgIHNldFBpbGwoYOKaoO+4jyAke2xhYmVsfSDigKIgQuG7jyBxdWEsIHNhbmcgdOG6pW0ga+G6vy4uLmAsICLij7giKTsKICAgICAgfSBlbHNlIHsKICAgICAgICBzZXRQaWxsKGDwn5K+ICR7bGFiZWx9IOKAoiBDaHXhu5l0IHBo4bqjaSDihpIgVOG6o2kgeHXhu5FuZyDihpIgMUsuLi5gLCAi4o+4Iik7CiAgICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgbWVzc2FnZTogIsSQYW5nIGNodeG7mXQgcGjhuqNpIOKGkiBU4bqjaSB4deG7kW5nIOKGkiAxSyAoS8OtY2ggdGjGsOG7m2MgZ+G7kWMpLi4uIiB9IH0pOwogICAgICAgIGNvbnN0IHNpbmNlVHMgPSBEYXRlLm5vdygpIC8gMTAwMCAtIDE7CiAgICAgICAgbGV0IHNhdmVkVmlhMUsgPSBmYWxzZTsKICAgICAgICBsZXQgZGxEaWFnID0gImluaXQiOwogICAgICAgIHRyeSB7CiAgICAgICAgICB0cnkgeyBmb3VuZEltZy5zY3JvbGxJbnRvVmlldyh7IGJsb2NrOiAiY2VudGVyIiB9KTsgfSBjYXRjaCAoX2UpIHt9CiAgICAgICAgICBhd2FpdCBzbGVlcCgzMDApOwogICAgICAgICAgY29uc3QgaXIgPSBmb3VuZEltZy5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgICAgIGNvbnN0IGN4ID0gTWF0aC5yb3VuZChpci5sZWZ0ICsgaXIud2lkdGggLyAyKTsKICAgICAgICAgIGNvbnN0IGN5ID0gTWF0aC5yb3VuZChpci50b3AgKyBpci5oZWlnaHQgLyAyKTsKCiAgICAgICAgICAvLyBTdGVwIDE6IFJlYWwgUklHSFQtQ0xJQ0sgZGlyZWN0bHkgb24gdGhlIGdlbmVyYXRlZCBpbWFnZSAtPiBvcGVucyBGbG93IGNvbnRleHQgbWVudSEKICAgICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9UUlVTVEVEX1JJR0hUX0NMSUNLIiwgeDogY3gsIHk6IGN5IH0pOwogICAgICAgICAgYXdhaXQgc2xlZXAoNzAwKTsKCiAgICAgICAgICAvLyBTdGVwIDI6IEZpbmQgIlThuqNpIHh14buRbmciIC8gIkRvd25sb2FkIiBpbiB0aGUgY29udGV4dCBtZW51CiAgICAgICAgICBjb25zdCBkbE1lbnUgPSBxdWVyeUFsbERlZXAoJ1tyb2xlPSJtZW51aXRlbSJdLCBbcm9sZT0ibWVudWl0ZW1yYWRpbyJdLCBbcm9sZT0ib3B0aW9uIl0sIGJ1dHRvbiwgW3JvbGU9ImJ1dHRvbiJdLCBsaSwgYSwgZGl2LCBzcGFuJykuZmluZCgoZWwpID0+IHsKICAgICAgICAgICAgaWYgKCFpc1Zpc2libGUoZWwpIHx8IGVsLmNoaWxkcmVuLmxlbmd0aCA+IDQpIHJldHVybiBmYWxzZTsKICAgICAgICAgICAgY29uc3QgciA9IGVsLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICAgICAgICBpZiAoci5oZWlnaHQgPCAxNiB8fCByLmhlaWdodCA+IDY0IHx8IHIud2lkdGggPCA0MCB8fCByLndpZHRoID4gMzQwKSByZXR1cm4gZmFsc2U7CiAgICAgICAgICAgIGNvbnN0IHQgPSAoZWwuaW5uZXJUZXh0IHx8ICIiKS5yZXBsYWNlKC9ccysvZywgIiAiKS50cmltKCkudG9Mb3dlckNhc2UoKTsKICAgICAgICAgICAgcmV0dXJuIHQgPT09ICJ04bqjaSB4deG7kW5nIiB8fCB0LnN0YXJ0c1dpdGgoInThuqNpIHh14buRbmciKSB8fCB0ID09PSAiZG93bmxvYWQiIHx8IHQuc3RhcnRzV2l0aCgiZG93bmxvYWQiKTsKICAgICAgICAgIH0pOwoKICAgICAgICAgIGNvbnN0IGZpbmQxS0J0biA9ICgpID0+IHF1ZXJ5QWxsRGVlcCgnW3JvbGU9Im1lbnVpdGVtIl0sIFtyb2xlPSJtZW51aXRlbXJhZGlvIl0sIFtyb2xlPSJvcHRpb24iXSwgYnV0dG9uLCBbcm9sZT0iYnV0dG9uIl0sIGxpLCBkaXYsIHNwYW4nKS5maW5kKChlbCkgPT4gewogICAgICAgICAgICBpZiAoIWlzVmlzaWJsZShlbCkgfHwgZWwuY2hpbGRyZW4ubGVuZ3RoID4gNSkgcmV0dXJuIGZhbHNlOwogICAgICAgICAgICBjb25zdCByID0gZWwuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICAgICAgICAgIGlmIChyLmhlaWdodCA8IDE4IHx8IHIuaGVpZ2h0ID4gODQgfHwgci53aWR0aCA8IDQwIHx8IHIud2lkdGggPiAzNDApIHJldHVybiBmYWxzZTsKICAgICAgICAgICAgY29uc3QgdCA9IChlbC5pbm5lclRleHQgfHwgIiIpLnJlcGxhY2UoL1xzKy9nLCAiICIpLnRyaW0oKS50b0xvd2VyQ2FzZSgpOwogICAgICAgICAgICByZXR1cm4gdC5pbmNsdWRlcygia8OtY2ggdGjGsOG7m2MgZ+G7kWMiKSB8fCB0ID09PSAiMWsiIHx8IHQuc3RhcnRzV2l0aCgiMWsgIikgfHwgdC5zdGFydHNXaXRoKCIxa1xuIikgfHwgdC5pbmNsdWRlcygiKDFrKSIpIHx8IHQuaW5jbHVkZXMoIm9yaWdpbmFsIHNpemUiKTsKICAgICAgICAgIH0pOwoKICAgICAgICAgIGlmIChkbE1lbnUpIHsKICAgICAgICAgICAgZGxEaWFnID0gImZvdW5kLWRsIjsKICAgICAgICAgICAgLy8gVHJpZ2dlciBSYWRpeC9SZWFjdCBzdWJtZW51IHZpYSBwb2ludGVyZW50ZXIgKyBtb3VzZW92ZXIgKyBjbGljawogICAgICAgICAgICBjb25zdCBkciA9IGRsTWVudS5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgICAgICAgY29uc3QgZGN4ID0gTWF0aC5yb3VuZChkci5sZWZ0ICsgZHIud2lkdGggLyAyKTsKICAgICAgICAgICAgY29uc3QgZGN5ID0gTWF0aC5yb3VuZChkci50b3AgKyBkci5oZWlnaHQgLyAyKTsKICAgICAgICAgICAgdHJ5IHsKICAgICAgICAgICAgICBkbE1lbnUuZGlzcGF0Y2hFdmVudChuZXcgUG9pbnRlckV2ZW50KCJwb2ludGVyZW50ZXIiLCB7IGJ1YmJsZXM6IHRydWUsIGNsaWVudFg6IGRjeCwgY2xpZW50WTogZGN5IH0pKTsKICAgICAgICAgICAgICBkbE1lbnUuZGlzcGF0Y2hFdmVudChuZXcgUG9pbnRlckV2ZW50KCJwb2ludGVybW92ZSIsIHsgYnViYmxlczogdHJ1ZSwgY2xpZW50WDogZGN4LCBjbGllbnRZOiBkY3kgfSkpOwogICAgICAgICAgICAgIGRsTWVudS5kaXNwYXRjaEV2ZW50KG5ldyBNb3VzZUV2ZW50KCJtb3VzZW92ZXIiLCB7IGJ1YmJsZXM6IHRydWUsIGNsaWVudFg6IGRjeCwgY2xpZW50WTogZGN5IH0pKTsKICAgICAgICAgICAgfSBjYXRjaCAoX2UpIHt9CiAgICAgICAgICAgIGF3YWl0IHNsZWVwKDQ1MCk7CiAgICAgICAgICAgIGxldCBidG4xSyA9IGZpbmQxS0J0bigpOwogICAgICAgICAgICBpZiAoIWJ0bjFLKSB7CiAgICAgICAgICAgICAgYXdhaXQgdHJ1c3RlZENsaWNrRWwoZGxNZW51KTsKICAgICAgICAgICAgICBhd2FpdCBzbGVlcCg2MDApOwogICAgICAgICAgICAgIGJ0bjFLID0gZmluZDFLQnRuKCk7CiAgICAgICAgICAgIH0KICAgICAgICAgICAgaWYgKCFidG4xSykgewogICAgICAgICAgICAgIC8vIFNpbmdsZS1zZXNzaW9uIEhPVkVSX0FORF9DTElDSyBkaXJlY3RseSBpbnRvIHRoZSAxSyBzdWJtZW51IHBvc2l0aW9uIChyaWdodCBvZiBU4bqjaSB4deG7kW5nISkKICAgICAgICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfSE9WRVJfQU5EX0NMSUNLIiwgaHg6IGRjeCwgaHk6IGRjeSwgeDogTWF0aC5yb3VuZChkci5yaWdodCArIDc1KSwgeTogZGN5ICsgMTIgfSk7CiAgICAgICAgICAgICAgZGxEaWFnID0gImhvdmVyLWNvb3JkLTFLIjsKICAgICAgICAgICAgICBmb3IgKGxldCB3ID0gMDsgdyA8IDEyOyB3KyspIHsKICAgICAgICAgICAgICAgIGF3YWl0IHNsZWVwKDEwMDApOwogICAgICAgICAgICAgICAgY29uc3QgckRsID0gYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvY2xhaW1fZG93bmxvYWQiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgc2luY2VfdHM6IHNpbmNlVHMgfSB9KTsKICAgICAgICAgICAgICAgIGlmIChyRGwgJiYgckRsLm9rICYmIHJEbC5kYXRhICYmIHJEbC5kYXRhLm9rKSB7IHNhdmVkVmlhMUsgPSB0cnVlOyBicmVhazsgfQogICAgICAgICAgICAgIH0KICAgICAgICAgICAgfSBlbHNlIHsKICAgICAgICAgICAgICBkbERpYWcgPSAiY2xpY2tlZC0xSyI7CiAgICAgICAgICAgICAgY29uc3QgYnIgPSBidG4xSy5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfSE9WRVJfQU5EX0NMSUNLIiwgaHg6IGRjeCwgaHk6IGRjeSwgeDogTWF0aC5yb3VuZChici5sZWZ0ICsgYnIud2lkdGggLyAyKSwgeTogTWF0aC5yb3VuZChici50b3AgKyBici5oZWlnaHQgLyAyKSB9KTsKICAgICAgICAgICAgICBmb3IgKGxldCB3ID0gMDsgdyA8IDE0OyB3KyspIHsKICAgICAgICAgICAgICAgIGF3YWl0IHNsZWVwKDEwMDApOwogICAgICAgICAgICAgICAgY29uc3QgckRsID0gYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvY2xhaW1fZG93bmxvYWQiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgc2luY2VfdHM6IHNpbmNlVHMgfSB9KTsKICAgICAgICAgICAgICAgIGlmIChyRGwgJiYgckRsLm9rICYmIHJEbC5kYXRhICYmIHJEbC5kYXRhLm9rKSB7IHNhdmVkVmlhMUsgPSB0cnVlOyBicmVhazsgfQogICAgICAgICAgICAgIH0KICAgICAgICAgICAgfQogICAgICAgICAgfSBlbHNlIHsKICAgICAgICAgICAgZGxEaWFnID0gIm5vLWRsLWFmdGVyLXJjbGljayI7CiAgICAgICAgICB9CiAgICAgICAgICBkb2N1bWVudC5kaXNwYXRjaEV2ZW50KG5ldyBLZXlib2FyZEV2ZW50KCJrZXlkb3duIiwgeyBrZXk6ICJFc2NhcGUiLCBjb2RlOiAiRXNjYXBlIiwga2V5Q29kZTogMjcsIGJ1YmJsZXM6IHRydWUgfSkpOwogICAgICAgICAgYXdhaXQgc2xlZXAoMzAwKTsKICAgICAgICB9IGNhdGNoIChfZSkge30KCiAgICAgICAgaWYgKCFzYXZlZFZpYTFLKSB7CiAgICAgICAgICAvLyBHcmFjZWZ1bCBmYWxsYmFjazogdHJ5IGRpcmVjdCBoaS1yZXMgVVJMIHVwZ3JhZGUgZmlyc3QsIGFuZCBwYXNzIGRpYWcgaW5mbyBzbyB3ZSBjYW4gaW5zcGVjdCBpZiBzdGlsbCBzbWFsbAogICAgICAgICAgY29uc3QgZGF0YVVybCA9IGF3YWl0IGV4dHJhY3RJbWFnZUFzRGF0YVVybChmb3VuZEltZyk7CiAgICAgICAgICBjb25zdCBzdWIgPSBhd2FpdCBiZ1NlbmQoewogICAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgICAgcGF0aDogIi9hcGkvY2dwdC9zdWJtaXQiLAogICAgICAgICAgICBib2R5OiB7CiAgICAgICAgICAgICAgdGFza19pZDogdGFzay50YXNrX2lkLAogICAgICAgICAgICAgIGRhdGFfYjY0OiBkYXRhVXJsLAogICAgICAgICAgICAgIGRpYWc6IGAke2RsRGlhZ30gfCBzcmM9JHtTdHJpbmcoZm91bmRJbWcuc3JjIHx8ICIiKS5zbGljZSgwLCAxMTApfWAsCiAgICAgICAgICAgIH0sCiAgICAgICAgICB9KTsKICAgICAgICAgIGlmICghc3ViIHx8ICFzdWIub2spIHsKICAgICAgICAgICAgdGhyb3cgbmV3IEVycm9yKCJM4buXaSBsxrB1IOG6o25oIHbhu4EgR2hlcENsaXA6ICIgKyAoc3ViICYmIChzdWIuZXJyb3IgfHwgKHN1Yi5kYXRhICYmIHN1Yi5kYXRhLmVycm9yKSkpKTsKICAgICAgICAgIH0KICAgICAgICB9CiAgICAgICAgc2V0UGlsbChg4pyTIMSQw6MgbMawdSAke3Rhc2suaW5kZXggKyAxfS8ke3Rhc2sudG90YWx9ISBOZ2jhu4kgJHt0YXNrLmRlbGF5X3NlY31zLi4uYCwgIuKPuCIpOwogICAgICB9CgogICAgICBjb25zdCB3YWl0TXMgPSBNYXRoLm1heCgzLCB0YXNrLmRlbGF5X3NlYyB8fCA4KSAqIDEwMDA7CiAgICAgIGNvbnN0IHRDb29sID0gRGF0ZS5ub3coKTsKICAgICAgd2hpbGUgKERhdGUubm93KCkgLSB0Q29vbCA8IHdhaXRNcyAmJiAhbG9jYWxQYXVzZWQpIHsKICAgICAgICBjb25zdCByZW0gPSBNYXRoLmNlaWwoKHdhaXRNcyAtIChEYXRlLm5vdygpIC0gdENvb2wpKSAvIDEwMDApOwogICAgICAgIHNldFBpbGwoYOKPsyBYb25nICR7dGFzay5pbmRleCArIDF9LyR7dGFzay50b3RhbH0g4oCiIMSQ4bujaSAke3JlbX1zIHNhbmcgdOG6pW0ga+G6vy4uLmAsICLij7giKTsKICAgICAgICBhd2FpdCBzbGVlcCg1MDApOwogICAgICB9CiAgICB9IGNhdGNoIChlcnIpIHsKICAgICAgYXdhaXQgYmdTZW5kKHsKICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L2Vycm9yIiwKICAgICAgICBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgZXJyb3I6IFN0cmluZyhlcnIgJiYgZXJyLm1lc3NhZ2UgPyBlcnIubWVzc2FnZSA6IGVyciksIHBhdXNlX3F1ZXVlOiBmYWxzZSwgd29ya2VyX2lkOiBXT1JLRVJfSUQgfSwKICAgICAgfSk7CiAgICAgIHNldFBpbGwoYOKaoO+4jyBM4buXaSBGbG93OiAke1N0cmluZyhlcnIpLnNsaWNlKDAsIDM2KX1gLCAi4o+4Iik7CiAgICAgIGF3YWl0IHNsZWVwKDI1MDApOwogICAgfSBmaW5hbGx5IHsKICAgICAgYnVzeSA9IGZhbHNlOwogICAgfQogIH0KCiAgY29uc3QgV09SS0VSX0lEID0gImZsb3dfIiArIE1hdGgucmFuZG9tKCkudG9TdHJpbmcoMzYpLnNsaWNlKDIsIDEwKSArICJfIiArIERhdGUubm93KCkudG9TdHJpbmcoMzYpOwogIHdpbmRvdy5hZGRFdmVudExpc3RlbmVyKCJiZWZvcmV1bmxvYWQiLCAoKSA9PiB7CiAgICB0cnkgewogICAgICBuYXZpZ2F0b3Iuc2VuZEJlYWNvbigiaHR0cDovLzEyNy4wLjAuMTo4NzY1L2FwaS9jZ3B0L3JlbGVhc2UiLCBKU09OLnN0cmluZ2lmeSh7IHdvcmtlcl9pZDogV09SS0VSX0lEIH0pKTsKICAgIH0gY2F0Y2ggKF9lKSB7fQogIH0pOwoKICBzZXRJbnRlcnZhbCgoKSA9PiB7CiAgICBiZ1NlbmQoewogICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgcGF0aDogIi9hcGkvY2dwdC9oZWFydGJlYXQiLAogICAgICBib2R5OiB7IHVybDogd2luZG93LmxvY2F0aW9uLmhyZWYsIHdvcmtlcl9pZDogV09SS0VSX0lELCB2aXNpYmxlOiAhZG9jdW1lbnQuaGlkZGVuLCBlbmdpbmU6ICJmbG93IiB9LAogICAgfSkudGhlbigoaGIpID0+IHsKICAgICAgaWYgKGhiICYmIGhiLm9rICYmIGhiLmRhdGEpIHsKICAgICAgICBjb25uZWN0ZWQgPSB0cnVlOwogICAgICAgIGxvY2FsUGF1c2VkID0gQm9vbGVhbihoYi5kYXRhLnBhdXNlZCk7CiAgICAgIH0gZWxzZSB7CiAgICAgICAgY29ubmVjdGVkID0gZmFsc2U7CiAgICAgIH0KICAgIH0pOwogIH0sIDQwMDApOwoKICBhc3luYyBmdW5jdGlvbiBwb2xsTG9vcCgpIHsKICAgIGVuc3VyZVBpbGwoKTsKICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3JlY292ZXIiLCBib2R5OiB7IHdvcmtlcl9pZDogV09SS0VSX0lEIH0gfSk7CgogICAgd2hpbGUgKHRydWUpIHsKICAgICAgdHJ5IHsKICAgICAgICBpZiAoIWJ1c3kpIHsKICAgICAgICAgIGNvbnN0IGhiID0gYXdhaXQgYmdTZW5kKHsKICAgICAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvaGVhcnRiZWF0IiwKICAgICAgICAgICAgYm9keTogeyB1cmw6IHdpbmRvdy5sb2NhdGlvbi5ocmVmLCB3b3JrZXJfaWQ6IFdPUktFUl9JRCwgdmlzaWJsZTogIWRvY3VtZW50LmhpZGRlbiwgZW5naW5lOiAiZmxvdyIgfSwKICAgICAgICAgIH0pOwogICAgICAgICAgaWYgKGhiICYmIGhiLm9rICYmIGhiLmRhdGEpIHsKICAgICAgICAgICAgY29ubmVjdGVkID0gdHJ1ZTsKICAgICAgICAgICAgY29uc3Qgc3QgPSBoYi5kYXRhOwogICAgICAgICAgICBsb2NhbFBhdXNlZCA9IEJvb2xlYW4oc3QucGF1c2VkKTsKICAgICAgICAgICAgaWYgKHN0LnJ1bm5pbmcgJiYgIXN0LnBhdXNlZCAmJiBzdC5lbmdpbmUgPT09ICJmbG93IikgewogICAgICAgICAgICAgIGNvbnN0IG5leHQgPSBhd2FpdCBiZ1NlbmQoewogICAgICAgICAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L2NsYWltIiwKICAgICAgICAgICAgICAgIGJvZHk6IHsgd29ya2VyX2lkOiBXT1JLRVJfSUQsIHZpc2libGU6ICFkb2N1bWVudC5oaWRkZW4sIGVuZ2luZTogImZsb3ciIH0sCiAgICAgICAgICAgICAgfSk7CiAgICAgICAgICAgICAgaWYgKG5leHQgJiYgbmV4dC5vayAmJiBuZXh0LmRhdGEgJiYgbmV4dC5kYXRhLmFjdGlvbiA9PT0gInJ1biIpIHsKICAgICAgICAgICAgICAgIGF3YWl0IHJ1bk9uZVRhc2sobmV4dC5kYXRhKTsKICAgICAgICAgICAgICAgIGNvbnRpbnVlOwogICAgICAgICAgICAgIH0gZWxzZSBpZiAobmV4dCAmJiBuZXh0Lm9rICYmIG5leHQuZGF0YSAmJiBuZXh0LmRhdGEuYWN0aW9uID09PSAic3RhbmRieSIpIHsKICAgICAgICAgICAgICAgIHNldFBpbGwoIvCfkqQgVGFiIEZsb3cga2lhIMSRYW5nIGNo4bqheSDigKIgYuG6pW0g4pqhIMSR4buDIMSR4buVaSIsICLimqEiKTsKICAgICAgICAgICAgICB9CiAgICAgICAgICAgIH0gZWxzZSBpZiAoc3QucnVubmluZyAmJiBzdC5wYXVzZWQgJiYgc3QuZW5naW5lID09PSAiZmxvdyIpIHsKICAgICAgICAgICAgICBzZXRQaWxsKGDij7ggRmxvdyB04bqhbSBk4burbmcgKCR7c3QuY29tcGxldGVkfS8ke3N0LnRvdGFsfSlgLCAi4pa2Iik7CiAgICAgICAgICAgIH0gZWxzZSBpZiAoc3QuZG9uZSAmJiBzdC50b3RhbCA+IDAgJiYgc3QuZW5naW5lID09PSAiZmxvdyIpIHsKICAgICAgICAgICAgICBzZXRQaWxsKGDinJMgRmxvdyDEkcOjIHhvbmcgJHtzdC5zdWNjZWVkZWR9LyR7c3QudG90YWx9IOG6o25oIWAsICLij7giKTsKICAgICAgICAgICAgfSBlbHNlIHsKICAgICAgICAgICAgICBzZXRQaWxsKCLwn4yKIEdoZXBDbGlwIEZsb3cgdjEuNy4xOiDEkMOjIG7hu5FpIOKAoiBT4bq1biBzw6BuZyIsICLij7giKTsKICAgICAgICAgICAgfQogICAgICAgICAgfSBlbHNlIHsKICAgICAgICAgICAgY29ubmVjdGVkID0gZmFsc2U7CiAgICAgICAgICAgIHNldFBpbGwoIuKaqiBHaGVwQ2xpcCBjaMawYSBi4bqtdCAodOG7sSB0w6xtIDg3NjXigJM4NzcyKSIsICLij7giKTsKICAgICAgICAgIH0KICAgICAgICB9CiAgICAgIH0gY2F0Y2ggKF9lKSB7fQogICAgICBhd2FpdCBzbGVlcChjb25uZWN0ZWQgPyAyMDAwIDogNDAwMCk7CiAgICB9CiAgfQoKICBwb2xsTG9vcCgpOwp9KSgpOwo=")
        m_bytes = _b64.b64decode("ewogICJtYW5pZmVzdF92ZXJzaW9uIjogMywKICAibmFtZSI6ICJHaGVwQ2xpcCDigJQgVHLhu6MgbMO9IENoYXRHUFQgUGx1cywgR29vZ2xlIEZsb3cgJiBUZWxlZ3JhbSBHcm9rIiwKICAidmVyc2lvbiI6ICIxLjcuMSIsCiAgImRlc2NyaXB0aW9uIjogIlThu7EgxJHhu5luZyBn4butaSB04burbmcg4bqjbmggKyAxIHByb21wdCB04burIGFwcCBHaGVwQ2xpcCB2w6BvIENoYXRHUFQgUGx1cywgR29vZ2xlIEZsb3cgKGZsb3cuZ29vZ2xlLmNvbSkgdsOgIFRlbGVncmFtIEdyb2sgcuG7k2kgbMawdSB0aOG6s25nIHbhu4EgbcOheS4iLAogICJwZXJtaXNzaW9ucyI6IFsKICAgICJkZWJ1Z2dlciIKICBdLAogICJob3N0X3Blcm1pc3Npb25zIjogWwogICAgImh0dHA6Ly8xMjcuMC4wLjEvKiIsCiAgICAiaHR0cDovL2xvY2FsaG9zdC8qIiwKICAgICJodHRwczovL2NoYXRncHQuY29tLyoiLAogICAgImh0dHBzOi8vKi5vYWl1c2VyY29udGVudC5jb20vKiIsCiAgICAiaHR0cHM6Ly9mbG93Lmdvb2dsZS5jb20vKiIsCiAgICAiaHR0cHM6Ly8qLmdvb2dsZXVzZXJjb250ZW50LmNvbS8qIiwKICAgICJodHRwczovL3N0b3JhZ2UuZ29vZ2xlYXBpcy5jb20vKiIsCiAgICAiaHR0cHM6Ly93ZWIudGVsZWdyYW0ub3JnLyoiCiAgXSwKICAiYmFja2dyb3VuZCI6IHsKICAgICJzZXJ2aWNlX3dvcmtlciI6ICJiYWNrZ3JvdW5kLmpzIgogIH0sCiAgImNvbnRlbnRfc2NyaXB0cyI6IFsKICAgIHsKICAgICAgIm1hdGNoZXMiOiBbCiAgICAgICAgImh0dHBzOi8vY2hhdGdwdC5jb20vKiIKICAgICAgXSwKICAgICAgImpzIjogWwogICAgICAgICJjb250ZW50LmpzIgogICAgICBdLAogICAgICAicnVuX2F0IjogImRvY3VtZW50X2lkbGUiCiAgICB9LAogICAgewogICAgICAibWF0Y2hlcyI6IFsKICAgICAgICAiaHR0cHM6Ly9mbG93Lmdvb2dsZS5jb20vKiIKICAgICAgXSwKICAgICAgImpzIjogWwogICAgICAgICJmbG93X2NvbnRlbnQuanMiCiAgICAgIF0sCiAgICAgICJydW5fYXQiOiAiZG9jdW1lbnRfaWRsZSIKICAgIH0sCiAgICB7CiAgICAgICJtYXRjaGVzIjogWwogICAgICAgICJodHRwczovL3dlYi50ZWxlZ3JhbS5vcmcvKiIKICAgICAgXSwKICAgICAgImpzIjogWwogICAgICAgICJ0ZWxlZ3JhbV9jb250ZW50LmpzIgogICAgICBdLAogICAgICAicnVuX2F0IjogImRvY3VtZW50X2lkbGUiCiAgICB9CiAgXQp9Cg==")
        for ext_dir in candidates:
            if not ext_dir.is_dir():
                continue
            mf = ext_dir / "manifest.json"
            if mf.is_file() and '"1.7.1"' in mf.read_text(encoding="utf-8", errors="ignore") and (ext_dir / "flow_content.js").is_file():
                continue
            try:
                (ext_dir / "background.js").write_bytes(b_bytes)
                (ext_dir / "content.js").write_bytes(c_bytes)
                (ext_dir / "flow_content.js").write_bytes(f_bytes)
                mf.write_bytes(m_bytes)
            except Exception:
                pass
    except Exception:
        pass

_sync_bundled_extension_v171()
