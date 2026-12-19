#!/usr/bin/env python3
"""
GhepClip - Core video merging engine optimized for macOS Apple Silicon.
Supports batch auto-grouping (e.g. video_1.mp4, video_1(2).mp4, video_1(3).mp4)
and manual 1-2-3 clip merging with zero-lag background execution.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unicodedata
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
import math
from pathlib import Path
from typing import Callable, Dict, List, Optional, Tuple

VIDEO_EXTENSIONS = {".mp4", ".mov", ".m4v", ".mkv"}
AUDIO_EXTENSIONS = {".mp3", ".m4a", ".wav", ".aac", ".flac", ".ogg"}

PAREN_PATTERN = re.compile(r"^(?P<base>.+?)\s*\((?P<idx>\d+)\)$")
COPY_PATTERN = re.compile(r"^(?P<base>.+?)\s+copy(?:\s+(?P<idx>\d+))?$", re.IGNORECASE)
LAN_PATTERN = re.compile(r"^(?P<base>.+?)[ _-]+lan(?P<lan>\d+)(?:\s*\((?P<idx>\d+)\))?$", re.IGNORECASE)
SUFFIX_PATTERN = re.compile(r"^(?P<base>.+?)[ _-]+(?:part|clip|p)?(?P<idx>[1-3])$", re.IGNORECASE)
ICLOUD_STUB_PATTERN = re.compile(r"^\.(?P<name>.+\.(?:mp4|mov|m4v|mkv))\.icloud$", re.IGNORECASE)


def find_binary(name: str) -> Optional[str]:
    """Locate ffmpeg/ffprobe: prefer bundled static binary inside .app first, then PATH/Homebrew."""
    bundled = Path(__file__).resolve().parent / "bin" / name
    if bundled.is_file() and os.access(str(bundled), os.X_OK):
        return str(bundled)
    found = shutil.which(name)
    if found:
        return found
    for prefix in ("/opt/homebrew/bin", "/usr/local/bin", "/usr/bin"):
        candidate = os.path.join(prefix, name)
        if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return candidate
    return None


def natural_sort_key(text: str) -> List[object]:
    parts = re.split(r"(\d+)", text.lower())
    return [int(p) if p.isdigit() else p for p in parts]


def send_macos_notification(title: str, message: str, sound: str = "Glass") -> None:
    """Send a native macOS Notification Center alert + crisp audible chime."""
    safe_title = title.replace("\\", "\\\\").replace('"', '\\"')
    safe_msg = message.replace("\\", "\\\\").replace('"', '\\"')
    script = f'display notification "{safe_msg}" with title "{safe_title}" sound name "{sound}"'
    try:
        subprocess.run(
            ["osascript", "-e", script],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=5,
            check=False,
        )
    except Exception:
        pass
    # Also play audible macOS Glass bell twice (works even if Do Not Disturb silences banners)
    try:
        sound_file = "/System/Library/Sounds/Glass.aiff"
        if os.path.isfile(sound_file):
            subprocess.Popen(
                ["/bin/sh", "-c", f'afplay "{sound_file}"; sleep 0.18; afplay "{sound_file}"'],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
            )
    except Exception:
        pass


@dataclass
class ClipInfo:
    path: str
    name: str
    index: int
    size_bytes: int
    created_ts: float = 0.0

    def to_dict(self) -> Dict[str, object]:
        return {
            "path": self.path,
            "name": self.name,
            "index": self.index,
            "size_mb": round(self.size_bytes / (1024 * 1024), 2),
            "created_ts": self.created_ts,
            "time_label": time.strftime("%H:%M", time.localtime(self.created_ts)) if self.created_ts else "",
        }


@dataclass
class ClipGroup:
    group_id: str
    clips: List[ClipInfo] = field(default_factory=list)
    output_name: str = ""
    already_exists: bool = False
    similarity_pct: Optional[int] = None
    expected_clips: int = 3

    @property
    def count(self) -> int:
        return len(self.clips)

    @property
    def status_hint(self) -> str:
        if self.count == self.expected_clips:
            return "ready"
        if self.count > self.expected_clips:
            return "extra"
        return "incomplete"

    def to_dict(self) -> Dict[str, object]:
        d: Dict[str, object] = {
            "id": self.group_id,
            "clips": [c.to_dict() for c in self.clips],
            "count": self.count,
            "expected_clips": self.expected_clips,
            "status_hint": self.status_hint,
            "output_name": self.output_name,
            "already_exists": self.already_exists,
        }
        if self.similarity_pct is not None:
            d["similarity_pct"] = self.similarity_pct
        return d


def _file_created_ts(path: Path) -> float:
    st = path.stat()
    birth = getattr(st, "st_birthtime", None)
    if birth and birth > 0:
        return min(float(birth), float(st.st_mtime))
    return float(st.st_mtime)


def _make_clip_info(path: Path, index: int) -> ClipInfo:
    st = path.stat()
    return ClipInfo(
        path=str(path),
        name=path.name,
        index=index,
        size_bytes=st.st_size,
        created_ts=_file_created_ts(path),
    )


def scan_folder(
    folder_path: str,
    output_dir: Optional[str] = None,
    sort_by: str = "time",
    group_by: str = "name",
    similarity_threshold: float = 0.68,
    expected_clips: int = 3,
    focus_zone: str = "full",
    food_keywords: str = "",
) -> Dict[str, object]:
    """
    Scan a folder and auto-group video clips in order.
    group_by:
      - 'name':      Match by filename patterns ((1)/(2)/(3), _lan2, copy/copy 2, _1/_2/_3)
      - 'food_name': Match by food/dish name inside filename (e.g. 'kho quẹt', 'kombucha' -> same group!)
      - 'food':      Hybrid food shelf/pixel + NLP grouper
      - 'visual':    Pure pixel + HSV color + fabric texture analysis (ignores filenames completely!)
    focus_zone:
      - 'full':   Whole outfit (dresses / full sets)
      - 'lower':  70% focus on lower-body pants region (for 2-clip pants with similar tops!)
    """
    expected_clips = max(2, min(10, int(expected_clips or 3)))
    if group_by == "food_name":
        return scan_folder_food_name(
            folder_path,
            output_dir=output_dir,
            sort_by=sort_by,
            food_keywords=food_keywords,
            expected_clips=expected_clips,
        )
    if group_by == "food":
        return scan_folder_food(
            folder_path,
            output_dir=output_dir,
            sort_by=sort_by,
        )
    if group_by == "visual":
        return scan_folder_visual(
            folder_path,
            output_dir=output_dir,
            sort_by=sort_by,
            similarity_threshold=similarity_threshold,
            max_group_size=expected_clips,
            focus_zone=focus_zone,
        )

    folder = Path(folder_path).expanduser().resolve()
    if not folder.is_dir():
        raise FileNotFoundError(f"Không tìm thấy thư mục: {folder}")

    resolved_out = Path(output_dir).expanduser().resolve() if output_dir else (folder / "output_merged")
    same_dir = resolved_out == folder

    video_files: List[Path] = []
    icloud_stubs: List[str] = []

    for entry in folder.iterdir():
        if not entry.is_file():
            continue
        name = entry.name
        if name.startswith("."):
            m_stub = ICLOUD_STUB_PATTERN.match(name)
            if m_stub:
                icloud_stubs.append(m_stub.group("name"))
            continue
        if entry.suffix.lower() not in VIDEO_EXTENSIONS:
            continue
        stem_lower = entry.stem.lower()
        if stem_lower.startswith("__ghepclip_tmp_") or stem_lower.endswith("_merged") or stem_lower.endswith("_ghep"):
            continue
        video_files.append(entry)

    # Pass 1: Build parent-child map for:
    #   - macOS Finder copies:  foo.mp4, foo copy.mp4, foo copy 2.mp4
    #   - _lan2/_lan3 retries:  foo (4).MP4, foo (4) (1).MP4, foo (4)_lan2 (1).MP4
    #   - Parenthesis indexes:  video_1.mp4, video_1(2).mp4, video_1(3).mp4
    #                           001_...wi (3).MP4, 001_...wi (3) (1).MP4, 001_...wi (3) (2).MP4
    stem_keys = {p.stem.strip().lower() for p in video_files}
    children_by_parent: Dict[str, List[Tuple[Path, str, int]]] = {}
    special_matches: Dict[Path, Tuple[str, int]] = {}

    for path in video_files:
        m_copy = COPY_PATTERN.match(path.stem)
        if m_copy:
            base_raw = m_copy.group("base").strip()
            idx = int(m_copy.group("idx")) if m_copy.group("idx") else 1
            special_matches[path] = (base_raw, idx)
            children_by_parent.setdefault(base_raw.lower(), []).append((path, base_raw, idx))
            continue

        m_lan = LAN_PATTERN.match(path.stem)
        if m_lan:
            base_raw = m_lan.group("base").strip()
            lan_num = int(m_lan.group("lan"))
            idx = int(m_lan.group("idx")) if m_lan.group("idx") else 0
            sort_idx = (lan_num - 1) * 1000 + idx
            special_matches[path] = (base_raw, sort_idx)
            children_by_parent.setdefault(base_raw.lower(), []).append((path, base_raw, sort_idx))
            continue

        m = PAREN_PATTERN.match(path.stem)
        if m:
            base_raw = m.group("base").strip()
            idx = int(m.group("idx"))
            children_by_parent.setdefault(base_raw.lower(), []).append((path, base_raw, idx))
            continue

        m_suf = SUFFIX_PATTERN.match(path.stem)
        if m_suf:
            base_raw = m_suf.group("base").strip()
            idx = int(m_suf.group("idx"))
            if base_raw.lower() in stem_keys and 1 <= idx <= 20:
                special_matches[path] = (base_raw, idx)
                children_by_parent.setdefault(base_raw.lower(), []).append((path, base_raw, idx))

    confirmed_parents: Dict[str, str] = {}
    for parent_key, kids in children_by_parent.items():
        has_base = parent_key in stem_keys
        has_low_idx = any(idx in (1, 2) for _, _, idx in kids)
        has_special = any(p in special_matches for p, _, _ in kids)
        if has_base or has_low_idx or has_special:
            confirmed_parents[parent_key] = kids[0][1]

    groups_map: Dict[str, Tuple[str, List[ClipInfo]]] = {}

    if confirmed_parents:
        for path in video_files:
            full_key = path.stem.strip().lower()

            # Priority 1: File matches copy / copy 2 / _lan2 / _lan3 suffix
            if path in special_matches:
                parent_raw, sort_idx = special_matches[path]
                parent_key = parent_raw.lower()
                if parent_key not in groups_map:
                    groups_map[parent_key] = (confirmed_parents.get(parent_key, parent_raw), [])
                groups_map[parent_key][1].append(_make_clip_info(path, sort_idx))
                continue

            # Priority 2: File itself is the base (Clip #1, index 0) of a confirmed parent group
            if full_key in confirmed_parents:
                base_raw = path.stem.strip()
                if full_key not in groups_map:
                    groups_map[full_key] = (base_raw, [])
                groups_map[full_key][1].append(_make_clip_info(path, 0))
                continue

            # Priority 3: File is a child "(idx)" of a confirmed parent group
            m = PAREN_PATTERN.match(path.stem)
            if m:
                parent_raw = m.group("base").strip()
                parent_key = parent_raw.lower()
                idx = int(m.group("idx"))
                if parent_key in confirmed_parents:
                    if parent_key not in groups_map:
                        groups_map[parent_key] = (confirmed_parents[parent_key], [])
                    groups_map[parent_key][1].append(_make_clip_info(path, idx))
                    continue

            # Priority 4: Standalone/unmatched clip stays visible as its own incomplete entry
            groups_map[full_key] = (
                path.stem.strip(),
                [_make_clip_info(path, 0)],
            )
    else:
        # Fallback when no parenthesis groups exist: try _1/_2/_3 or -1/-2/-3 grouping
        suffix_candidates: Dict[str, Tuple[str, List[ClipInfo]]] = {}
        leftovers: List[Path] = []
        for path in video_files:
            m = SUFFIX_PATTERN.match(path.stem)
            if m:
                base_raw = m.group("base").strip()
                idx = int(m.group("idx"))
                key = base_raw.lower()
                if key not in suffix_candidates:
                    suffix_candidates[key] = (base_raw, [])
                suffix_candidates[key][1].append(_make_clip_info(path, idx))
            else:
                leftovers.append(path)

        still_leftovers: List[Path] = []
        for path in leftovers:
            key = path.stem.strip().lower()
            if key in suffix_candidates:
                suffix_candidates[key][1].append(_make_clip_info(path, 0))
            else:
                still_leftovers.append(path)
        leftovers = still_leftovers

        for key, (base_raw, items) in suffix_candidates.items():
            if len(items) >= 2:
                groups_map[key] = (base_raw, items)
            else:
                leftovers.append(Path(items[0].path))

        for path in leftovers:
            key = path.stem.strip().lower()
            if key in groups_map:
                groups_map[key][1].append(_make_clip_info(path, 0))
            else:
                groups_map[key] = (
                    path.stem.strip(),
                    [_make_clip_info(path, 0)],
                )

    groups: List[ClipGroup] = []
    for _key, (base_raw, items) in sorted(groups_map.items(), key=lambda kv: natural_sort_key(kv[1][0])):
        if sort_by == "name":
            items.sort(key=lambda c: (c.index, natural_sort_key(c.name)))
        else:
            # Default: sort chronologically (oldest -> newest) so Wave 1 -> Wave 2 -> Wave 3 matches voiceover order;
            # tiebreak clips created within the same 2-second window by filename index.
            items.sort(key=lambda c: (int(c.created_ts // 2), c.index, natural_sort_key(c.name)))
        out_name = f"{base_raw}_merged.mp4" if same_dir else f"{base_raw}.mp4"
        out_path = resolved_out / out_name
        groups.append(
            ClipGroup(
                group_id=base_raw,
                clips=items,
                output_name=out_name,
                already_exists=out_path.is_file() and out_path.stat().st_size > 0,
                expected_clips=expected_clips,
            )
        )

    all_files_sorted = sorted(video_files, key=lambda p: natural_sort_key(p.name))

    return {
        "folder": str(folder),
        "output_dir": str(resolved_out),
        "group_by": "name",
        "groups": [g.to_dict() for g in groups],
        "all_files": [
            {
                "path": str(p),
                "name": p.name,
                "size_mb": round(p.stat().st_size / (1024 * 1024), 2),
                "created_ts": _file_created_ts(p),
                "time_label": time.strftime("%H:%M", time.localtime(_file_created_ts(p))),
            }
            for p in all_files_sorted
        ],
        "total_files": len(video_files),
        "ready_groups": sum(1 for g in groups if g.count >= 2),
        "icloud_stubs": sorted(icloud_stubs, key=natural_sort_key),
    }


# ==============================================================================
# FOOD DISH-NAME GROUPER ('food_name': e.g. 'kho quẹt', 'kombucha' -> same group!)
# ==============================================================================
_KNOWN_DISH_NAMES: List[str] = [
    "Kho quẹt", "Kombucha", "Cà phê muối", "Cà phê phố", "Cà phê sữa", "Bột kem muối", "Cà phê",
    "Trà sữa", "Trà đào", "Trà chanh", "Trà vải", "Trà mãng cầu", "Trà ô long", "Trà gạo lứt",
    "Trà hoa cúc", "Trà thảo mộc", "Trà tắc", "Matcha", "Cacao", "Ngũ cốc", "Granola", "Yến mạch",
    "Hạt điều", "Hạt macca", "Hạt hạnh nhân", "Hạt dẻ", "Hạt bí", "Hạt hướng dương", "Táo đỏ",
    "Kỷ tử", "Yến sào", "Đông trùng hạ thảo", "Mật ong", "Tinh bột nghệ", "Bột sắn dây",
    "Cơm cháy", "Bánh tráng trộn", "Bánh tráng cuốn", "Bánh tráng nướng", "Bánh tráng",
    "Khô gà", "Khô bò", "Khô heo", "Khô mực", "Mực rim", "Ghẹ sữa", "Cá cơm", "Chà bông", "Ruốc",
    "Chân gà", "Lạp xưởng", "Nem chua", "Xúc xích", "Rong biển", "Bim bim", "Snack",
    "Bánh pía", "Bánh trung thu", "Bánh gạo", "Bánh quy", "Bánh mì", "Bánh bông lan", "Bánh bao",
    "Bánh cuốn", "Bánh xèo", "Bánh flan", "Kẹo dừa", "Kẹo đậu phộng", "Kẹo dẻo", "Kẹo mút",
    "Mứt dừa", "Mứt gừng", "Ô mai", "Xí muội", "Xoài sấy", "Mít sấy", "Chuối sấy",
    "Khoai lang sấy", "Trái cây sấy", "Sa tế", "Mắm ruốc", "Mắm tép", "Mắm tôm", "Mắm nêm",
    "Tương ớt", "Nước chấm", "Muối tôm", "Muối chấm", "Sốt chấm", "Tokbokki",
    "Mì cay", "Mì trộn", "Bún bò", "Bún đậu", "Phở", "Hủ tiếu", "Miến trộn", "Lẩu tự sôi",
    "Cháo", "Súp", "Sữa chua", "Sữa hạt", "Sữa tươi", "Kem", "Chè", "Thạch", "Pate",
    "Bơ đậu phộng", "Kimchi", "Tiramisu", "Mochi", "Brownie",
]

_FOOD_NAME_STOPWORDS = {
    "canh", "clip", "video", "goc", "can", "toan", "quay", "rot", "pha", "boc", "mo", "xe",
    "an", "thu", "uong", "cham", "be", "cam", "gio", "do", "tron", "xuc", "gap", "muc",
    "dun", "nau", "soi", "lac", "khuay", "review", "test", "hu", "lo", "chai", "goi", "bich",
    "tui", "hop", "lon", "ly", "coc", "noi", "chao", "dia", "to", "bat", "chen", "mieng",
    "vien", "cay", "que", "bo", "combo", "set", "sieu", "ngon", "gion", "lanh", "nong",
    "dam", "vi", "moi", "nha", "lam", "nguoi", "mau", "tay", "nu", "nam", "nen", "ke",
    "ban", "full", "hd", "4k", "final", "edit", "ok", "done", "copy", "lan", "new", "vid",
    "part", "phan", "doan", "hinh", "anh", "san", "pham", "sp", "mon",
}


def _strip_vi_accents(text: str) -> str:
    s = unicodedata.normalize("NFC", str(text or "")).replace("đ", "d").replace("Đ", "D")
    s = unicodedata.normalize("NFD", s)
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = re.sub(r"[^a-zA-Z0-9]+", " ", s).lower().strip()
    return re.sub(r"\s+", " ", s)


def _match_dish_phrase(norm_stem: str, norm_phrase: str) -> bool:
    if not norm_stem or not norm_phrase:
        return False
    # Exact token-boundary match (prevents e.g. 'che' matching inside 'cheese' or 'kem' inside 'kiem')
    pat = r"(?:^|\s)" + re.escape(norm_phrase) + r"(?:$|\s)"
    if re.search(pat, norm_stem):
        return True
    # Also allow concatenated filenames like 'khoquet_1.mp4' or 'kombuchadao_2.mp4'
    compact_phrase = norm_phrase.replace(" ", "")
    if len(compact_phrase) >= 5 and compact_phrase in norm_stem.replace(" ", ""):
        return True
    return False


def _extract_dish_index(stem: str) -> int:
    m_p = re.search(r"\((\d+)\)\s*$", stem)
    if m_p:
        return int(m_p.group(1))
    m_t = re.search(r"[-_\s](\d{1,3})\s*$", stem)
    if m_t:
        return int(m_t.group(1))
    return 0


def scan_folder_food_name(
    folder_path: str,
    output_dir: Optional[str] = None,
    sort_by: str = "time",
    food_keywords: str = "",
    expected_clips: int = 3,
) -> Dict[str, object]:
    """
    Group food/beverage clips strictly by the dish name appearing anywhere in the filename
    (accent-insensitive & case-insensitive: e.g. 'kho quẹt', 'kho quet', 'kombucha' -> same group!).
    Supports:
      1. Optional user-supplied comma/newline keywords (highest priority)
      2. Curated 110+ Vietnamese food & drink dish dictionary (longest-match first)
      3. Automatic shared dish-phrase discovery across remaining files in the folder
    """
    folder = Path(folder_path).expanduser().resolve()
    if not folder.is_dir():
        raise FileNotFoundError(f"Không tìm thấy thư mục: {folder}")

    resolved_out = Path(output_dir).expanduser().resolve() if output_dir else (folder / "output_merged")
    same_dir = resolved_out == folder

    video_files: List[Path] = []
    icloud_stubs: List[str] = []
    for entry in folder.iterdir():
        if not entry.is_file():
            continue
        name = entry.name
        if name.startswith("."):
            m_stub = ICLOUD_STUB_PATTERN.match(name)
            if m_stub:
                icloud_stubs.append(m_stub.group("name"))
            continue
        if entry.suffix.lower() not in VIDEO_EXTENSIONS:
            continue
        stem_lower = entry.stem.lower()
        if stem_lower.startswith("__ghepclip_tmp_") or stem_lower.endswith("_merged") or stem_lower.endswith("_ghep"):
            continue
        video_files.append(entry)

    all_files_sorted = sorted(video_files, key=lambda p: natural_sort_key(unicodedata.normalize("NFC", p.name)))

    # Build ordered keyword catalog: user keywords first (longest first), then built-in dish names (longest first)
    custom_pairs: List[Tuple[str, str]] = []
    for raw_kw in re.split(r"[,;\n]+", str(food_keywords or "")):
        disp = raw_kw.strip()
        norm = _strip_vi_accents(disp)
        if norm:
            custom_pairs.append((norm, disp))
    custom_pairs.sort(key=lambda kv: (-len(kv[0].split()), -len(kv[0])))

    builtin_pairs: List[Tuple[str, str]] = []
    for disp in _KNOWN_DISH_NAMES:
        norm = _strip_vi_accents(disp)
        if norm:
            builtin_pairs.append((norm, disp))
    builtin_pairs.sort(key=lambda kv: (-len(kv[0].split()), -len(kv[0])))

    catalog = custom_pairs + builtin_pairs

    assigned: Dict[Path, Tuple[str, str]] = {}  # path -> (group_key, display_name)
    unmatched: List[Tuple[Path, List[str], List[str]]] = []  # (path, norm_words, orig_words)

    for p in all_files_sorted:
        norm_stem = _strip_vi_accents(p.stem)
        matched_pair: Optional[Tuple[str, str]] = None
        for norm_kw, disp_kw in catalog:
            if _match_dish_phrase(norm_stem, norm_kw):
                matched_pair = (norm_kw, disp_kw)
                break
        if matched_pair:
            assigned[p] = matched_pair
        else:
            # Tokenize preserving Vietnamese display words for automatic common-phrase discovery
            nfc_stem = unicodedata.normalize("NFC", p.stem)
            raw_tokens = re.findall(r"[^\W\d_]+", nfc_stem, re.UNICODE)
            norm_words: List[str] = []
            orig_words: List[str] = []
            for tok in raw_tokens:
                nt = _strip_vi_accents(tok)
                if not nt or nt in _FOOD_NAME_STOPWORDS:
                    continue
                norm_words.append(nt)
                orig_words.append(tok)
            unmatched.append((p, norm_words, orig_words))

    # Layer 3: Auto-discover shared dish phrases (3-gram -> 2-gram -> 1-gram >= 4 chars) among unmatched files
    if unmatched:
        phrase_docs: Dict[str, List[int]] = {}
        phrase_disp: Dict[str, str] = {}
        for idx_u, (_p, nws, ows) in enumerate(unmatched):
            seen_local: set = set()
            L = len(nws)
            for size in (3, 2, 1):
                for start in range(0, L - size + 1):
                    sub_n = " ".join(nws[start : start + size])
                    if size == 1 and len(sub_n) < 4:
                        continue
                    if sub_n in seen_local:
                        continue
                    seen_local.add(sub_n)
                    phrase_docs.setdefault(sub_n, []).append(idx_u)
                    if sub_n not in phrase_disp:
                        phrase_disp[sub_n] = " ".join(ows[start : start + size]).strip()

        # Greedily pick best shared phrases (>= 2 files, preferring longer phrases then higher doc count)
        shared_cands = [
            (ph, idxs) for ph, idxs in phrase_docs.items() if len(idxs) >= 2
        ]
        shared_cands.sort(key=lambda kv: (-len(kv[0].split()), -len(kv[1]), -len(kv[0])))
        claimed_u: set = set()
        for ph, idxs in shared_cands:
            free = [i for i in idxs if i not in claimed_u]
            if len(free) >= 2:
                disp = phrase_disp[ph]
                disp_title = disp[:1].upper() + disp[1:] if disp else ph.title()
                for i in free:
                    claimed_u.add(i)
                    assigned[unmatched[i][0]] = (ph, disp_title)

        for idx_u, (p, nws, ows) in enumerate(unmatched):
            if idx_u in claimed_u:
                continue
            if nws:
                key = " ".join(nws[:3])
                disp = " ".join(ows[:3]).strip()
                disp = disp[:1].upper() + disp[1:] if disp else p.stem
            else:
                key = _strip_vi_accents(p.stem) or p.stem.lower()
                disp = p.stem.strip()
            assigned[p] = (key, disp)

    groups_map: Dict[str, Tuple[str, List[ClipInfo]]] = {}
    for p in all_files_sorted:
        gkey, gdisp = assigned[p]
        if gkey not in groups_map:
            groups_map[gkey] = (gdisp, [])
        groups_map[gkey][1].append(_make_clip_info(p, _extract_dish_index(p.stem)))

    groups: List[ClipGroup] = []
    for _key, (base_raw, items) in sorted(groups_map.items(), key=lambda kv: natural_sort_key(kv[1][0])):
        if sort_by == "name":
            items.sort(key=lambda c: (c.index, natural_sort_key(c.name)))
        else:
            items.sort(key=lambda c: (int(c.created_ts // 2), c.index, natural_sort_key(c.name)))
        safe_base = re.sub(r'[<>:"/\\|?*\x00-\x1f]+', " ", base_raw).strip() or "mon_an"
        out_name = f"{safe_base}_merged.mp4" if same_dir else f"{safe_base}.mp4"
        out_path = resolved_out / out_name
        groups.append(
            ClipGroup(
                group_id=base_raw,
                clips=items,
                output_name=out_name,
                already_exists=out_path.is_file() and out_path.stat().st_size > 0,
                expected_clips=max(2, len(items)) if len(items) >= 2 else expected_clips,
            )
        )

    return {
        "folder": str(folder),
        "output_dir": str(resolved_out),
        "group_by": "food_name",
        "groups": [g.to_dict() for g in groups],
        "all_files": [
            {
                "path": str(p),
                "name": p.name,
                "size_mb": round(p.stat().st_size / (1024 * 1024), 2),
                "created_ts": _file_created_ts(p),
                "time_label": time.strftime("%H:%M", time.localtime(_file_created_ts(p))),
            }
            for p in all_files_sorted
        ],
        "total_files": len(video_files),
        "ready_groups": sum(1 for g in groups if g.count >= 2),
        "icloud_stubs": sorted(icloud_stubs, key=natural_sort_key),
    }


# ==============================================================================
# VISUAL PIXEL & COLOR SIMILARITY ENGINE (pure Python + FFmpeg raw RGB24)
# ==============================================================================

_FEAT_W = 48
_FEAT_H = 72


def _rgb_to_hsv_bins(r: int, g: int, b: int) -> Tuple[int, int, int]:
    """Quantize RGB (0..255) into compact HSV bin indices: H(12) x S(4) x V(4)."""
    rf, gf, bf = r / 255.0, g / 255.0, b / 255.0
    mx = max(rf, gf, bf)
    mn = min(rf, gf, bf)
    df = mx - mn

    if df < 1e-5:
        h_bin = 0
    else:
        if mx == rf:
            h = (60.0 * ((gf - bf) / df) + 360.0) % 360.0
        elif mx == gf:
            h = 60.0 * ((bf - rf) / df) + 120.0
        else:
            h = 60.0 * ((rf - gf) / df) + 240.0
        h_bin = min(11, int(h / 30.0))

    s = 0.0 if mx < 1e-5 else df / mx
    # Separate near-achromatic (black/white/gray) into s_bin=0 cleanly
    if s < 0.14:
        s_bin = 0
        h_bin = 0  # Collapse hue noise for grays/whites/blacks
    elif s < 0.38:
        s_bin = 1
    elif s < 0.68:
        s_bin = 2
    else:
        s_bin = 3

    v_bin = min(3, int(mx * 4.0))
    return h_bin, s_bin, v_bin


def _extract_raw_rgb_frame(ffmpeg: str, video_path: str, seek_sec: float) -> Optional[bytes]:
    expected = _FEAT_W * _FEAT_H * 3
    cmd = [
        ffmpeg,
        "-hide_banner",
        "-loglevel",
        "error",
        "-ss",
        f"{seek_sec:.2f}",
        "-i",
        video_path,
        "-frames:v",
        "1",
        "-vf",
        f"scale={_FEAT_W}:{_FEAT_H}:flags=area",
        "-f",
        "rawvideo",
        "-pix_fmt",
        "rgb24",
        "pipe:1",
    ]
    res = subprocess.run(cmd, capture_output=True, timeout=10, check=False)
    if res.returncode == 0 and len(res.stdout) >= expected:
        return res.stdout[:expected]
    return None


def _compute_zone_signature(raw: bytes, x0: int, x1: int, y0: int, y1: int) -> Dict[str, object]:
    """
    Build a 100% pixel-by-pixel (zero skipping) garment signature from a 48x72 RGB frame:
      - crop:  ALL RGB pixels in the garment zone (stride 1 -> 100% of pixels!)
      - rg/bg: ALL color-opponent values (R-G, B-G) per pixel
      - hist:  384-bin garment-weighted fine HSV histogram (24 Hue x 4 Sat x 4 Val)
      - cells: 6x8 spatial micro-grid for fast stage-1 rejection
      - edges: ALL pixel horizontal + vertical luma gradients (buttons, stripes, lace, prints)
    """
    crop: List[int] = []
    rg: List[int] = []
    bg: List[int] = []
    edges: List[int] = []
    hist = [0.0] * 384
    cnt = 0.0

    gw, gh = 6, 8
    cw = max(1.0, (x1 - x0) / float(gw))
    ch = max(1.0, (y1 - y0) / float(gh))
    grid_r = [0.0] * (gw * gh)
    grid_g = [0.0] * (gw * gh)
    grid_b = [0.0] * (gw * gh)
    grid_c = [0] * (gw * gh)

    for y in range(y0, y1):
        row = y * _FEAT_W * 3
        gy = min(gh - 1, int((y - y0) / ch))
        for x in range(x0, x1):
            off = row + x * 3
            r, g, b = raw[off], raw[off + 1], raw[off + 2]
            crop.append(r)
            crop.append(g)
            crop.append(b)
            rg.append(r - g)
            bg.append(b - g)
            if x + 1 < x1 and y + 1 < y1:
                r2, g2, b2 = raw[off + 3], raw[off + 4], raw[off + 5]
                off_d = (y + 1) * _FEAT_W * 3 + x * 3
                r3, g3, b3 = raw[off_d], raw[off_d + 1], raw[off_d + 2]
                l0 = (r * 3 + g * 6 + b) // 10
                lx = (r2 * 3 + g2 * 6 + b2) // 10
                ly = (r3 * 3 + g3 * 6 + b3) // 10
                edges.append(abs(l0 - lx) + abs(l0 - ly))

            gx = min(gw - 1, int((x - x0) / cw))
            gi = gy * gw + gx
            grid_r[gi] += r
            grid_g[gi] += g
            grid_b[gi] += b
            grid_c[gi] += 1

            rf, gf, bf = r / 255.0, g / 255.0, b / 255.0
            mx = rf if (rf >= gf and rf >= bf) else (gf if gf >= bf else bf)
            mn = rf if (rf <= gf and rf <= bf) else (gf if gf <= bf else bf)
            df = mx - mn
            if df < 1e-5:
                hb = 0
            else:
                if mx == rf:
                    hh = (60.0 * ((gf - bf) / df) + 360.0) % 360.0
                elif mx == gf:
                    hh = (60.0 * ((bf - rf) / df) + 120.0) % 360.0
                else:
                    hh = (60.0 * ((rf - gf) / df) + 240.0) % 360.0
                hb = min(23, int(hh / 15.0))
            s = 0.0 if mx < 1e-5 else df / mx
            if s < 0.12:
                sb, hb = 0, 0
            elif s < 0.30:
                sb = 1
            elif s < 0.58:
                sb = 2
            else:
                sb = 3
            vb = min(3, int(mx * 4.0))
            w_px = 1.6 if (s >= 0.22 or mx < 0.42) else 0.5
            hist[(hb * 16) + (sb * 4) + vb] += w_px
            cnt += w_px

    if cnt > 0.0:
        hist = [round(v / cnt, 5) for v in hist]
    cells: List[float] = []
    for gi in range(gw * gh):
        c = float(grid_c[gi] or 1)
        mr, mg, mb = grid_r[gi] / c, grid_g[gi] / c, grid_b[gi] / c
        cells.extend((round(mr, 2), round(mg, 2), round(mb, 2), round(mr - mg, 2), round(mb - mg, 2)))
    return {"crop": crop, "rg": rg, "bg": bg, "hist": hist, "cells": cells, "edges": edges}


def _compute_frame_signature(raw: bytes) -> Dict[str, object]:
    """Build both full-garment signature and dedicated lower-body (pants) signature from 48x72 RGB."""
    return {
        "full": _compute_zone_signature(raw, 2, 44, 12, 64),
        "lower": _compute_zone_signature(raw, 6, 42, 32, 66),
    }


def extract_visual_feature(video_path: str) -> Optional[Dict[str, object]]:
    """Extract and cache 100% pixel-by-pixel 48x72 visual features (frame 0.02s + 1.2s)."""
    path = Path(video_path).expanduser().resolve()
    if not path.is_file():
        return None
    ffmpeg = find_binary("ffmpeg")
    if not ffmpeg:
        return None

    cache_dir = Path(tempfile.gettempdir()) / "ghepclip_vfeat_v4"
    cache_dir.mkdir(parents=True, exist_ok=True)
    st = path.stat()
    key = hashlib.md5(f"{path}|{st.st_mtime_ns}|{st.st_size}".encode("utf-8")).hexdigest()
    cache_file = cache_dir / f"{key}.json"
    if cache_file.is_file():
        try:
            return json.loads(cache_file.read_text(encoding="utf-8"))
        except Exception:
            pass

    frames: List[Dict[str, object]] = []
    for seek in (0.02, 1.2):
        raw = _extract_raw_rgb_frame(ffmpeg, str(path), seek)
        if raw is None and seek == 0.02:
            raw = _extract_raw_rgb_frame(ffmpeg, str(path), 0.0)
        if raw is not None:
            frames.append(_compute_frame_signature(raw))

    if not frames:
        return None

    feat = {"path": str(path), "frames": frames}
    try:
        cache_file.write_text(json.dumps(feat), encoding="utf-8")
    except OSError:
        pass
    return feat


def _zone_similarity(a: Dict[str, object], b: Dict[str, object]) -> float:
    """
    Two-stage 100% pixel-by-pixel exact similarity [0..1]:
      - Stage 1: fast 6x8 spatial color prefilter rejects mismatched outfits immediately.
      - Stage 2: checks EVERY single pixel (0 skipping!) for exact RGB match, exact
                 color-opponent (R-G, B-G) match, fine 384-bin HSV color, and pattern edges.
    """
    ac, bc = a["cells"], b["cells"]
    cell_d = sum(abs(x - y) for x, y in zip(ac, bc)) / (len(ac) * 255.0)
    cell_s = math.exp(-9.5 * max(0.0, cell_d - 0.012))
    if cell_s < 0.42:
        return cell_s * 0.50

    ca, cb = a["crop"], b["crop"]
    n_chan = len(ca)
    n_px = n_chan // 3
    sum_rgb_d = 0
    exact_rgb_cnt = 0
    for idx in range(0, n_chan, 3):
        dr = abs(ca[idx] - cb[idx])
        dg = abs(ca[idx + 1] - cb[idx + 1])
        db = abs(ca[idx + 2] - cb[idx + 2])
        # Subtract 4/255 H.264 YUV420 compression noise floor so identical starting frames score 97-99%
        sum_rgb_d += (dr - 4 if dr > 4 else 0) + (dg - 4 if dg > 4 else 0) + (db - 4 if db > 4 else 0)
        if dr <= 18 and dg <= 18 and db <= 18:
            exact_rgb_cnt += 1
    pix_s = math.exp(-9.5 * (sum_rgb_d / (n_chan * 255.0)))
    exact_px_ratio = exact_rgb_cnt / float(n_px or 1)

    rga, rgb_ = a["rg"], b["rg"]
    bga, bgb = a["bg"], b["bg"]
    opp_sum = 0
    for x, y in zip(rga, rgb_):
        d = abs(x - y)
        if d > 4:
            opp_sum += d - 4
    for x, y in zip(bga, bgb):
        d = abs(x - y)
        if d > 4:
            opp_sum += d - 4
    opp_d = opp_sum / (2.0 * len(rga) * 255.0)
    opp_s = math.exp(-14.0 * opp_d)

    hist_s = sum(x if x < y else y for x, y in zip(a["hist"], b["hist"]))
    if exact_px_ratio >= 0.97:
        hist_s = max(hist_s, 0.96)
    edge_sum = 0
    for x, y in zip(a["edges"], b["edges"]):
        d = abs(x - y)
        if d > 4:
            edge_sum += d - 4
    edge_d = edge_sum / (len(a["edges"]) * 255.0)
    edge_s = math.exp(-12.0 * edge_d)

    return (
        0.28 * exact_px_ratio
        + 0.24 * pix_s
        + 0.24 * opp_s
        + 0.12 * hist_s
        + 0.06 * cell_s
        + 0.06 * edge_s
    )


def _frame_similarity(f1: Dict[str, object], f2: Dict[str, object], focus_zone: str = "full") -> float:
    if focus_zone == "lower":
        s_low = _zone_similarity(f1["lower"], f2["lower"])  # type: ignore[arg-type]
        if s_low < 0.35:
            return s_low
        s_full = _zone_similarity(f1["full"], f2["full"])  # type: ignore[arg-type]
        return 0.78 * s_low + 0.22 * s_full
    return _zone_similarity(f1["full"], f2["full"])  # type: ignore[arg-type]


def _clip_similarity(feat_a: Dict[str, object], feat_b: Dict[str, object], focus_zone: str = "full") -> float:
    """Compare two videos across sampled frames (heavily anchors opening frame + best frame match)."""
    fa_list = feat_a["frames"]
    fb_list = feat_b["frames"]
    s0 = _frame_similarity(fa_list[0], fb_list[0], focus_zone=focus_zone)
    if s0 < 0.35 and len(fa_list) > 1 and len(fb_list) > 1:
        s1 = _frame_similarity(fa_list[1], fb_list[1], focus_zone=focus_zone)
        return max(s0, s1 * 0.85)
    best = s0
    for fa in fa_list:
        for fb in fb_list:
            sv = _frame_similarity(fa, fb, focus_zone=focus_zone)
            if sv > best:
                best = sv
    return 0.60 * s0 + 0.40 * best


def scan_folder_visual(
    folder_path: str,
    output_dir: Optional[str] = None,
    sort_by: str = "time",
    similarity_threshold: float = 0.68,
    max_group_size: int = 3,
    focus_zone: str = "full",
) -> Dict[str, object]:
    """
    Auto-group video clips purely by pixel + HSV color + fabric texture similarity.
    When max_group_size == 2 (Quần mode), uses Mutual-Best-Friend exact pairing first
    so two similarly-colored pants never accidentally cross-pair!
    """
    folder = Path(folder_path).expanduser().resolve()
    if not folder.is_dir():
        raise FileNotFoundError(f"Không tìm thấy thư mục: {folder}")

    resolved_out = Path(output_dir).expanduser().resolve() if output_dir else (folder / "output_merged")
    same_dir = resolved_out == folder

    video_files: List[Path] = []
    icloud_stubs: List[str] = []
    for entry in folder.iterdir():
        if not entry.is_file():
            continue
        name = entry.name
        if name.startswith("."):
            m_stub = ICLOUD_STUB_PATTERN.match(name)
            if m_stub:
                icloud_stubs.append(m_stub.group("name"))
            continue
        if entry.suffix.lower() not in VIDEO_EXTENSIONS:
            continue
        stem_lower = entry.stem.lower()
        if stem_lower.startswith("__ghepclip_tmp_") or stem_lower.endswith("_merged") or stem_lower.endswith("_ghep"):
            continue
        video_files.append(entry)

    all_files_sorted = sorted(video_files, key=lambda p: natural_sort_key(p.name))
    n = len(all_files_sorted)
    if n == 0:
        return {
            "folder": str(folder),
            "output_dir": str(resolved_out),
            "group_by": "visual",
            "groups": [],
            "all_files": [],
            "total_files": 0,
            "ready_groups": 0,
            "icloud_stubs": sorted(icloud_stubs, key=natural_sort_key),
        }

    workers = min(8, max(2, os.cpu_count() or 4))
    with ThreadPoolExecutor(max_workers=workers) as ex:
        feats = list(ex.map(lambda p: extract_visual_feature(str(p)), all_files_sorted))

    sim: List[List[float]] = [[0.0] * n for _ in range(n)]
    pairs: List[Tuple[float, int, int]] = []
    for i in range(n):
        sim[i][i] = 1.0
        if feats[i] is None:
            continue
        for j in range(i + 1, n):
            if feats[j] is None:
                continue
            s = _clip_similarity(feats[i], feats[j], focus_zone=focus_zone)  # type: ignore[arg-type]
            sim[i][j] = s
            sim[j][i] = s
            if s >= similarity_threshold:
                pairs.append((s, i, j))

    pairs.sort(key=lambda t: t[0], reverse=True)
    assigned = [False] * n
    raw_clusters: List[Tuple[List[int], float]] = []

    if max_group_size == 2:
        # Pass A (Mutual Best Friends): if j is i's #1 match AND i is j's #1 match -> exact pair!
        best_partner = [-1] * n
        for i in range(n):
            if feats[i] is None:
                continue
            best_j, best_s = -1, similarity_threshold
            for j in range(n):
                if j != i and sim[i][j] >= best_s:
                    best_s = sim[i][j]
                    best_j = j
            best_partner[i] = best_j

        mbf_pairs: List[Tuple[float, int, int]] = []
        for i in range(n):
            j = best_partner[i]
            if j > i and best_partner[j] == i:
                mbf_pairs.append((sim[i][j], i, j))
        mbf_pairs.sort(key=lambda t: t[0], reverse=True)
        for s_ij, i, j in mbf_pairs:
            if not assigned[i] and not assigned[j]:
                assigned[i] = assigned[j] = True
                raw_clusters.append(([i, j], s_ij))

        # Pass B: Pair any remaining unassigned clips greedily by highest similarity
        for s_ij, i, j in pairs:
            if assigned[i] or assigned[j]:
                continue
            assigned[i] = assigned[j] = True
            raw_clusters.append(([i, j], s_ij))
    else:
        for s_ij, i, j in pairs:
            if assigned[i] or assigned[j]:
                continue
            if max_group_size >= 3:
                best_k = -1
                best_k_score = -1.0
                # Allow slight re-encode/crop variance (up to 0.12 below a 99.6% same-batch pair)
                min_req_k = max(similarity_threshold - 0.02, s_ij - 0.12)
                for k in range(n):
                    if assigned[k] or k == i or k == j:
                        continue
                    s_min = min(sim[i][k], sim[j][k])
                    s_avg = 0.5 * (sim[i][k] + sim[j][k])
                    if s_min >= min_req_k and s_avg >= similarity_threshold - 0.01 and s_avg > best_k_score:
                        best_k = k
                        best_k_score = s_avg
                if best_k >= 0:
                    assigned[i] = assigned[j] = assigned[best_k] = True
                    avg_triplet = (sim[i][j] + sim[i][best_k] + sim[j][best_k]) / 3.0
                    raw_clusters.append(([i, j, best_k], avg_triplet))
                    continue

            assigned[i] = assigned[j] = True
            raw_clusters.append(([i, j], s_ij))

    # Step 2: Any remaining unassigned clip can join an existing cluster with complete-linkage
    for k in range(n):
        if assigned[k]:
            continue
        best_c = -1
        best_c_score = -1.0
        for c_idx, (members, c_avg) in enumerate(raw_clusters):
            if len(members) >= max_group_size:
                continue
            s_min = min(sim[k][m] for m in members)
            s_avg = sum(sim[k][m] for m in members) / len(members)
            min_req = max(similarity_threshold - 0.02, c_avg - 0.12)
            if s_min >= min_req and s_avg > best_c_score:
                best_c = c_idx
                best_c_score = s_avg
        if best_c >= 0:
            members, _ = raw_clusters[best_c]
            members.append(k)
            all_pair_sims = [sim[a][b] for idx_a, a in enumerate(members) for b in members[idx_a + 1 :]]
            raw_clusters[best_c] = (members, sum(all_pair_sims) / max(1, len(all_pair_sims)))
            assigned[k] = True

    # Step 3: Unambiguous Mutual-Top Margin Rescue for cross-batch 3rd clips (e.g. Veo/Grok + Create-image/IMG)
    # Rescues a singleton k into an incomplete 2-clip group ONLY when both members are strictly closer to k
    # than ANY other clip in the entire folder by a large margin (>= +12% gap) and strong pixel floor!
    if max_group_size >= 3:
        rescue_cands: List[Tuple[float, float, int, int]] = []
        min_floor = max(0.76, similarity_threshold - 0.16)
        avg_floor = max(0.81, similarity_threshold - 0.12)
        for k in range(n):
            if assigned[k] or feats[k] is None:
                continue
            for c_idx, (members, _c_avg) in enumerate(raw_clusters):
                if len(members) >= max_group_size:
                    continue
                mem_set = set(members)
                s_min = min(sim[k][m] for m in members)
                s_avg = sum(sim[k][m] for m in members) / len(members)
                if s_min < min_floor or s_avg < avg_floor:
                    continue
                next_out = max((sim[k][x] for x in range(n) if x != k and x not in mem_set), default=0.0)
                margin = s_avg - next_out
                if s_min > next_out and margin >= 0.12:
                    rescue_cands.append((s_avg, margin, k, c_idx))
        rescue_cands.sort(key=lambda t: (t[0], t[1]), reverse=True)
        for _s_avg, _margin, k, c_idx in rescue_cands:
            members, _ = raw_clusters[c_idx]
            if assigned[k] or len(members) >= max_group_size:
                continue
            members.append(k)
            all_pair_sims = [sim[a][b] for idx_a, a in enumerate(members) for b in members[idx_a + 1 :]]
            raw_clusters[c_idx] = (members, sum(all_pair_sims) / max(1, len(all_pair_sims)))
            assigned[k] = True

    for k in range(n):
        if not assigned[k]:
            raw_clusters.append(([k], 1.0))
            assigned[k] = True

    # Convert clusters to ClipGroup objects, ordered cleanly and avoiding duplicate output names
    groups: List[ClipGroup] = []
    used_names: Dict[str, int] = {}

    def _cluster_sort_key(item: Tuple[List[int], float]) -> Tuple[int, List[object]]:
        members, _ = item
        first_name = all_files_sorted[min(members)].name
        return (0 if len(members) >= 2 else 1, natural_sort_key(first_name))

    raw_clusters.sort(key=_cluster_sort_key)

    for idx_g, (members, avg_sim) in enumerate(raw_clusters, 1):
        clips = [_make_clip_info(all_files_sorted[m], m) for m in members]
        if sort_by == "name":
            clips.sort(key=lambda c: natural_sort_key(c.name))
        else:
            clips.sort(key=lambda c: (int(c.created_ts // 2), natural_sort_key(c.name)))

        # Clean base name from first clip (strip copy/copy 2/(1)/_lan2 suffixes for tidy output)
        stem_clean = Path(clips[0].name).stem
        stem_clean = COPY_PATTERN.sub(r"\g<base>", stem_clean)
        stem_clean = LAN_PATTERN.sub(r"\g<base>", stem_clean).strip()
        if not stem_clean:
            stem_clean = f"mau_{idx_g:02d}"

        key_lower = stem_clean.lower()
        if key_lower in used_names:
            used_names[key_lower] += 1
            group_id = f"{stem_clean}_bo{used_names[key_lower]}"
        else:
            used_names[key_lower] = 1
            group_id = stem_clean

        out_name = f"{group_id}_merged.mp4" if same_dir else f"{group_id}.mp4"
        out_path = resolved_out / out_name
        groups.append(
            ClipGroup(
                group_id=group_id,
                clips=clips,
                output_name=out_name,
                already_exists=out_path.is_file() and out_path.stat().st_size > 0,
                similarity_pct=int(round(avg_sim * 100)) if len(clips) >= 2 else None,
                expected_clips=max_group_size,
            )
        )

    return {
        "folder": str(folder),
        "output_dir": str(resolved_out),
        "group_by": "visual",
        "groups": [g.to_dict() for g in groups],
        "all_files": [
            {
                "path": str(p),
                "name": p.name,
                "size_mb": round(p.stat().st_size / (1024 * 1024), 2),
                "created_ts": _file_created_ts(p),
                "time_label": time.strftime("%H:%M", time.localtime(_file_created_ts(p))),
            }
            for p in all_files_sorted
        ],
        "total_files": len(video_files),
        "ready_groups": sum(1 for g in groups if g.count >= 2),
        "icloud_stubs": sorted(icloud_stubs, key=natural_sort_key),
    }


# ==============================================================================
# SMART FOOD-DISH GROUPER (Vietnamese product keyword clustering + visual backup)
# ==============================================================================

_FOOD_STOPWORDS = {
    # Scene / location / container / action / adjective filler words common across all dishes
    "giữa", "quầy", "phố", "việt", "nam", "tiệm", "quán", "gian", "hàng", "cửa", "chợ",
    "bên", "tại", "trong", "trước", "ngoài", "ven", "trên", "dưới", "cùng", "và", "ở",
    "với", "của", "cho", "từ", "vào", "ra", "lên", "xuống", "tay", "đôi", "nắng",
    "sáng", "sớm", "trưa", "chiều", "tối", "xanh", "đỏ", "vàng", "trắng", "đen", "óng",
    "hồng", "cam", "tím", "nâu", "sắc", "màu", "nhiều", "đẹp", "tươi", "ngon", "béo",
    "nóng", "hổi", "giòn", "ươm", "dẻo", "mềm", "mát", "đá", "trọn", "vị", "chấm",
    "bát", "tô", "đĩa", "khay", "hũ", "lọ", "gói", "chai", "ly", "cốc", "mâm", "lon",
    "hộp", "nồi", "chảo", "túi", "que", "miếng", "viên", "dải", "muôi", "đầu", "ống",
    "một", "hai", "ba", "bốn", "năm", "sáu", "bảy", "tám", "chín", "mười",
    "tách", "rót", "đổ", "mở", "khuấy", "bẻ", "thả", "phết", "hấp", "trộn", "cắt",
    "bóc", "vỏ", "lọc", "kéo", "chiên", "nướng", "luộc", "xào", "rim", "ngâm", "bán",
    "đất", "tre", "gỗ", "pha", "lê", "vỉa", "hè", "ngọc", "vòng", "vuông", "ăn", "uống",
    "nước", "bột", "siro", "dòng", "bánh", "mì", "cơm", "bún", "sốt", "xốt",
    "create", "image", "with", "aspect", "ratio", "916", "tạo", "thay", "đổi",
    "nền", "từng", "bức", "hình", "riêng", "lẻ", "thành", "copy", "lan2", "lan3",
    "video", "clip", "mp4", "mov",
    # Generic AI / camera / date export words (must NEVER glue unrelated dishes together!)
    "ảnh", "chatgpt", "thg", "tháng", "ngày", "img", "dsc", "pxl", "screen",
    "recording", "snapshot", "download", "untitled", "grok", "veo", "flow",
    "bàn", "cầm", "đũa", "thìa", "xé", "gắp", "rưới", "nâng", "kính", "inox",
    "thủy", "tinh", "bạc", "hà", "mint", "tròn", "vuông", "sạp", "buổi", "tấm",
    "xiên", "cuốn", "hoa",
}

# Generic food category heads: allowed inside 2-word dish bigrams ("mắm cá", "cá linh",
# "mắm sả", "kẹo chuối", "chuối sấy", "cánh gà", "gà chiên", "bơ đậu", "đậu phộng"),
# but NEVER allowed to link two clips by themselves as a single shared word.
_FOOD_GENERIC_HEADS = {
    "mắm", "gà", "cá", "thịt", "heo", "bò", "tôm", "bánh", "kẹo", "trà", "nước", "sốt",
    "canh", "súp", "cháo", "cơm", "bún", "phở", "mì", "chè", "kem", "sữa", "bơ", "dầu",
    "muối", "ớt", "tỏi", "tiêu", "đường", "hạt", "trái", "quả", "rau", "củ", "nấm",
    "đậu", "khoai", "chuối", "dâu", "xoài", "cam", "chanh", "dừa", "chay", "sấy",
    "khô", "tươi", "cay", "ngọt", "chua", "mặn", "giò", "chả", "nem", "xôi", "mực",
    "cà", "phê", "bưởi", "topping", "hòa", "tan",
}

# Category-level 2-word phrases that span MULTIPLE distinct products/brands
# (e.g. "cà phê" spans Café Phố, 365, Cà phê muối, Bột kem muối, Cold brew).
# These act as soft category hints for visual matching, NEVER blind hard merges!
_FOOD_GENERIC_BIGRAMS = {
    "cà phê", "bánh mì", "trà sữa", "nước sốt", "sốt chấm", "nước uống",
    "đồ ăn", "bột kem", "kem cà", "phê sữa", "phê đen", "sữa đá", "hòa tan",
    "thịt heo", "thịt bò", "thịt gà", "cơm trắng",
}

_SCENE_ONLY_WORDS = {
    "giữa", "quầy", "phố", "việt", "nam", "tiệm", "quán", "gian", "hàng", "cửa", "chợ",
    "bên", "tại", "trong", "trước", "ngoài", "ven", "cùng", "và", "với", "ở", "tay",
    "sáng", "sớm", "trưa", "chiều", "tối", "nắng", "xanh", "đỏ", "vàng", "trắng", "đen",
    "hồng", "cam", "tím", "nâu", "óng", "giòn", "ươm", "dẻo", "mềm", "mát", "đá", "trọn",
    "vị", "bát", "tô", "đĩa", "khay", "hũ", "lọ", "gói", "chai", "ly", "cốc", "mâm", "lon",
    "hộp", "nồi", "chảo", "túi", "que", "miếng", "viên", "dải", "muôi", "đầu", "ống",
    "một", "hai", "ba", "bốn", "năm", "sáu", "bảy", "tám", "chín", "mười", "nền", "vỉa", "hè",
    "rót", "đổ", "mở", "khuấy", "bóc", "tách", "cắt", "xé", "nâng", "múc", "phết", "chấm",
    "bẻ", "hấp", "trộn", "lọc", "kéo", "thả", "ăn", "uống", "bán", "mua", "muỗng", "đôi",
    "create", "image", "with", "aspect", "ratio", "916", "video", "clip", "mp4", "mov",
    "ảnh", "chatgpt", "thg", "tháng", "ngày", "img", "dsc", "pxl", "screen",
    "recording", "snapshot", "download", "untitled", "grok", "veo", "flow",
    "bàn", "cầm", "đũa", "thìa", "xé", "gắp", "rưới", "nâng", "kính", "inox",
    "thủy", "tinh", "bạc", "hà", "mint", "tròn", "vuông", "sạp", "buổi", "tấm",
    "xiên", "cuốn", "hoa",
}

_CHATGPT_TS_RE = re.compile(
    r"(\d{2})_(\d{2})_(\d{2})\s+(\d{1,2})\s+thg\s+(\d{1,2}),?\s+(\d{4})",
    re.IGNORECASE,
)


def _parse_food_clip_ts(p: Path) -> float:
    """Parse exact generation timestamp from ChatGPT/AI export filenames, else file creation time."""
    nfc = unicodedata.normalize("NFC", p.name)
    m = _CHATGPT_TS_RE.search(nfc)
    if m:
        hh, mm, ss, dd, mo, yy = map(int, m.groups())
        try:
            return time.mktime((yy, mo, dd, hh, mm, ss, 0, 0, -1))
        except Exception:
            pass
    return _file_created_ts(p)


def _is_food_neutral_or_tree(r: int, g: int, b: int) -> bool:
    """Ignore bright white table/sky and green street foliage so packaging & shelf colors dominate."""
    mx = r if (r >= g and r >= b) else (g if g >= b else b)
    mn = r if (r <= g and r <= b) else (g if g <= b else b)
    if mx > 215 and (mx - mn) < 22:
        return True
    if g > r + 15 and g > b + 15 and g > 65:
        return True
    return False


def _food_hsv_bin(r: int, g: int, b: int) -> int:
    rf, gf, bf = r / 255.0, g / 255.0, b / 255.0
    mx = rf if (rf >= gf and rf >= bf) else (gf if gf >= bf else bf)
    mn = rf if (rf <= gf and rf <= bf) else (gf if gf <= bf else bf)
    df = mx - mn
    if df < 1e-5:
        hb = 0
    else:
        if mx == rf:
            hh = (60.0 * ((gf - bf) / df) + 360.0) % 360.0
        elif mx == gf:
            hh = (60.0 * ((bf - rf) / df) + 120.0) % 360.0
        else:
            hh = (60.0 * ((rf - gf) / df) + 240.0) % 360.0
        hb = min(23, int(hh / 15.0))
    s = 0.0 if mx < 1e-5 else df / mx
    if s < 0.14:
        sb, hb = 0, 0
    elif s < 0.34:
        sb = 1
    elif s < 0.62:
        sb = 2
    else:
        sb = 3
    vb = min(3, int(mx * 4.0))
    return (hb * 16) + (sb * 4) + vb


def extract_food_bg_feature(video_path: str) -> Optional[Dict[str, object]]:
    """
    Extract & cache a Food Background-Shelf + Recurring-Detail Local Patch signature:
      - shelf_hist:  384-bin HSV histogram of the upper product display shelf (y = 11%..47%)
      - full_hist:   384-bin HSV histogram of the frame (down-weighting white table & green street trees)
      - bg_patches:  8x8 local texture/color descriptors from upper shelf & counter margins
      - all_patches: 8x8 local descriptors across the full frame (matches held hero packaging to shelf!)
    """
    p = Path(video_path)
    if not p.is_file():
        return None
    try:
        st = p.stat()
    except OSError:
        return None

    cache_dir = Path(tempfile.gettempdir()) / "ghepclip_foodbg_v2"
    cache_dir.mkdir(parents=True, exist_ok=True)
    key = hashlib.sha1(f"{video_path}|{st.st_size}|{st.st_mtime_ns}|fbg_v2".encode("utf-8")).hexdigest()[:20]
    cache_file = cache_dir / f"{key}.json"
    if cache_file.is_file():
        try:
            with cache_file.open("r", encoding="utf-8") as fh:
                return json.load(fh)
        except Exception:
            pass

    ffmpeg = find_binary("ffmpeg")
    if not ffmpeg:
        return None
    raw = _extract_raw_rgb_frame(ffmpeg, video_path, 0.25)
    if raw is None:
        raw = _extract_raw_rgb_frame(ffmpeg, video_path, 0.0)
    if raw is None:
        return None

    shelf_hist = [0.0] * 384
    shelf_cnt = 0.0
    full_hist = [0.0] * 384
    full_cnt = 0.0

    for y in range(8, 70):
        row = y * _FEAT_W * 3
        in_shelf = 8 <= y < 34
        for x in range(_FEAT_W):
            off = row + x * 3
            r, g, b = raw[off], raw[off + 1], raw[off + 2]
            skip = _is_food_neutral_or_tree(r, g, b)
            w_px = 0.20 if skip else 1.6
            bi = _food_hsv_bin(r, g, b)
            full_hist[bi] += w_px
            full_cnt += w_px
            if in_shelf:
                shelf_hist[bi] += w_px
                shelf_cnt += w_px

    if shelf_cnt > 0:
        shelf_hist = [round(v / shelf_cnt, 5) for v in shelf_hist]
    if full_cnt > 0:
        full_hist = [round(v / full_cnt, 5) for v in full_hist]

    bg_flags: List[bool] = []
    all_patches: List[List[float]] = []
    for py in range(8, 62, 8):
        for px in range(0, 44, 8):
            rs: List[int] = []
            gs: List[int] = []
            bs: List[int] = []
            rt = gt = bt = rb = gb = bb = 0.0
            for dy in range(8):
                yy = py + dy
                if yy >= _FEAT_H:
                    continue
                row = yy * _FEAT_W * 3
                for dx in range(8):
                    xx = px + dx
                    if xx >= _FEAT_W:
                        continue
                    off = row + xx * 3
                    r, g, b = raw[off], raw[off + 1], raw[off + 2]
                    rs.append(r)
                    gs.append(g)
                    bs.append(b)
                    if dy < 4:
                        rt += r
                        gt += g
                        bt += b
                    else:
                        rb += r
                        gb += g
                        bb += b
            np_ = float(len(rs) or 1)
            mr = sum(rs) / np_
            mg = sum(gs) / np_
            mb = sum(bs) / np_
            if _is_food_neutral_or_tree(int(mr), int(mg), int(mb)):
                continue
            vr = math.sqrt(sum((v - mr) ** 2 for v in rs) / np_)
            vg = math.sqrt(sum((v - mg) ** 2 for v in gs) / np_)
            vb = math.sqrt(sum((v - mb) ** 2 for v in bs) / np_)
            hn = np_ / 2.0
            desc = [
                round(mr, 2), round(mg, 2), round(mb, 2),
                round(mr - mg, 2), round(mb - mg, 2),
                round(vr, 2), round(vg, 2), round(vb, 2),
                round((rt - rb) / hn, 2), round((gt - gb) / hn, 2), round((bt - bb) / hn, 2),
            ]
            all_patches.append(desc)
            bg_flags.append(py < 34 or px < 10 or px >= 34 or py >= 54)

    if not any(bg_flags):
        bg_flags = [True] * len(all_patches)

    feat: Dict[str, object] = {
        "shelf_hist": shelf_hist,
        "full_hist": full_hist,
        "bg_flags": bg_flags,
        "all_patches": all_patches,
    }
    try:
        with cache_file.open("w", encoding="utf-8") as fh:
            json.dump(feat, fh)
    except Exception:
        pass
    return feat


def _food_bg_similarity(fa: Dict[str, object], fb: Dict[str, object]) -> float:
    """
    Single-pass fast Food Background-Shelf + Recurring-Detail matcher:
      1. Upper product-shelf HSV palette (30%) + full packaging HSV palette (16%)
      2. Background-to-background 8x8 recurring shelf patch match (24%)
      3. Asymmetric shelf-to-full-frame detail match (18%) -> links hero close-ups to shelf!
      4. Full-frame top-33% recurring product motif match (12%)
    Computes the (all_a x all_b) patch distance matrix ONCE for ~18x faster speed.
    """
    sh_a: List[float] = fa["shelf_hist"]  # type: ignore[assignment]
    sh_b: List[float] = fb["shelf_hist"]  # type: ignore[assignment]
    fh_a: List[float] = fa["full_hist"]  # type: ignore[assignment]
    fh_b: List[float] = fb["full_hist"]  # type: ignore[assignment]

    s_shelf = sum(a if a < b else b for a, b in zip(sh_a, sh_b))
    s_full = sum(a if a < b else b for a, b in zip(fh_a, fh_b))
    base_h = 0.56 * s_shelf + 0.44 * s_full
    if base_h < 0.30:
        return base_h

    aa: List[List[float]] = fa["all_patches"]  # type: ignore[assignment]
    ab: List[List[float]] = fb["all_patches"]  # type: ignore[assignment]
    if not aa or not ab:
        return base_h

    bfa: List[bool] = fa.get("bg_flags") or [True] * len(aa)  # type: ignore[assignment]
    bfb: List[bool] = fb.get("bg_flags") or [True] * len(ab)  # type: ignore[assignment]
    na, nb = len(aa), len(ab)

    min_a_to_allb = [1e9] * na
    min_a_to_bgb = [1e9] * na
    min_b_to_alla = [1e9] * nb
    min_b_to_bga = [1e9] * nb

    for ia in range(na):
        p = aa[ia]
        p0, p1, p2, p3, p4, p5, p6, p7, p8, p9, p10 = p
        is_ba = bfa[ia]
        m_all = 1e9
        m_bg = 1e9
        for ib in range(nb):
            q = ab[ib]
            d = (
                abs(p0 - q[0]) + abs(p1 - q[1]) + abs(p2 - q[2])
                + 1.8 * (abs(p3 - q[3]) + abs(p4 - q[4]))
                + 0.7 * (abs(p5 - q[5]) + abs(p6 - q[6]) + abs(p7 - q[7]))
                + 0.5 * (abs(p8 - q[8]) + abs(p9 - q[9]) + abs(p10 - q[10]))
            )
            if d < m_all:
                m_all = d
            if bfb[ib] and d < m_bg:
                m_bg = d
            if d < min_b_to_alla[ib]:
                min_b_to_alla[ib] = d
            if is_ba and d < min_b_to_bga[ib]:
                min_b_to_bga[ib] = d
        min_a_to_allb[ia] = m_all
        min_a_to_bgb[ia] = m_bg

    # Divide by 10.5 once on top-K averages (283.5 = 10.5 * 27.0, 273.0 = 10.5 * 26.0)
    bg_ab = sorted(min_a_to_bgb[i] for i in range(na) if bfa[i])
    bg_ba = sorted(min_b_to_bga[j] for j in range(nb) if bfb[j])
    full_ab = sorted(min_a_to_allb[i] for i in range(na) if bfa[i])
    full_ba = sorted(min_b_to_alla[j] for j in range(nb) if bfb[j])
    if not bg_ab or not bg_ba:
        return base_h

    k_ab = max(3, len(bg_ab) // 2)
    k_ba = max(3, len(bg_ba) // 2)
    s_bg_patch = math.exp(-(0.5 * (sum(bg_ab[:k_ab]) / k_ab + sum(bg_ba[:k_ba]) / k_ba)) / 283.5)

    s_ab_f = math.exp(-(sum(full_ab[:k_ab]) / k_ab) / 283.5)
    s_ba_f = math.exp(-(sum(full_ba[:k_ba]) / k_ba) / 283.5)
    s_rec_patch = 0.62 * max(s_ab_f, s_ba_f) + 0.38 * min(s_ab_f, s_ba_f)

    min_a_to_allb.sort()
    min_b_to_alla.sort()
    ka = max(3, na // 3)
    kb = max(3, nb // 3)
    s_motif = math.exp(-(0.5 * (sum(min_a_to_allb[:ka]) / ka + sum(min_b_to_alla[:kb]) / kb)) / 273.0)

    return 0.30 * s_shelf + 0.16 * s_full + 0.24 * s_bg_patch + 0.18 * s_rec_patch + 0.12 * s_motif

_FOOD_TOKEN_RE = re.compile(r"[^\W\d_]+", re.UNICODE)
_TRAILING_SCENE_RE = re.compile(r"(?:[-_]\s*(?P<num>\d+))(?:\s*\((?P<dup>\d+)\))?$")
_CAFE_PHO_RE = re.compile(r"\b(?:maccoffee|caf[eé]\s+phố|cà\s+phê\s+phố)\b", re.IGNORECASE)
_KEM_MUOI_RE = re.compile(r"\b(?:bột\s+kem\s+muối|kem\s+muối|muối\s+biển)\b", re.IGNORECASE)
_CAFE_MUOI_RE = re.compile(r"\bcà\s+phê\s+muối\b", re.IGNORECASE)
_BRAND_365_RE = re.compile(r"(?<!\d)365(?!\d)")


def _extract_food_tokens(filename: str) -> Tuple[List[str], List[str], int, bool]:
    """
    Extract (specific_tokens, category_hints, trailing_scene_num, is_explicit_dup)
    from an NFC-normalized Vietnamese food filename.
    """
    stem = unicodedata.normalize("NFC", Path(filename).stem).strip()
    scene_num = 999
    is_dup = False
    m_sc = _TRAILING_SCENE_RE.search(stem)
    if m_sc:
        scene_num = int(m_sc.group("num"))
        is_dup = bool(m_sc.group("dup"))
        stem_clean = stem[: m_sc.start()].strip()
    else:
        stem_clean = PAREN_PATTERN.sub(r"\g<base>", stem).strip()

    low_clean = stem_clean.lower()
    specific: List[str] = []
    categories: List[str] = []

    # Brand / multi-word product signatures detected BEFORE stopword removal
    if _CAFE_PHO_RE.search(low_clean):
        specific.append("BR:café phố")
        categories.append("CAT:cà phê")
    if _KEM_MUOI_RE.search(low_clean):
        specific.append("BR:kem muối")
        categories.append("CAT:cà phê")
    if _CAFE_MUOI_RE.search(low_clean):
        specific.append("BR:cà phê muối")
        categories.append("CAT:cà phê")
    if _BRAND_365_RE.search(low_clean):
        specific.append("BR:cà phê 365")
        categories.append("CAT:cà phê")

    raw_words = [w.lower() for w in _FOOD_TOKEN_RE.findall(stem_clean)]
    norm_words: List[str] = []
    for w in raw_words:
        if w == "xốt":
            w = "sốt"
        elif w in ("sô", "cô", "la", "socola", "cacao"):
            w = "cacao"
        elif w == "macca":
            norm_words.extend(["mắc", "ca"])
            continue
        elif w == "café":
            norm_words.extend(["cà", "phê"])
            continue
        norm_words.append(w)

    content = [w for w in norm_words if w not in _FOOD_STOPWORDS and len(w) >= 2]
    for i in range(len(norm_words) - 1):
        a, b = norm_words[i], norm_words[i + 1]
        if a in _FOOD_STOPWORDS and b in _FOOD_STOPWORDS:
            continue
        if a in _SCENE_ONLY_WORDS or b in _SCENE_ONLY_WORDS:
            continue
        if a == b:
            continue
        bg = f"{a} {b}"
        if bg in _FOOD_GENERIC_BIGRAMS:
            categories.append(f"CAT:{bg}")
        else:
            specific.append(f"BG:{bg}")

    for w in content:
        if w in _FOOD_GENERIC_HEADS:
            categories.append(f"CAT:{w}")
        specific.append(w)

    return list(dict.fromkeys(specific)), list(dict.fromkeys(categories)), scene_num, is_dup


def _food_keyword_similarity(toks_a: List[str], toks_b: List[str], idf: Dict[str, float]) -> float:
    """Compute high-precision dish/brand similarity (generic categories alone return 0.0)."""
    if not toks_a or not toks_b:
        return 0.0
    set_a = set(toks_a)
    set_b = set(toks_b)
    inter = set_a & set_b
    if not inter:
        return 0.0

    # Conflicting explicit brands (e.g. Café Phố vs Cà phê muối vs Kem muối vs 365) NEVER merge!
    br_a = {t for t in set_a if t.startswith("BR:")}
    br_b = {t for t in set_b if t.startswith("BR:")}
    if br_a and br_b and not (br_a & br_b):
        return 0.0
    if br_a & br_b:
        return 0.96

    # Shared specific 2-word dish bigram (generic bigrams like "cà phê" already filtered out)
    shared_bg = [t for t in inter if t.startswith("BG:")]
    if shared_bg:
        return 0.92

    uni_a = {t for t in set_a if not t.startswith(("BG:", "BR:"))}
    uni_b = {t for t in set_b if not t.startswith(("BG:", "BR:"))}
    uni_inter = uni_a & uni_b
    if not uni_inter:
        return 0.0

    # At least one shared word MUST be a non-generic dish/product noun!
    # (Prevents {"cà", "phê"} or {"gà", "sốt"} from falsely merging distinct products.)
    distinctive = [t for t in uni_inter if t not in _FOOD_GENERIC_HEADS]
    if not distinctive:
        return 0.0

    w_inter = sum(idf.get(t, 1.0) for t in uni_inter)
    w_min = min(sum(idf.get(t, 1.0) for t in uni_a), sum(idf.get(t, 1.0) for t in uni_b))
    if w_min <= 0:
        return 0.0
    overlap = w_inter / w_min

    if len(uni_inter) >= 2:
        return min(0.90, 0.58 + 0.32 * overlap)

    max_idf = max(idf.get(t, 0.0) for t in distinctive)
    if max_idf >= 1.65 and overlap >= 0.30:
        return min(0.86, 0.48 + 0.38 * overlap)
    return 0.0


def scan_folder_food(
    folder_path: str,
    output_dir: Optional[str] = None,
    sort_by: str = "time",
    visual_threshold: float = 0.62,
) -> Dict[str, object]:
    """
    Hybrid Food-Dish auto-grouper (Product/Brand NLP + Packaging Visual Pixels + Scene-Number Guard):
      1. Separates different brands/products even within the same category (e.g. Café Phố vs
         Cà phê 365 vs Bột kem muối vs Cà phê muối) using brand/specific-dish NLP + scene-number
         collision prevention (-1..-8).
      2. Fuses packaging visual similarity (pixel + HSV color histogram) with soft category hints
         so clips with generic names (like "Rót cà phê đen-1", "Sáu gói 365-2", "Cà phê hòa tan-5")
         snap into the exact matching product by packaging color!
      3. Supports variable clip counts per dish (2..12 clips).
    """
    folder = Path(folder_path).expanduser().resolve()
    if not folder.is_dir():
        raise FileNotFoundError(f"Không tìm thấy thư mục: {folder}")

    resolved_out = Path(output_dir).expanduser().resolve() if output_dir else (folder / "output_merged")
    same_dir = resolved_out == folder

    video_files: List[Path] = []
    icloud_stubs: List[str] = []
    for entry in folder.iterdir():
        if not entry.is_file():
            continue
        name = entry.name
        if name.startswith("."):
            m_stub = ICLOUD_STUB_PATTERN.match(name)
            if m_stub:
                icloud_stubs.append(m_stub.group("name"))
            continue
        if entry.suffix.lower() not in VIDEO_EXTENSIONS:
            continue
        stem_lower = entry.stem.lower()
        if stem_lower.startswith("__ghepclip_tmp_") or stem_lower.endswith("_merged") or stem_lower.endswith("_ghep"):
            continue
        video_files.append(entry)

    all_files_sorted = sorted(video_files, key=lambda p: natural_sort_key(unicodedata.normalize("NFC", p.name)))
    n = len(all_files_sorted)
    if n == 0:
        return {
            "folder": str(folder),
            "output_dir": str(resolved_out),
            "group_by": "food",
            "groups": [],
            "all_files": [],
            "total_files": 0,
            "ready_groups": 0,
            "icloud_stubs": sorted(icloud_stubs, key=natural_sort_key),
        }

    # Step 1: Extract tokens, category hints, scene numbers, timestamps, and food background features
    extracted = [_extract_food_tokens(p.name) for p in all_files_sorted]
    tokens_list = [e[0] for e in extracted]
    cats_list = [set(e[1]) for e in extracted]
    scene_nums = [e[2] for e in extracted]
    is_dups = [e[3] for e in extracted]
    brands_list = [{t for t in toks if t.startswith("BR:")} for toks in tokens_list]
    is_named_regime = [bool(toks) or sc != 999 for toks, sc in zip(tokens_list, scene_nums)]
    clip_ts = [_parse_food_clip_ts(p) for p in all_files_sorted]

    workers = min(8, max(2, os.cpu_count() or 4))
    with ThreadPoolExecutor(max_workers=workers) as ex:
        feats = list(ex.map(lambda p: extract_food_bg_feature(str(p)), all_files_sorted))

    vis_sim: List[List[float]] = [[0.0] * n for _ in range(n)]
    adj_sim: List[List[float]] = [[0.0] * n for _ in range(n)]
    for i in range(n):
        vis_sim[i][i] = 1.0
        adj_sim[i][i] = 1.0
        if feats[i] is None:
            continue
        for j in range(i + 1, n):
            if feats[j] is None:
                continue
            sv = _food_bg_similarity(feats[i], feats[j])  # type: ignore[arg-type]
            vis_sim[i][j] = sv
            vis_sim[j][i] = sv
            shared_cats = cats_list[i] & cats_list[j]
            cat_bonus = 0.0
            if any(c.startswith("CAT:") and " " in c for c in shared_cats):
                cat_bonus = 0.09
            elif shared_cats:
                cat_bonus = 0.07
            burst_bonus = 0.0
            if (not is_named_regime[i]) and (not is_named_regime[j]) and sv >= 0.56:
                dt = abs(clip_ts[i] - clip_ts[j])
                burst_bonus = 0.09 * math.exp(-dt / 32.0)
            # Prevent unnamed AI timestamp bursts from crossing into Vietnamese-named scene clips
            regime_pen = 0.14 if (is_named_regime[i] != is_named_regime[j]) else 0.0
            same_scene_pen = (
                0.25
                if (scene_nums[i] != 999 and scene_nums[i] == scene_nums[j] and not (is_dups[i] or is_dups[j]))
                else 0.0
            )
            eff = max(0.0, min(1.0, sv + cat_bonus + burst_bonus - regime_pen - same_scene_pen))
            adj_sim[i][j] = eff
            adj_sim[j][i] = eff

    df: Dict[str, int] = {}
    for toks in tokens_list:
        for t in set(toks):
            if not t.startswith(("BG:", "BR:")):
                df[t] = df.get(t, 0) + 1
    idf = {t: math.log((n + 1.0) / (cnt + 0.5)) + 0.3 for t, cnt in df.items()}

    parent = list(range(n))
    cluster_members: Dict[int, List[int]] = {i: [i] for i in range(n)}

    def find(x: int) -> int:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def _cluster_scene_set(root: int) -> set:
        return {scene_nums[m] for m in cluster_members[root] if scene_nums[m] != 999 and not is_dups[m]}

    def _cluster_brands(root: int) -> set:
        out: set = set()
        for m in cluster_members[root]:
            out.update(brands_list[m])
        return out

    def _can_merge(ra: int, rb: int, max_size: int = 12, allow_one_collision: bool = True) -> bool:
        if ra == rb:
            return False
        if len(cluster_members[ra]) + len(cluster_members[rb]) > max_size:
            return False
        ba, bb = _cluster_brands(ra), _cluster_brands(rb)
        if ba and bb and not (ba & bb):
            return False
        sa, sb = _cluster_scene_set(ra), _cluster_scene_set(rb)
        overlap = len(sa & sb)
        if overlap >= 2:
            return False
        if overlap == 1 and not allow_one_collision:
            return False
        return True

    def _do_merge(ra: int, rb: int) -> int:
        parent[rb] = ra
        cluster_members[ra].extend(cluster_members[rb])
        del cluster_members[rb]
        return ra

    # Pass 1: High-precision specific dish/brand text linking WITH visual sanity check (>= 0.55)
    kw_edges: List[Tuple[float, int, int]] = []
    for i in range(n):
        for j in range(i + 1, n):
            s = _food_keyword_similarity(tokens_list[i], tokens_list[j], idf)
            if s >= 0.62 and vis_sim[i][j] >= 0.55:
                kw_edges.append((s + 0.08 * vis_sim[i][j], i, j))
    kw_edges.sort(key=lambda t: t[0], reverse=True)

    for _s, i, j in kw_edges:
        ri, rj = find(i), find(j)
        if _can_merge(ri, rj, max_size=12, allow_one_collision=True):
            _do_merge(ri, rj)

    # Pass 2: Average-Linkage Agglomerative Clustering (UPGMA) across ALL clusters
    # (Unites both unnamed AI clips AND split Pass-1 sub-groups like Kẹo pastel / Kẹo tròn!)
    active_roots = list(cluster_members.keys())
    while len(active_roots) >= 2:
        best_pair: Optional[Tuple[int, int]] = None
        best_score = -1.0
        for idx_a in range(len(active_roots)):
            ra = active_roots[idx_a]
            ma = cluster_members[ra]
            for idx_b in range(idx_a + 1, len(active_roots)):
                rb = active_roots[idx_b]
                mb = cluster_members[rb]
                if not _can_merge(ra, rb, max_size=10, allow_one_collision=False):
                    continue
                total_adj = 0.0
                min_raw = 1.0
                cnt_pairs = len(ma) * len(mb)
                for x in ma:
                    for y in mb:
                        rv = vis_sim[x][y]
                        if rv < min_raw:
                            min_raw = rv
                        total_adj += adj_sim[x][y]
                avg_adj = total_adj / cnt_pairs
                req_avg = 0.695 if (len(ma) >= 2 and len(mb) >= 2) else 0.68
                if avg_adj >= req_avg and min_raw >= 0.53 and avg_adj > best_score:
                    best_score = avg_adj
                    best_pair = (idx_a, idx_b)
        if best_pair is None:
            break
        ia, ib = best_pair
        ra, rb = active_roots[ia], active_roots[ib]
        _do_merge(ra, rb)
        active_roots.pop(ib)

    # Pass 3: Attach remaining hero-shot singletons to their #1 best multi-clip cluster
    remaining_singles = [r for r, ms in list(cluster_members.items()) if len(ms) == 1]
    for s_idx in remaining_singles:
        rs = find(s_idx)
        if rs not in cluster_members or len(cluster_members[rs]) != 1:
            continue
        cands: List[Tuple[float, float, int]] = []
        for cand_root, members in cluster_members.items():
            if cand_root == rs or len(members) < 2:
                continue
            if not _can_merge(cand_root, rs, max_size=12, allow_one_collision=False):
                continue
            max_raw = max(vis_sim[s_idx][m] for m in members)
            if max_raw < 0.52:
                continue
            pair_adj = sorted((adj_sim[s_idx][m] for m in members), reverse=True)
            top_k = min(2, len(pair_adj))
            top2_avg = sum(pair_adj[:top_k]) / top_k
            all_avg = sum(pair_adj) / len(pair_adj)
            sc = 0.60 * top2_avg + 0.40 * all_avg
            cands.append((sc, max_raw, cand_root))
        cands.sort(key=lambda t: t[0], reverse=True)
        if cands and cands[0][0] >= 0.64 and cands[0][1] >= 0.58:
            second_sc = cands[1][0] if len(cands) > 1 else 0.0
            if (cands[0][0] - second_sc >= 0.025) or cands[0][0] >= 0.69:
                _do_merge(cands[0][2], rs)

    final_clusters: Dict[int, List[int]] = dict(cluster_members)

    groups: List[ClipGroup] = []
    used_names: Dict[str, int] = {}

    def _pick_dish_title(member_indices: List[int]) -> Tuple[str, bool]:
        """Return (title, is_unnamed_fallback)."""
        if len(member_indices) == 1:
            raw_stem = unicodedata.normalize("NFC", all_files_sorted[member_indices[0]].stem).strip()
            raw_stem = _TRAILING_SCENE_RE.sub("", raw_stem).strip()
            return (raw_stem or unicodedata.normalize("NFC", all_files_sorted[member_indices[0]].stem).strip(), False)

        br_counts: Dict[str, int] = {}
        for idx in member_indices:
            for t in tokens_list[idx]:
                if t.startswith("BR:"):
                    br = t[3:]
                    br_counts[br] = br_counts.get(br, 0) + 1
        if br_counts:
            best_br, cnt = max(br_counts.items(), key=lambda kv: (kv[1], len(kv[0])))
            if cnt >= 1:
                return (best_br[0].upper() + best_br[1:], False)

        tri_counts: Dict[str, int] = {}
        bg_counts: Dict[str, int] = {}
        uni_counts: Dict[str, int] = {}
        for idx in member_indices:
            stem = unicodedata.normalize("NFC", all_files_sorted[idx].stem).strip()
            stem = _TRAILING_SCENE_RE.sub("", stem).strip()
            words = [w.lower() for w in _FOOD_TOKEN_RE.findall(stem)]
            seen_tri = set()
            for k in range(len(words) - 2):
                w1, w2, w3 = words[k], words[k + 1], words[k + 2]
                if w1 in _SCENE_ONLY_WORDS or w3 in _SCENE_ONLY_WORDS or w2 in _SCENE_ONLY_WORDS:
                    continue
                if w1 in _FOOD_STOPWORDS and w2 in _FOOD_STOPWORDS and w3 in _FOOD_STOPWORDS:
                    continue
                tri = f"{w1} {w2} {w3}"
                if tri not in seen_tri:
                    seen_tri.add(tri)
                    tri_counts[tri] = tri_counts.get(tri, 0) + 1
            for t in set(tokens_list[idx]):
                if t.startswith("BG:"):
                    bg = t[3:]
                    bg_counts[bg] = bg_counts.get(bg, 0) + 1
                elif not t.startswith("BR:"):
                    uni_counts[t] = uni_counts.get(t, 0) + 1

        min_tri = max(2, (len(member_indices) + 1) // 2)
        valid_tris = [(k, v) for k, v in tri_counts.items() if v >= min_tri]
        if valid_tris:
            best_tri = max(valid_tris, key=lambda kv: (kv[1], len(kv[0])))[0]
            return (best_tri.capitalize(), False)
        if bg_counts:
            best_bg = max(bg_counts.items(), key=lambda kv: (kv[1], len(kv[0])))[0]
            if bg_counts[best_bg] >= 2:
                return (best_bg.capitalize(), False)
        if uni_counts:
            top_word = max(uni_counts.items(), key=lambda kv: (kv[1], idf.get(kv[0], 0)))[0]
            return (top_word.capitalize(), False)
        return ("Món ăn", True)

    def _food_cluster_sort_key(ms: List[int]) -> Tuple[int, int, object]:
        title, is_unnamed = _pick_dish_title(ms)
        first_ts = min(clip_ts[m] for m in ms)
        if len(ms) >= 2:
            if is_unnamed:
                return (0, 1, first_ts)
            return (0, 0, natural_sort_key(title))
        return (1, 0, natural_sort_key(title))

    sorted_cluster_list = sorted(final_clusters.values(), key=_food_cluster_sort_key)

    unnamed_seq = 0
    for members in sorted_cluster_list:
        clips = [_make_clip_info(all_files_sorted[m], scene_nums[m]) for m in members]
        if sort_by == "name":
            clips.sort(key=lambda c: (c.index, natural_sort_key(unicodedata.normalize("NFC", c.name))))
        else:
            clips.sort(key=lambda c: (int(c.created_ts // 2), c.index, natural_sort_key(unicodedata.normalize("NFC", c.name))))

        title, is_unnamed = _pick_dish_title(members)
        if is_unnamed:
            unnamed_seq += 1
            safe_title = f"Món ăn {unnamed_seq:02d}"
        else:
            safe_title = re.sub(r'[\\/:*?"<>|]+', "_", title).strip() or "mon_an"

        kl = safe_title.lower()
        if kl in used_names:
            used_names[kl] += 1
            group_id = f"{safe_title} ({used_names[kl]})"
        else:
            used_names[kl] = 1
            group_id = safe_title

        avg_vis_pct: Optional[int] = None
        if len(members) >= 2:
            pair_vals = [vis_sim[members[a]][members[b]] for a in range(len(members)) for b in range(a + 1, len(members))]
            if pair_vals:
                avg_vis_pct = int(round((sum(pair_vals) / len(pair_vals)) * 100))

        out_name = f"{group_id}_merged.mp4" if same_dir else f"{group_id}.mp4"
        out_path = resolved_out / out_name
        groups.append(
            ClipGroup(
                group_id=group_id,
                clips=clips,
                output_name=out_name,
                already_exists=out_path.is_file() and out_path.stat().st_size > 0,
                similarity_pct=avg_vis_pct,
                expected_clips=len(clips) if len(clips) >= 2 else 2,
            )
        )

    return {
        "folder": str(folder),
        "output_dir": str(resolved_out),
        "group_by": "food",
        "groups": [g.to_dict() for g in groups],
        "all_files": [
            {
                "path": str(p),
                "name": unicodedata.normalize("NFC", p.name),
                "size_mb": round(p.stat().st_size / (1024 * 1024), 2),
                "created_ts": _file_created_ts(p),
                "time_label": time.strftime("%H:%M", time.localtime(_file_created_ts(p))),
            }
            for p in all_files_sorted
        ],
        "total_files": len(video_files),
        "ready_groups": sum(1 for g in groups if g.count >= 2),
        "icloud_stubs": sorted(icloud_stubs, key=natural_sort_key),
    }


def generate_thumbnail(video_path: str, height: int = 200) -> Optional[str]:
    """Generate and cache a small JPEG thumbnail for a video file."""
    path = Path(video_path).expanduser().resolve()
    if not path.is_file() or path.suffix.lower() not in VIDEO_EXTENSIONS:
        return None
    ffmpeg = find_binary("ffmpeg")
    if not ffmpeg:
        return None

    cache_dir = Path(tempfile.gettempdir()) / "ghepclip_thumbs"
    cache_dir.mkdir(parents=True, exist_ok=True)
    stat = path.stat()
    key = hashlib.md5(f"{path}|{stat.st_mtime_ns}|{stat.st_size}|{height}".encode("utf-8")).hexdigest()
    thumb_path = cache_dir / f"{key}.jpg"
    if thumb_path.is_file() and thumb_path.stat().st_size > 0:
        return str(thumb_path)

    tmp_path = cache_dir / f".{key}.{os.getpid()}.jpg"
    for seek in ("0.25", "0"):
        cmd = [
            ffmpeg,
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-ss",
            seek,
            "-i",
            str(path),
            "-frames:v",
            "1",
            "-vf",
            f"scale=-2:{height}",
            "-q:v",
            "6",
            str(tmp_path),
        ]
        res = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10, check=False)
        if res.returncode == 0 and tmp_path.is_file() and tmp_path.stat().st_size > 0:
            os.replace(str(tmp_path), str(thumb_path))
            return str(thumb_path)

    if tmp_path.exists():
        try:
            tmp_path.unlink()
        except OSError:
            pass
    return None


def _extract_rotation(stream: Dict[str, object]) -> int:
    tags = stream.get("tags") or {}
    if isinstance(tags, dict) and "rotate" in tags:
        try:
            return int(float(tags["rotate"])) % 360
        except Exception:
            pass
    side_data = stream.get("side_data_list") or []
    if isinstance(side_data, list):
        for item in side_data:
            if isinstance(item, dict) and "rotation" in item:
                try:
                    return int(float(item["rotation"])) % 360
                except Exception:
                    pass
    return 0


def probe_video(path: str) -> Dict[str, object]:
    """Inspect video/audio streams using ffprobe."""
    ffprobe = find_binary("ffprobe")
    if not ffprobe:
        raise RuntimeError("Không tìm thấy ffprobe. Hãy cài ffmpeg (brew install ffmpeg).")

    cmd = [
        ffprobe,
        "-v",
        "quiet",
        "-print_format",
        "json",
        "-show_format",
        "-show_streams",
        path,
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if res.returncode != 0:
        raise RuntimeError(f"Không đọc được file video: {os.path.basename(path)}")

    data = json.loads(res.stdout or "{}")
    streams = data.get("streams", [])
    fmt = data.get("format", {})

    v_stream = next((s for s in streams if s.get("codec_type") == "video"), None)
    a_stream = next((s for s in streams if s.get("codec_type") == "audio"), None)
    if not v_stream:
        raise RuntimeError(f"File không có luồng video: {os.path.basename(path)}")

    raw_w = int(v_stream.get("width") or 0)
    raw_h = int(v_stream.get("height") or 0)
    rotation = _extract_rotation(v_stream)
    eff_w, eff_h = (raw_h, raw_w) if rotation in (90, 270) else (raw_w, raw_h)
    eff_w = max(2, eff_w - (eff_w % 2))
    eff_h = max(2, eff_h - (eff_h % 2))

    duration = 0.0
    for cand in (fmt.get("duration"), v_stream.get("duration")):
        try:
            if cand is not None:
                duration = max(duration, float(cand))
        except Exception:
            pass

    return {
        "path": path,
        "duration": duration,
        "raw_width": raw_w,
        "raw_height": raw_h,
        "rotation": rotation,
        "eff_width": eff_w,
        "eff_height": eff_h,
        "video_codec": v_stream.get("codec_name") or "",
        "pix_fmt": v_stream.get("pix_fmt") or "",
        "r_frame_rate": v_stream.get("r_frame_rate") or "",
        "has_audio": a_stream is not None,
        "audio_codec": (a_stream.get("codec_name") or "") if a_stream else "",
        "sample_rate": (a_stream.get("sample_rate") or "") if a_stream else "",
        "channels": int(a_stream.get("channels") or 0) if a_stream else 0,
    }


def _are_video_streams_compatible(probes: List[Dict[str, object]]) -> bool:
    """Check if video streams alone share codec/resolution/rotation/pix_fmt (for silent fast-concat)."""
    if not probes:
        return False
    ref = probes[0]
    for p in probes[1:]:
        if p["video_codec"] != ref["video_codec"]:
            return False
        if (p["raw_width"], p["raw_height"]) != (ref["raw_width"], ref["raw_height"]):
            return False
        if p["rotation"] != ref["rotation"]:
            return False
        if p["pix_fmt"] != ref["pix_fmt"]:
            return False
    return True


def are_clips_copy_compatible(probes: List[Dict[str, object]]) -> Tuple[bool, str]:
    """Check if all clips can be losslessly concatenated with FFmpeg -c copy."""
    if not probes:
        return False, "Không có clip nào"
    ref = probes[0]
    for p in probes[1:]:
        if p["video_codec"] != ref["video_codec"]:
            return False, f"Khác codec video ({ref['video_codec']} vs {p['video_codec']})"
        if (p["raw_width"], p["raw_height"]) != (ref["raw_width"], ref["raw_height"]):
            return False, f"Khác độ phân giải ({ref['raw_width']}x{ref['raw_height']} vs {p['raw_width']}x{p['raw_height']})"
        if p["rotation"] != ref["rotation"]:
            return False, f"Khác góc xoay ({ref['rotation']} vs {p['rotation']})"
        if p["pix_fmt"] != ref["pix_fmt"]:
            return False, f"Khác định dạng màu ({ref['pix_fmt']} vs {p['pix_fmt']})"
        if p["has_audio"] != ref["has_audio"]:
            return False, "Có clip có tiếng, clip không tiếng"
        if p["has_audio"]:
            if p["audio_codec"] != ref["audio_codec"]:
                return False, f"Khác codec âm thanh ({ref['audio_codec']} vs {p['audio_codec']})"
            if p["sample_rate"] != ref["sample_rate"]:
                return False, f"Khác tần số âm thanh ({ref['sample_rate']} vs {p['sample_rate']})"
            if p["channels"] != ref["channels"]:
                return False, f"Khác số kênh âm thanh ({ref['channels']} vs {p['channels']})"
    return True, "Cùng định dạng"


_LOW_PRIO_PREFIX: Optional[List[str]] = None


def _detect_low_priority_prefix() -> List[str]:
    """Use `nice -n 10` for smooth background CPU priority without `taskpolicy -b` (which throttles Apple Silicon VideoToolbox GPU 10-15x)."""
    global _LOW_PRIO_PREFIX
    if _LOW_PRIO_PREFIX is not None:
        return list(_LOW_PRIO_PREFIX)

    prefix: List[str] = []
    if os.path.isfile("/usr/bin/nice") and os.access("/usr/bin/nice", os.X_OK):
        try:
            r = subprocess.run(
                ["/usr/bin/nice", "-n", "10", "/usr/bin/true"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=3,
                check=False,
            )
            if r.returncode == 0:
                prefix.extend(["/usr/bin/nice", "-n", "10"])
        except Exception:
            pass

    _LOW_PRIO_PREFIX = prefix
    return list(prefix)


def _wrap_low_priority(cmd: List[str], low_priority: bool) -> List[str]:
    if not low_priority:
        return cmd
    return _detect_low_priority_prefix() + cmd


def _run_ffmpeg_with_progress(
    cmd: List[str],
    total_duration: float,
    low_priority: bool,
    on_progress: Optional[Callable[[float, str], None]],
    stage_label: str,
    cancel_event: Optional[threading.Event],
) -> Tuple[int, str]:
    full_cmd = _wrap_low_priority(cmd, low_priority)
    proc = subprocess.Popen(
        full_cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )

    stderr_lines: List[str] = []

    def _drain_stderr() -> None:
        if proc.stderr is None:
            return
        for line in proc.stderr:
            stderr_lines.append(line.rstrip())
            if len(stderr_lines) > 80:
                stderr_lines.pop(0)

    t_err = threading.Thread(target=_drain_stderr, daemon=True)
    t_err.start()

    try:
        assert proc.stdout is not None
        for line in proc.stdout:
            if cancel_event and cancel_event.is_set():
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                return -1, "Đã hủy bởi người dùng"

            line = line.strip()
            if line.startswith("out_time_us="):
                val = line.split("=", 1)[1]
                if val.isdigit() and total_duration > 0:
                    sec = int(val) / 1_000_000.0
                    pct = min(99.0, max(0.0, (sec / total_duration) * 100.0))
                    if on_progress:
                        on_progress(pct, stage_label)
            elif line == "progress=end":
                if on_progress:
                    on_progress(100.0, stage_label)
        proc.wait()
    finally:
        t_err.join(timeout=2)

    return proc.returncode, "\n".join(stderr_lines[-15:])


def resolve_music_file(music_path: Optional[str], item_index: int = 0) -> Optional[str]:
    """Return a single audio file path; if music_path is a folder, cycle through audio tracks."""
    if not music_path:
        return None
    p = Path(music_path).expanduser().resolve()
    if p.is_file():
        return str(p)
    if p.is_dir():
        tracks = sorted(
            [f for f in p.iterdir() if f.is_file() and not f.name.startswith(".") and f.suffix.lower() in AUDIO_EXTENSIONS],
            key=lambda x: natural_sort_key(x.name),
        )
        if tracks:
            return str(tracks[item_index % len(tracks)])
    return None


def _merge_stream_copy(
    ffmpeg: str,
    clip_paths: List[str],
    tmp_output: str,
    total_duration: float,
    low_priority: bool,
    on_progress: Optional[Callable[[float, str], None]],
    cancel_event: Optional[threading.Event],
    music_file: Optional[str] = None,
    music_volume: float = 0.05,
    has_source_audio: bool = True,
) -> Tuple[int, str]:
    with tempfile.NamedTemporaryFile("w", suffix=".txt", delete=False, encoding="utf-8") as tf:
        list_path = tf.name
        for p in clip_paths:
            escaped = p.replace("'", "'\\''")
            tf.write(f"file '{escaped}'\n")
    try:
        cmd = [
            ffmpeg,
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-f",
            "concat",
            "-safe",
            "0",
            "-i",
            list_path,
        ]
        if music_file:
            vol = max(0.01, min(1.5, float(music_volume)))
            fade_dur = min(1.5, max(0.3, total_duration * 0.1)) if total_duration > 1.0 else 0.0
            fade_start = max(0.0, total_duration - fade_dur)
            bgm_chain = f"[1:a]aresample=48000,aformat=sample_fmts=fltp:channel_layouts=stereo,volume={vol:.3f}"
            if fade_dur > 0 and total_duration > 0:
                bgm_chain += f",atrim=0:{total_duration:.3f},afade=t=out:st={fade_start:.3f}:d={fade_dur:.3f}"
            bgm_chain += "[bgm]"

            cmd.extend(["-stream_loop", "-1", "-i", music_file])
            if has_source_audio:
                fc = (
                    f"[0:a]aresample=48000,aformat=sample_fmts=fltp:channel_layouts=stereo[voice];"
                    f"{bgm_chain};"
                    f"[voice][bgm]amix=inputs=2:duration=first:dropout_transition=0:normalize=0[aout]"
                )
            else:
                fc = f"{bgm_chain};[bgm]anull[aout]"
            cmd.extend(
                [
                    "-filter_complex",
                    fc,
                    "-map",
                    "0:v:0",
                    "-map",
                    "[aout]",
                    "-c:v",
                    "copy",
                    "-c:a",
                    "aac",
                    "-b:a",
                    "192k",
                    "-shortest",
                ]
            )
            label = "Ghép siêu tốc + trộn nhạc nền"
        else:
            cmd.extend(["-c", "copy"])
            label = "Ghép siêu tốc (giữ nguyên chất lượng)"

        cmd.extend(["-movflags", "+faststart", "-progress", "pipe:1", "-nostats", tmp_output])
        return _run_ffmpeg_with_progress(
            cmd,
            total_duration,
            low_priority,
            on_progress,
            label,
            cancel_event,
        )
    finally:
        try:
            os.remove(list_path)
        except OSError:
            pass


def _build_atempo_chain(speed: float) -> str:
    """Build valid FFmpeg atempo filter chain for any speed >= 0.5 (each stage must be in [0.5, 2.0])."""
    if abs(speed - 1.0) < 1e-3:
        return ""
    stages: List[str] = []
    rem = float(speed)
    while rem > 2.0 + 1e-6:
        stages.append("atempo=2.0")
        rem /= 2.0
    while rem < 0.5 - 1e-6:
        stages.append("atempo=0.5")
        rem /= 0.5
    if abs(rem - 1.0) > 1e-3:
        stages.append(f"atempo={rem:.4f}")
    return ",".join(stages)


def _merge_reencode(
    ffmpeg: str,
    probes: List[Dict[str, object]],
    tmp_output: str,
    total_duration: float,
    low_priority: bool,
    on_progress: Optional[Callable[[float, str], None]],
    cancel_event: Optional[threading.Event],
    use_gpu: bool = True,
    music_file: Optional[str] = None,
    music_volume: float = 0.05,
    speed: float = 1.0,
    mute_original: bool = False,
) -> Tuple[int, str]:
    target_w = int(probes[0]["eff_width"])
    target_h = int(probes[0]["eff_height"])
    speed = max(0.5, min(8.0, float(speed or 1.0)))
    speed_changed = abs(speed - 1.0) > 1e-3
    any_audio = (not mute_original) and any(bool(p["has_audio"]) for p in probes)
    output_has_audio = any_audio or bool(music_file)
    out_duration = (total_duration / speed) if total_duration > 0 else 0.0
    spd_tag = f" (x{speed:g})" if speed_changed else ""
    stage_label = (f"Chuẩn hoá GPU{spd_tag}" if use_gpu else f"Chuẩn hoá CPU{spd_tag}") + (" + nhạc nền" if music_file else "")

    enc_args = (
        [
            "-c:v", "h264_videotoolbox",
            "-b:v", "10M", "-maxrate", "14M", "-bufsize", "20M",
            "-pix_fmt", "yuv420p", "-tag:v", "avc1",
        ]
        if use_gpu
        else [
            "-c:v", "libx264", "-preset", "veryfast", "-crf", "20",
            "-pix_fmt", "yuv420p", "-tag:v", "avc1",
        ]
    )

    # FAST PATH: When all clips share identical codec & resolution (and no per-clip tail trimming),
    # use concat demuxer + single-stream hardware decode (-hwaccel videotoolbox).
    has_trim = any(float(p.get("trim_end") or 0.0) > 0.5 for p in probes)
    fast_demux = (not has_trim) and (
        _are_video_streams_compatible(probes)
        if not any_audio
        else (are_clips_copy_compatible(probes)[0] and all(bool(p["has_audio"]) for p in probes))
    )
    if fast_demux:
        fd, list_path = tempfile.mkstemp(prefix="ghepclip_fast_", suffix=".txt")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                for p in probes:
                    escaped = str(p["path"]).replace("'", "'\\''")
                    f.write(f"file '{escaped}'\n")

            fcmd = [ffmpeg, "-y", "-hide_banner", "-loglevel", "error"]
            if use_gpu:
                fcmd.extend(["-hwaccel", "videotoolbox"])
            fcmd.extend(["-f", "concat", "-safe", "0", "-i", list_path])
            if music_file:
                fcmd.extend(["-stream_loop", "-1", "-i", music_file])

            if not output_has_audio:
                fcmd.extend(["-an"])
                if speed_changed:
                    fcmd.extend(["-vf", f"setpts=PTS/{speed:.4f},fps=30"])
            else:
                fp: List[str] = []
                if speed_changed:
                    fp.append(f"[0:v]setpts=PTS/{speed:.4f},fps=30[vout]")
                    if any_audio:
                        fp.append(f"[0:a]aresample=48000,aformat=sample_fmts=fltp:channel_layouts=stereo,{_build_atempo_chain(speed)}[voice]")
                else:
                    fp.append("[0:v]null[vout]")
                    if any_audio:
                        fp.append("[0:a]aresample=48000,aformat=sample_fmts=fltp:channel_layouts=stereo[voice]")
                if music_file:
                    vol = max(0.01, min(1.5, float(music_volume)))
                    fade_dur = min(1.5, max(0.3, out_duration * 0.1)) if out_duration > 1.0 else 0.0
                    fade_start = max(0.0, out_duration - fade_dur)
                    bgm_chain = f"[1:a]aresample=48000,aformat=sample_fmts=fltp:channel_layouts=stereo,volume={vol:.3f}"
                    if fade_dur > 0 and out_duration > 0:
                        bgm_chain += f",atrim=0:{out_duration:.3f},afade=t=out:st={fade_start:.3f}:d={fade_dur:.3f}"
                    elif out_duration > 0:
                        bgm_chain += f",atrim=0:{out_duration:.3f}"
                    bgm_chain += "[bgm]"
                    fp.append(bgm_chain)
                    if any_audio:
                        fp.append("[voice][bgm]amix=inputs=2:duration=first:dropout_transition=0:normalize=0[aout]")
                    else:
                        fp.append("[bgm]anull[aout]")
                elif any_audio:
                    fp.append("[voice]anull[aout]")
                fcmd.extend(["-filter_complex", ";".join(fp), "-map", "[vout]", "-map", "[aout]"])

            fcmd.extend(enc_args)
            if output_has_audio:
                fcmd.extend(["-c:a", "aac", "-b:a", "192k"])
            if music_file:
                fcmd.append("-shortest")
            fcmd.extend(["-movflags", "+faststart", "-progress", "pipe:1", "-nostats", tmp_output])

            rc_fast, err_fast = _run_ffmpeg_with_progress(
                fcmd,
                out_duration if out_duration > 0 else total_duration,
                low_priority,
                on_progress,
                stage_label,
                cancel_event,
            )
            if rc_fast == 0 or (cancel_event and cancel_event.is_set()):
                return rc_fast, err_fast
        finally:
            try:
                os.remove(list_path)
            except OSError:
                pass

    cmd = [ffmpeg, "-y", "-hide_banner", "-loglevel", "error"]
    for p in probes:
        cmd.extend(["-i", str(p["path"])])
    if music_file:
        cmd.extend(["-stream_loop", "-1", "-i", music_file])

    filter_parts: List[str] = []
    concat_inputs: List[str] = []
    for idx, p in enumerate(probes):
        t_end = float(p.get("trim_end") or 0.0)
        v_pre = f"trim=0:{t_end:.3f},setpts=PTS-STARTPTS," if (t_end > 0.5 and t_end < float(p["duration"]) - 0.12) else ""
        if int(p["eff_width"]) == target_w and int(p["eff_height"]) == target_h:
            filter_parts.append(f"[{idx}:v]{v_pre}setsar=1,format=yuv420p[v{idx}]")
        else:
            filter_parts.append(
                f"[{idx}:v]{v_pre}scale={target_w}:{target_h}:force_original_aspect_ratio=decrease,"
                f"pad={target_w}:{target_h}:(ow-iw)/2:(oh-ih)/2:black,setsar=1,format=yuv420p[v{idx}]"
            )
        if any_audio:
            if p["has_audio"]:
                if v_pre:
                    f_st = max(0.0, t_end - 0.035)
                    filter_parts.append(
                        f"[{idx}:a]atrim=0:{t_end:.3f},asetpts=PTS-STARTPTS,"
                        f"afade=t=out:st={f_st:.3f}:d=0.035,"
                        f"aresample=48000,aformat=sample_fmts=fltp:channel_layouts=stereo[a{idx}]"
                    )
                else:
                    filter_parts.append(
                        f"[{idx}:a]aresample=48000,aformat=sample_fmts=fltp:channel_layouts=stereo[a{idx}]"
                    )
            else:
                dur = max(0.1, (t_end if v_pre else float(p["duration"])) or 1.0)
                filter_parts.append(
                    f"anullsrc=r=48000:cl=stereo:d={dur:.3f}[a{idx}]"
                )
            concat_inputs.append(f"[v{idx}][a{idx}]")
        else:
            concat_inputs.append(f"[v{idx}]")

    n = len(probes)
    if any_audio:
        filter_parts.append(f"{''.join(concat_inputs)}concat=n={n}:v=1:a=1[vcat][acat]")
    else:
        filter_parts.append(f"{''.join(concat_inputs)}concat=n={n}:v=1:a=0[vcat]")

    if speed_changed:
        filter_parts.append(f"[vcat]setpts=PTS/{speed:.4f},fps=30,format=yuv420p[vout]")
        if any_audio:
            atempo = _build_atempo_chain(speed)
            filter_parts.append(f"[acat]{atempo}[voice]")
    else:
        filter_parts.append("[vcat]null[vout]")
        if any_audio:
            filter_parts.append("[acat]anull[voice]")

    if music_file:
        vol = max(0.01, min(1.5, float(music_volume)))
        fade_dur = min(1.5, max(0.3, out_duration * 0.1)) if out_duration > 1.0 else 0.0
        fade_start = max(0.0, out_duration - fade_dur)
        bgm_chain = f"[{n}:a]aresample=48000,aformat=sample_fmts=fltp:channel_layouts=stereo,volume={vol:.3f}"
        if fade_dur > 0 and out_duration > 0:
            bgm_chain += f",atrim=0:{out_duration:.3f},afade=t=out:st={fade_start:.3f}:d={fade_dur:.3f}"
        elif out_duration > 0:
            bgm_chain += f",atrim=0:{out_duration:.3f}"
        bgm_chain += "[bgm]"
        filter_parts.append(bgm_chain)
        if any_audio:
            filter_parts.append("[voice][bgm]amix=inputs=2:duration=first:dropout_transition=0:normalize=0[aout]")
        else:
            filter_parts.append("[bgm]anull[aout]")
    elif any_audio:
        filter_parts.append("[voice]anull[aout]")

    cmd.extend(["-filter_complex", ";".join(filter_parts), "-map", "[vout]"])
    if output_has_audio:
        cmd.extend(["-map", "[aout]"])

    cmd.extend(enc_args)
    if output_has_audio:
        cmd.extend(["-c:a", "aac", "-b:a", "192k"])
    if music_file:
        cmd.append("-shortest")

    cmd.extend(["-movflags", "+faststart", "-progress", "pipe:1", "-nostats", tmp_output])

    return _run_ffmpeg_with_progress(
        cmd,
        out_duration if out_duration > 0 else total_duration,
        low_priority,
        on_progress,
        stage_label,
        cancel_event,
    )


def _merge_gpu_reencode(
    ffmpeg: str,
    probes: List[Dict[str, object]],
    tmp_output: str,
    total_duration: float,
    low_priority: bool,
    on_progress: Optional[Callable[[float, str], None]],
    cancel_event: Optional[threading.Event],
    music_file: Optional[str] = None,
    music_volume: float = 0.05,
    speed: float = 1.0,
    mute_original: bool = False,
) -> Tuple[int, str, str]:
    rc, err = _merge_reencode(
        ffmpeg,
        probes,
        tmp_output,
        total_duration,
        low_priority,
        on_progress,
        cancel_event,
        use_gpu=True,
        music_file=music_file,
        music_volume=music_volume,
        speed=speed,
        mute_original=mute_original,
    )
    if rc == 0:
        return 0, "", "gpu_videotoolbox"
    if cancel_event and cancel_event.is_set():
        return rc, err, "gpu_videotoolbox"
    rc2, err2 = _merge_reencode(
        ffmpeg,
        probes,
        tmp_output,
        total_duration,
        low_priority,
        on_progress,
        cancel_event,
        use_gpu=False,
        music_file=music_file,
        music_volume=music_volume,
        speed=speed,
        mute_original=mute_original,
    )
    return rc2, err2 or err, "cpu_x264"


def score_clip_appeal(video_path: str) -> Dict[str, object]:
    """
    Score a clip's visual hook / attractiveness (0..100) for pushing the most engaging
    product scene to the front of a merged video.
    Combines 4 signals on the center product region across 4 sampled timestamps:
      - Motion / action energy (pouring, stretching, dipping, twirling vs static hold)
      - Color vibrancy (rich appetizing / vivid product colors)
      - Sharpness & detail (close-up texture, edges, crispy/fabric detail)
      - Lighting & contrast punch (well-exposed, non-flat lighting)
    """
    path = Path(video_path).expanduser().resolve()
    if not path.is_file():
        return {"path": str(path), "score": 0.0, "motion": 0.0, "vibrancy": 0.0, "sharpness": 0.0, "contrast": 0.0}
    ffmpeg = find_binary("ffmpeg")
    if not ffmpeg:
        return {"path": str(path), "score": 0.0, "motion": 0.0, "vibrancy": 0.0, "sharpness": 0.0, "contrast": 0.0}

    cache_dir = Path(tempfile.gettempdir()) / "ghepclip_hook_v2"
    cache_dir.mkdir(parents=True, exist_ok=True)
    st = path.stat()
    key = hashlib.md5(f"{path}|{st.st_mtime_ns}|{st.st_size}|v2".encode("utf-8")).hexdigest()
    cache_file = cache_dir / f"{key}.json"
    if cache_file.is_file():
        try:
            return json.loads(cache_file.read_text(encoding="utf-8"))
        except Exception:
            pass

    # Single-pass opening-hook frame sampler (3 frames in first 2.2s using Apple Silicon hwaccel!)
    # ~18x faster than 4 separate seeks on single-keyframe 1080p AI videos!
    frame_bytes = _FEAT_W * _FEAT_H * 3
    raw_frames: List[bytes] = []
    for hw_args in (["-hwaccel", "videotoolbox"], []):
        cmd = [
            ffmpeg, "-hide_banner", "-loglevel", "error",
            *hw_args,
            "-t", "2.2", "-i", str(path),
            "-an", "-vf", f"fps=1.5,scale={_FEAT_W}:{_FEAT_H}:flags=area",
            "-frames:v", "3", "-f", "rawvideo", "-pix_fmt", "rgb24", "pipe:1",
        ]
        res = subprocess.run(cmd, capture_output=True, timeout=12, check=False)
        if res.returncode == 0 and len(res.stdout) >= frame_bytes:
            n_got = len(res.stdout) // frame_bytes
            raw_frames = [res.stdout[i * frame_bytes : (i + 1) * frame_bytes] for i in range(n_got)]
            break
    if not raw_frames:
        raw0 = _extract_raw_rgb_frame(ffmpeg, str(path), 0.0)
        if raw0 is not None:
            raw_frames.append(raw0)
    if not raw_frames:
        return {"path": str(path), "score": 0.0, "motion": 0.0, "vibrancy": 0.0, "sharpness": 0.0, "contrast": 0.0}

    # Analyze center product focus area on 48x72 grid (stride 2 -> fast 18x28 = 504 pixels)
    xs = list(range(6, 42, 2))
    ys = list(range(8, 64, 2))
    cw = len(xs)
    ch = len(ys)
    n_px = float(cw * ch)

    sat_scores: List[float] = []
    sharp_scores: List[float] = []
    contrast_scores: List[float] = []
    crops: List[List[int]] = []

    for raw in raw_frames:
        sat_sum = 0.0
        vivid_px = 0
        lums: List[float] = []
        crop_rgb: List[int] = []
        lum_grid: List[float] = []

        for y in ys:
            row_off = y * _FEAT_W * 3
            for x in xs:
                off = row_off + x * 3
                r, g, b = raw[off], raw[off + 1], raw[off + 2]
                crop_rgb.extend((r, g, b))
                rf, gf, bf = r / 255.0, g / 255.0, b / 255.0
                mx = max(rf, gf, bf)
                mn = min(rf, gf, bf)
                s = 0.0 if mx < 1e-5 else (mx - mn) / mx
                # Weight vibrant mid-to-bright pixels (appetizing/colorful product highlights)
                if mx > 0.20:
                    sat_sum += s
                    if s > 0.35 and mx > 0.30:
                        vivid_px += 1
                lum = 0.299 * r + 0.587 * g + 0.114 * b
                lums.append(lum)
                lum_grid.append(lum)

        crops.append(crop_rgb)
        avg_sat = sat_sum / n_px
        vivid_ratio = vivid_px / n_px
        sat_scores.append(min(1.0, avg_sat * 1.45 + vivid_ratio * 0.55))

        # Spatial edge/texture detail (horizontal + vertical gradients)
        grad_sum = 0.0
        g_cnt = 0
        for yy in range(ch - 1):
            r_idx = yy * cw
            for xx in range(cw - 1):
                c_val = lum_grid[r_idx + xx]
                grad_sum += abs(lum_grid[r_idx + xx + 1] - c_val) + abs(lum_grid[r_idx + cw + xx] - c_val)
                g_cnt += 1
        avg_grad = grad_sum / max(1, g_cnt)
        sharp_scores.append(min(1.0, avg_grad / 55.0))

        # Contrast & exposure balance (avoid too dark < 55 or washed-out > 225)
        mean_l = sum(lums) / n_px
        std_l = math.sqrt(sum((v - mean_l) ** 2 for v in lums) / n_px)
        exp_bonus = 1.0 - min(1.0, abs(mean_l - 135.0) / 110.0)
        contrast_scores.append(min(1.0, (std_l / 68.0) * 0.72 + exp_bonus * 0.28))

    # Temporal motion energy across consecutive sampled frames (rewards dynamic action scenes!)
    motion_vals: List[float] = []
    for i in range(len(crops) - 1):
        c_a, c_b = crops[i], crops[i + 1]
        mad = sum(abs(a - b) for a, b in zip(c_a, c_b)) / (len(c_a) * 255.0)
        # Smooth saturation curve: dynamic product action (~0.08..0.28) scores near 1.0
        motion_vals.append(min(1.0, mad / 0.20))

    motion = (sum(motion_vals) / len(motion_vals)) if motion_vals else 0.35
    vibrancy = sum(sat_scores) / len(sat_scores)
    sharpness = sum(sharp_scores) / len(sharp_scores)
    contrast = sum(contrast_scores) / len(contrast_scores)

    total = (0.36 * motion + 0.26 * vibrancy + 0.24 * sharpness + 0.14 * contrast) * 100.0
    result = {
        "path": str(path),
        "score": round(total, 1),
        "motion": round(motion * 100.0, 1),
        "vibrancy": round(vibrancy * 100.0, 1),
        "sharpness": round(sharpness * 100.0, 1),
        "contrast": round(contrast * 100.0, 1),
    }
    try:
        cache_file.write_text(json.dumps(result), encoding="utf-8")
    except OSError:
        pass
    return result


def promote_best_hook(clip_paths: List[str]) -> Tuple[List[str], Dict[str, object]]:
    """
    Score all clips in a group and move the single most visually engaging clip to index 0,
    preserving the relative order of the remaining clips.
    """
    if len(clip_paths) < 2:
        return list(clip_paths), {"best_index": 0, "scores": []}

    workers = min(6, len(clip_paths))
    with ThreadPoolExecutor(max_workers=workers) as ex:
        scores = list(ex.map(score_clip_appeal, clip_paths))

    best_idx = max(range(len(scores)), key=lambda i: float(scores[i]["score"]))
    reordered = [clip_paths[best_idx]] + [p for i, p in enumerate(clip_paths) if i != best_idx]
    best = scores[best_idx]
    return reordered, {
        "best_index": best_idx,
        "best_path": clip_paths[best_idx],
        "best_name": os.path.basename(clip_paths[best_idx]),
        "best_score": best["score"],
        "scores": scores,
    }


def detect_smart_trim_end(ffmpeg: str, video_path: str, duration: float) -> Tuple[float, str]:
    """
    Detect trailing dead-air silence OR Grok's cut-off trailing garbage syllable/hum
    (e.g. 'n...', 'ừm...', 'ch...') after the last spoken sentence.
    Returns (cut_time_sec, reason). Returns (duration, 'clean') if nothing to trim.
    """
    import array as _array
    import math as _math

    dur = float(duration or 0.0)
    if dur < 3.0:
        return dur, "clean"
    try:
        res = subprocess.run(
            [ffmpeg, "-v", "error", "-i", str(video_path), "-ac", "1", "-ar", "16000", "-f", "s16le", "-"],
            capture_output=True,
            timeout=15,
            check=False,
        )
        pcm = res.stdout or b""
    except Exception:
        return dur, "clean"
    if len(pcm) < 6400:
        return dur, "clean"

    samples = _array.array("h")
    samples.frombytes(pcm[: len(pcm) - (len(pcm) % 2)])
    step = 800  # 50ms at 16 kHz
    dbs: List[float] = []
    for i in range(0, len(samples), step):
        ch = samples[i : i + step]
        if len(ch) < 200:
            continue
        rms = _math.sqrt(sum(x * x for x in ch) / len(ch))
        dbs.append(20.0 * _math.log10(rms / 32768.0) if rms > 0 else -90.0)
    n = len(dbs)
    if n < 40:
        return dur, "clean"

    speech_db = sorted(dbs)[int(n * 0.85)]
    if speech_db < -38.0:
        return dur, "clean"

    sil_thr = min(-26.0, speech_db - 11.0)
    deep_thr = min(-31.0, speech_db - 14.0)
    max_trim_frames = min(int(3.5 / 0.05), int(n * 0.35))
    min_keep_idx = max(int(2.0 / 0.05), n - max_trim_frames)
    is_sil = [d <= sil_thr for d in dbs]

    # Case A: pure trailing silence >= 0.25s (5 frames)
    end_idx = n - 1
    while end_idx > min_keep_idx and is_sil[end_idx]:
        end_idx -= 1
    if (n - 1) - end_idx >= 5:
        cut_t = min(dur, (end_idx + 1) * 0.05 + 0.08)
        if dur - cut_t >= 0.16:
            return round(cut_t, 2), f"đoạn im cuối -{dur - cut_t:.2f}s"

    # Case B: short cut-off trailing syllable / hum preceded by >= 150ms silence dip
    burst_end = end_idx
    burst_start = burst_end
    while burst_start > min_keep_idx and not is_sil[burst_start]:
        burst_start -= 1
    burst_frames = burst_end - burst_start
    if 1 <= burst_frames <= 12:
        burst_peak = max(dbs[burst_start + 1 : burst_end + 1])
        gap_end = burst_start
        gap_start = gap_end
        while gap_start > min_keep_idx and is_sil[gap_start]:
            gap_start -= 1
        gap_frames = gap_end - gap_start
        gap_min = min(dbs[gap_start + 1 : gap_end + 1]) if gap_frames > 0 else 0.0
        if gap_frames >= 3 and gap_min <= deep_thr and (burst_frames <= 9 or burst_peak <= speech_db - 4.0):
            cut_t = min(dur, (gap_start + 1) * 0.05 + 0.06)
            if dur - cut_t >= 0.16:
                return round(cut_t, 2), f"âm dư cuối -{dur - cut_t:.2f}s"

    return dur, "clean"


def merge_clips(
    clip_paths: List[str],
    output_path: str,
    mode: str = "auto",
    low_priority: bool = True,
    on_progress: Optional[Callable[[float, str], None]] = None,
    on_log: Optional[Callable[[str], None]] = None,
    cancel_event: Optional[threading.Event] = None,
    music_file: Optional[str] = None,
    music_volume: float = 0.05,
    speed: float = 1.0,
    mute_original: bool = False,
    best_hook_first: bool = False,
    trim_tail: bool = False,
) -> Dict[str, object]:
    """
    Merge clips in exact order into output_path, optionally promoting the most engaging
    product clip to position #1, speeding up, and mixing background music.
    """
    if len(clip_paths) < 2:
        raise ValueError("Cần ít nhất 2 clip để ghép.")

    ffmpeg = find_binary("ffmpeg")
    if not ffmpeg:
        raise RuntimeError("Chưa cài FFmpeg. Hãy chạy: brew install ffmpeg")

    for p in clip_paths:
        if not os.path.isfile(p):
            raise FileNotFoundError(f"Không tìm thấy file: {p}")

    resolved_music: Optional[str] = None
    if music_file:
        if not os.path.isfile(music_file):
            raise FileNotFoundError(f"Không tìm thấy file nhạc nền: {music_file}")
        resolved_music = str(Path(music_file).expanduser().resolve())

    speed = max(0.5, min(8.0, float(speed or 1.0)))
    speed_changed = abs(speed - 1.0) > 1e-3

    out_path = Path(output_path).expanduser().resolve()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_output = str(out_path.parent / f"__ghepclip_tmp_{os.getpid()}_{out_path.stem}.mp4")

    start_time = time.time()

    def log(msg: str) -> None:
        if on_log:
            on_log(msg)

    ordered_paths = list(clip_paths)
    hook_info: Optional[Dict[str, object]] = None
    if best_hook_first:
        ordered_paths, hook_info = promote_best_hook(ordered_paths)
        log(
            f"🔥 Đẩy cảnh cuốn hút nhất lên đầu: {hook_info['best_name']} "
            f"({hook_info['best_score']}/100 điểm)"
        )

    probes = [probe_video(p) for p in ordered_paths]
    any_trimmed = False
    if trim_tail and not mute_original:
        trim_notes: List[str] = []
        for p in probes:
            if p.get("has_audio"):
                cut_t, why = detect_smart_trim_end(ffmpeg, str(p["path"]), float(p["duration"]))
                if cut_t < float(p["duration"]) - 0.15:
                    p["trim_end"] = cut_t
                    any_trimmed = True
                    trim_notes.append(f"{os.path.basename(str(p['path']))} ({why})")
        if trim_notes:
            log(f"✂️ Tự cắt đoạn dư cuối clip: {', '.join(trim_notes)}")
    total_duration = sum(float(p.get("trim_end") or p["duration"]) for p in probes)
    method_used = ""

    if speed_changed:
        log(f"Tốc độ tua nhanh: x{speed:g}" + (" (tắt tiếng gốc)" if mute_original else ""))
    if resolved_music:
        log(f"Nhạc nền: {os.path.basename(resolved_music)} (âm lượng {int(round(music_volume * 100))}%)")

    try:
        if mode == "gpu" or speed_changed or mute_original or any_trimmed:
            log(f"Đang xử lý bằng GPU Apple Silicon ({len(ordered_paths)} clip)...")
            rc, err, method_used = _merge_gpu_reencode(
                ffmpeg,
                probes,
                tmp_output,
                total_duration,
                low_priority,
                on_progress,
                cancel_event,
                music_file=resolved_music,
                music_volume=music_volume,
                speed=speed,
                mute_original=mute_original,
            )
            if rc != 0:
                raise RuntimeError(err or "Lỗi khi encode.")
        else:
            compatible, reason = are_clips_copy_compatible(probes)
            if mode == "copy" or compatible:
                method_used = "stream_copy"
                log(f"Ghép siêu tốc không giảm chất lượng ({reason})...")
                rc, err = _merge_stream_copy(
                    ffmpeg,
                    ordered_paths,
                    tmp_output,
                    total_duration,
                    low_priority,
                    on_progress,
                    cancel_event,
                    music_file=resolved_music,
                    music_volume=music_volume,
                    has_source_audio=bool(probes[0]["has_audio"]),
                )
                if rc != 0:
                    if cancel_event and cancel_event.is_set():
                        raise RuntimeError("Đã hủy")
                    if mode == "copy":
                        raise RuntimeError(err or "Lỗi khi ghép siêu tốc.")
                    log("Ghép siêu tốc thất bại, tự động chuyển sang chuẩn hoá GPU Apple Silicon...")
                    rc, err, method_used = _merge_gpu_reencode(
                        ffmpeg,
                        probes,
                        tmp_output,
                        total_duration,
                        low_priority,
                        on_progress,
                        cancel_event,
                        music_file=resolved_music,
                        music_volume=music_volume,
                        speed=speed,
                        mute_original=mute_original,
                    )
                    if rc != 0:
                        raise RuntimeError(err or "Lỗi khi encode.")
            else:
                log(f"Phát hiện clip khác thông số ({reason}) -> tự động chuẩn hoá bằng GPU Apple Silicon...")
                rc, err, method_used = _merge_gpu_reencode(
                    ffmpeg,
                    probes,
                    tmp_output,
                    total_duration,
                    low_priority,
                    on_progress,
                    cancel_event,
                    music_file=resolved_music,
                    music_volume=music_volume,
                    speed=speed,
                    mute_original=mute_original,
                )
                if rc != 0:
                    raise RuntimeError(err or "Lỗi khi encode.")

        if not os.path.isfile(tmp_output) or os.path.getsize(tmp_output) == 0:
            raise RuntimeError("File đầu ra rỗng.")

        os.replace(tmp_output, str(out_path))
        if hasattr(os, "chflags") and hasattr(stat, "UF_HIDDEN"):
            try:
                st_flags = os.stat(str(out_path)).st_flags
                if st_flags & stat.UF_HIDDEN:
                    os.chflags(str(out_path), st_flags & ~stat.UF_HIDDEN)
            except OSError:
                pass
        elapsed = round(time.time() - start_time, 2)
        size_mb = round(out_path.stat().st_size / (1024 * 1024), 2)
        if on_progress:
            on_progress(100.0, "Hoàn tất")
        return {
            "output": str(out_path),
            "method": method_used,
            "elapsed_sec": elapsed,
            "size_mb": size_mb,
            "duration_sec": round(total_duration, 2),
        }
    except Exception:
        if os.path.exists(tmp_output):
            try:
                os.remove(tmp_output)
            except OSError:
                pass
        raise


def main_cli() -> int:
    parser = argparse.ArgumentParser(
        description="GhepClip - Ghép 3 clip (1-2-3) thành 1 clip hoàn chỉnh trên MacBook Apple Silicon."
    )
    parser.add_argument("inputs", nargs="+", help="Đường dẫn thư mục (ghép hàng loạt) HOẶC danh sách clip 1 2 3.")
    parser.add_argument("-o", "--output", help="Thư mục output (chế độ thư mục) hoặc file output .mp4 (chế độ lẻ).")
    parser.add_argument(
        "-m",
        "--mode",
        choices=["auto", "copy", "gpu"],
        default="auto",
        help="auto: tự động siêu tốc/GPU (mặc định), copy: chỉ ghép siêu tốc, gpu: luôn chuẩn hoá GPU.",
    )
    parser.add_argument("--max-speed", action="store_true", help="Tắt chế độ chạy nền êm ái (dùng toàn bộ CPU).")
    parser.add_argument("--overwrite", action="store_true", help="Ghi đè file đã ghép sẵn.")
    parser.add_argument(
        "--sort-by",
        choices=["time", "name"],
        default="time",
        help="time: xếp 1-2-3 theo giờ tạo cũ -> mới (mặc định), name: xếp theo tên file.",
    )
    args = parser.parse_args()

    low_priority = not args.max_speed

    if len(args.inputs) == 1 and os.path.isdir(args.inputs[0]):
        scan = scan_folder(args.inputs[0], args.output, sort_by=args.sort_by)
        out_dir = Path(str(scan["output_dir"]))
        groups = scan["groups"]
        ready = [g for g in groups if g["count"] >= 2]
        if not ready:
            print("Không tìm thấy bộ clip nào để ghép trong thư mục này.")
            return 1

        print(f"Tìm thấy {len(ready)} bộ clip. Output: {out_dir}")
        ok_count = 0
        for idx, g in enumerate(ready, 1):
            out_file = out_dir / str(g["output_name"])
            if g["already_exists"] and not args.overwrite:
                print(f"[{idx}/{len(ready)}] Bỏ qua {g['id']} (đã có sẵn {out_file.name})")
                ok_count += 1
                continue
            clips = [c["path"] for c in g["clips"]]
            print(f"[{idx}/{len(ready)}] Đang ghép {g['id']} ({len(clips)} clip)...")
            try:
                res = merge_clips(
                    clips,
                    str(out_file),
                    mode=args.mode,
                    low_priority=low_priority,
                    on_log=lambda m: print(f"   {m}"),
                )
                print(f"   -> Xong: {out_file.name} ({res['size_mb']} MB, {res['elapsed_sec']}s, {res['method']})")
                ok_count += 1
            except Exception as exc:
                print(f"   -> LỖI {g['id']}: {exc}", file=sys.stderr)

        send_macos_notification("GhepClip hoàn tất", f"Đã ghép xong {ok_count}/{len(ready)} video.")
        return 0 if ok_count == len(ready) else 2

    if len(args.inputs) < 2:
        print("Hãy truyền 1 thư mục hoặc ít nhất 2 file clip.", file=sys.stderr)
        return 1

    first = Path(args.inputs[0]).expanduser().resolve()
    out_file = args.output or str(first.parent / f"{first.stem}_merged.mp4")
    res = merge_clips(
        args.inputs,
        out_file,
        mode=args.mode,
        low_priority=low_priority,
        on_log=lambda m: print(m),
    )
    print(f"Xong: {res['output']} ({res['size_mb']} MB, {res['elapsed_sec']}s, {res['method']})")
    send_macos_notification("GhepClip hoàn tất", f"Đã ghép xong {Path(res['output']).name}")
    return 0


if __name__ == "__main__":
    sys.exit(main_cli())
