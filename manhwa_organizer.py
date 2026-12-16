#!/usr/bin/env python3
"""
Manhwa Organizer for Plex
Group YouTube manhwa recap videos (from a Plex "Other Videos" library) into TV shows,
one show per story and one episode per part, preserving watch state.

Usage: manhwa_organizer.py [--config config.yaml] [--overrides overrides.yaml] <command> [--dry-run]
"""

import argparse
import csv
import difflib
import itertools
import json
import logging
import os
import re
import sys
import unicodedata
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Set, Tuple

import yaml
from dotenv import load_dotenv


# --------------------------------------------------------------------------- #
# Regexes
# --------------------------------------------------------------------------- #

URL_RE = re.compile(r'https?://\S+')
# Playlist a description points to: "playlist?list=PL..." or "watch?v=...&list=PL..."
PLAYLIST_ID_RE = re.compile(r'youtu(?:\.be|be\.com)/\S*?[?&]list=([A-Za-z0-9_-]+)')
YT_ID_RE = re.compile(
    r'(?:youtu\.be/|youtube\.com/(?:watch\?(?:\S*?&)?v=|shorts/|live/|embed/))([A-Za-z0-9_-]{11})'
)
FILE_YTID_RE = re.compile(r'\[([A-Za-z0-9_-]{11})\]\.[^.]+$')
PART_LABEL_RE = re.compile(
    r'(?i)\b(?:part|parte|pt|ep|eps|episode|epis[oó]dio|cap|chapter|cap[ií]tulo)s?\.?\s*#?\s*'
    r'(\d{1,4})(?:\s*(?:-|–|—|~|to|até|a)\s*(\d{1,4}))?\b'
)
NAV_LABEL_RE = re.compile(
    r'(?i)\b(?:previous|prev|next|anterior|pr[oó]xim[oa]|continua[cç][aã]o)\b'
)
SELF_PART_RE = re.compile(
    r'(?i)\b(?:this is|this video is|esta [ée]|essa [ée]|este [ée])\s+(?:the\s+|a\s+)?'
    r'(?:part|parte|ep\w*)\s*#?\s*(\d{1,4})'
)
RECAP_SUFFIX_RE = re.compile(
    r'(?i)\s*(?:(?:[-|｜–—:]\s*)?(?:manhwa\s+recap|resumo\s+manhwa|manhwa\s+cap)!?'
    r'|[-|｜–—:]\s*manhwa'
    r'|\(\s*manhwa\s+recap\s*\)|\[\s*manhwa\s+recap\s*\])\s*$'
)
# Channel-specific part numbering at the start of titles:
# "(13) Title", "[13] Title", "[1-17] Title", "(1-4) Title", "#1 Title", "#1+2 Title";
# the last part may say so inside the brackets: "(17 END) Title"
TITLE_LEADING_PART_RE = re.compile(
    r'^\s*(?:[\(\[]\s*(\d{1,4})(?:\s*[-~–—]\s*(\d{1,4}))?(?:\s+(?i:end|final|fim))?\s*[\)\]]'
    r'|#(\d{1,4})((?:\s*\+\s*\d{1,4})*)(?=\s))\s*'
)
# Whole story in one video; removed from names ("Final" is removed but not treated as a compilation)
FULL_MARKER_RE = re.compile(r'(?i)[\[\(]\s*(?:full|complet[oa]|completar)!?\s*[\]\)]')
END_MARKER_RE = re.compile(r'(?i)[\[\(]\s*(?:full|complet[oa]|completar|final(?:\s+chapter)?)!?\s*[\]\)]')
TIMESTAMP_RE = re.compile(r'\b\d{1,2}:\d{2}(?::\d{2})?\b')
CHAPTER_LINE_RE = re.compile(r'^\W*(\d{1,2}):(\d{2})(?::(\d{2}))?\b')
# Part number glued to the title as superscript digits: "... Como UM DRUÍDA⁴ - Manhwa"
SUPERSCRIPT_PART_RE = re.compile(r'[⁰¹²³⁴⁵⁶⁷⁸⁹]+')
SUPERSCRIPT_DIGITS = str.maketrans('⁰¹²³⁴⁵⁶⁷⁸⁹', '0123456789')
TITLE_YTID_RE = re.compile(r'\s*\[[A-Za-z0-9_-]{11}\]')
HASHTAG_RE = re.compile(r',?\s*#[^\W\d]\w*')
TITLE_TRAILING_PART_RE = re.compile(r'(?i)(\bmanhwa\s+recap)\s+(\d{1,4})\s*$')
TITLE_SEPARATORS = '-|｜:–—'
INVALID_PATH_CHARS_RE = re.compile(r'[<>:"/\\|?*\x00-\x1f]')

MAX_RANGE_SPAN = 2000
MIN_TITLE_KEY_LEN = 8
MAX_SHOW_NAME_LEN = 150

# Same-channel evidence that two differently titled videos tell the same story
MIN_CHAPTER_SECONDS = 600       # earlier chapters are intros that many videos share
TITLE_SAME_RATIO = 0.9          # reworded title, enough on its own
TITLE_RELATED_RATIO = 0.6       # enough together with one shared chapter timestamp
TITLE_SUGGEST_RATIO = 0.7       # not enough on its own: reported for manual review
SHARED_CHAPTERS_SAME = 2        # re-uploads with new parts appended keep the old chapter times
# Thumbnail difference hash: THUMB_HASH_SIZE² bits. Measured on the real library, re-uploads of a
# story differ by at most 17 bits and unrelated videos of a channel by 50 or more
THUMB_HASH_SIZE = 16
THUMB_SAME_DISTANCE = 20
THUMB_MIN_DETAIL_BITS = 16      # flat images (blank placeholders) hash to almost all zeros or ones
# Part number drawn on the thumbnail: always large, sometimes a range ("1-6")
THUMB_PART_RE = re.compile(r'\s*#?\s*(\d{1,3})(?:\s*[-–~]\s*(\d{1,3}))?\s*\.?\s*')
THUMB_PART_MIN_HEIGHT = 0.15    # of the picture height: part numbers measure 0.19 or more, story text 0.06
THUMB_PART_MIN_CONFIDENCE = 0.9
THUMB_PART_MIN_VIDEOS = 3       # a series numbers its thumbnails when this many carry different numbers
THUMB_OCR_SIZE = (640, 360)     # second OCR pass: the picture shrunk to this size...
THUMB_OCR_BORDER = 120          # ...inside a white border, where numbers touching the edge are found
YOUTUBE_THUMB_URL = 'https://i.ytimg.com/vi/{ytid}/{quality}.jpg'
YOUTUBE_THUMB_WORKERS = 8
# A channel playlist with at most this many videos is taken as one story ("Manhwa Recap" with
# every upload of the channel is not); bigger ones are not even downloaded
MAX_STORY_PLAYLIST_ITEMS = 60
YOUTUBE_ID_BATCH = 50
TITLE_NOISE_WORDS = {'manhwa', 'manhua', 'recap', 'resumo', 'completo', 'completa', 'full'}

Part = Tuple[int, int]  # (start, end); a single part has start == end


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #

DEFAULT_CONFIG = {
    'plex': {'url': None, 'token': None},
    'source_library': None,
    'target_library': None,
    'target_root': None,
    'path_map': {},
    'info_json_dir': None,
    'inbox_dir': None,
    'download_archive': None,
    'metadata_cache': None,
    'youtube_api_key': None,
    'link_mode': 'hardlink',
    'users': 'all',
    'strip_title_patterns': [],
    'playlist_refresh_hours': 24,
    'thumb_refresh_days': 7,
    'thumb_ocr': True,
    'state_dir': './state',
    'scan_timeout_minutes': 30,
}


def setup_logging(level: str = "INFO") -> None:
    """Setup logging configuration."""
    logging.basicConfig(
        level=getattr(logging, level.upper()),
        format='%(asctime)s - %(levelname)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )


def load_yaml(path: Optional[str]) -> dict:
    """Load a YAML file, returning {} when it does not exist."""
    if not path or not os.path.exists(path):
        return {}
    with open(path, 'r', encoding='utf-8') as f:
        return yaml.safe_load(f) or {}


def load_config(path: Optional[str]) -> dict:
    """Load config.yaml merged over the defaults; Plex URL/token/library fall back to .env."""
    load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), '.env'))
    config = dict(DEFAULT_CONFIG)
    config.update(load_yaml(path))
    plex = dict(DEFAULT_CONFIG['plex'])
    plex.update(config.get('plex') or {})
    plex['url'] = plex['url'] or os.getenv('PLEX_URL')
    plex['token'] = plex['token'] or os.getenv('PLEX_TOKEN')
    config['plex'] = plex
    config['youtube_api_key'] = config['youtube_api_key'] or os.getenv('YOUTUBE_API_KEY')
    if not config.get('inbox_dir'):
        config['source_library'] = config['source_library'] or os.getenv('LIBRARY_NAME')
    return config


def load_json(path: str, default):
    if not os.path.exists(path):
        return default
    with open(path, 'r', encoding='utf-8') as f:
        return json.load(f)


def save_json(path: str, data) -> None:
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    tmp = f"{path}.tmp"
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
    os.replace(tmp, path)


# --------------------------------------------------------------------------- #
# Description / title parsing
# --------------------------------------------------------------------------- #

@dataclass
class ParsedDescription:
    links: List[Tuple[str, Part]] = field(default_factory=list)  # YouTube IDs cited with a part label
    nav_links: List[str] = field(default_factory=list)            # YouTube IDs cited with prev/next
    known_numbers: Set[int] = field(default_factory=set)          # every labelled number (yt + non-yt)
    self_part: Optional[int] = None                               # "This is part N"
    timestamp_parts: Set[int] = field(default_factory=set)        # "0:00 - Part 1" chapters (compilation)
    chapter_times: Set[int] = field(default_factory=set)          # chapter start times in seconds
    playlists: Set[str] = field(default_factory=set)              # YouTube playlist IDs linked anywhere


def _to_part(match: re.Match) -> Optional[Part]:
    start = int(match.group(1))
    end = int(match.group(2)) if match.group(2) else start
    if end < start or end - start > MAX_RANGE_SPAN:
        return None
    return (start, end)


def parse_part_label(text: str) -> Optional[Part]:
    """Return the last part label in text (closest to whatever follows it)."""
    matches = list(PART_LABEL_RE.finditer(text))
    return _to_part(matches[-1]) if matches else None


def parse_description(summary: str) -> ParsedDescription:
    """Extract labelled links, navigation links and self-identification from a description."""
    parsed = ParsedDescription()
    parsed.playlists.update(PLAYLIST_ID_RE.findall(summary or ''))
    for line in (summary or '').splitlines():
        if parsed.self_part is None:
            self_match = SELF_PART_RE.search(line)
            if self_match:
                parsed.self_part = int(self_match.group(1))

        if not URL_RE.search(line) and TIMESTAMP_RE.search(line):
            chapter = CHAPTER_LINE_RE.match(line)
            if chapter:
                hours, minutes, seconds = chapter.groups()
                if seconds is None:
                    hours, minutes, seconds = 0, hours, minutes
                start = int(hours) * 3600 + int(minutes) * 60 + int(seconds)
                if start >= MIN_CHAPTER_SECONDS:
                    parsed.chapter_times.add(start)
            part = parse_part_label(TIMESTAMP_RE.sub(' ', line))
            if part:
                parsed.timestamp_parts.update(range(part[0], part[1] + 1))
            continue

        # The label for a URL is the text between the previous URL and this one
        segment_start = 0
        for url_match in URL_RE.finditer(line):
            segment = line[segment_start:url_match.start()]
            segment_start = url_match.end()

            part = parse_part_label(segment)
            yt_match = YT_ID_RE.search(url_match.group(0))

            if part:
                parsed.known_numbers.update(range(part[0], part[1] + 1))
                if yt_match:
                    parsed.links.append((yt_match.group(1), part))
            elif yt_match and NAV_LABEL_RE.search(segment):
                parsed.nav_links.append(yt_match.group(1))
            # Unlabelled links are ignored on purpose ("see also", trailers, other shows)

    return parsed


def strip_accents(text: str) -> str:
    return ''.join(c for c in unicodedata.normalize('NFKD', text) if not unicodedata.combining(c))


def _loose(text: str) -> str:
    """Casefolded alphanumerics only (ignores spacing and fullwidth/halfwidth differences)."""
    return ''.join(c for c in unicodedata.normalize('NFKC', text).casefold() if c.isalnum())


def strip_channel_prefix(title: str, channel: str) -> str:
    """Remove '<channel> <sep>' from the start of title, tolerating spacing/punctuation differences."""
    target = _loose(channel or '')
    if not target:
        return title
    matched, index = 0, 0
    while index < len(title) and matched < len(target):
        piece = _loose(title[index])
        if piece:
            if not target.startswith(piece, matched):
                return title
            matched += len(piece)
        index += 1
    rest = title[index:].lstrip()
    if matched == len(target) and rest[:1] and rest[0] in TITLE_SEPARATORS:
        return rest[1:].lstrip()
    return title


def parse_leading_title_part(text: str) -> Optional[Part]:
    match = TITLE_LEADING_PART_RE.match(text)
    if not match:
        return None
    if match.group(1):
        start = int(match.group(1))
        end = int(match.group(2)) if match.group(2) else start
    else:
        numbers = [int(match.group(3))] + [int(n) for n in re.findall(r'\d+', match.group(4) or '')]
        start, end = numbers[0], numbers[-1]
    if end < start or end - start > MAX_RANGE_SPAN:
        return None
    return (start, end)


def parse_title_part(title: str, channel: str = '') -> Optional[Part]:
    """Part number from a title: 'Part N' labels, leading '(N)'/'[N-M]'/'#N+M', or '... Manhwa Recap N'."""
    text = strip_channel_prefix(title or '', channel)
    part = parse_part_label(text) or parse_leading_title_part(text)
    if part:
        return part
    match = TITLE_TRAILING_PART_RE.search(text)
    if match:
        number = int(match.group(2))
        return (number, number)
    superscripts = SUPERSCRIPT_PART_RE.findall(text)
    if superscripts:
        number = int(superscripts[-1].translate(SUPERSCRIPT_DIGITS))
        return (number, number)
    return None


def is_full_story(title: str) -> bool:
    return bool(FULL_MARKER_RE.search(title or ''))


def clean_title(title: str, channel: str = '', extra_patterns: Optional[List[str]] = None) -> str:
    """Remove channel prefix, recap suffixes and part labels from a video title."""
    original = (title or '').strip()
    text = strip_channel_prefix(original, channel)

    text = SUPERSCRIPT_PART_RE.sub('', text)
    text = TITLE_LEADING_PART_RE.sub('', text)
    text = TITLE_TRAILING_PART_RE.sub(r'\1', text)
    text = END_MARKER_RE.sub('', text)
    text = TITLE_YTID_RE.sub('', text)
    text = HASHTAG_RE.sub('', text)
    text = PART_LABEL_RE.sub('', text)
    text = re.sub(r'[\(\[]\s*[\)\]]', '', text).rstrip(' ' + TITLE_SEPARATORS)  # "(Part 1)" leaves "()"
    previous = None
    while previous != text:
        previous = text
        text = RECAP_SUFFIX_RE.sub('', text)

    for pattern in extra_patterns or []:
        text = re.sub(pattern, '', text)

    text = re.sub(r'\s+', ' ', text).strip(' ' + TITLE_SEPARATORS)
    return text or original


def title_key(title: str, channel: str = '', extra_patterns: Optional[List[str]] = None) -> str:
    """Normalized title used to group videos with identical titles."""
    cleaned = strip_accents(clean_title(title, channel, extra_patterns)).lower()
    return re.sub(r'[^a-z0-9]', '', cleaned)


def title_words(title: str, channel: str = '', extra_patterns: Optional[List[str]] = None) -> List[str]:
    """Words of the cleaned title, used to compare reworded titles of the same story."""
    cleaned = strip_accents(clean_title(title, channel, extra_patterns)).lower()
    return [word for word in re.findall(r'[a-z0-9]+', cleaned) if word not in TITLE_NOISE_WORDS]


def sanitize_folder_name(name: str) -> str:
    name = INVALID_PATH_CHARS_RE.sub('', name)
    name = re.sub(r'\s+', ' ', name).strip()
    name = name[:MAX_SHOW_NAME_LEN].rstrip(' .')
    return name or 'Unknown'


def extract_ytid_from_path(path: str) -> Optional[str]:
    match = FILE_YTID_RE.search(path or '')
    return match.group(1) if match else None


# --------------------------------------------------------------------------- #
# Grouping (union-find)
# --------------------------------------------------------------------------- #

class UnionFind:
    def __init__(self):
        self.parent: Dict[str, str] = {}

    def find(self, node: str) -> str:
        self.parent.setdefault(node, node)
        root = node
        while self.parent[root] != root:
            root = self.parent[root]
        while self.parent[node] != root:
            self.parent[node], node = root, self.parent[node]
        return root

    def union(self, a: str, b: str) -> None:
        root_a, root_b = self.find(a), self.find(b)
        if root_a != root_b:
            # Deterministic root regardless of union order
            if root_b < root_a:
                root_a, root_b = root_b, root_a
            self.parent[root_b] = root_a


@dataclass
class SimilarPair:
    a: str
    b: str
    title_ratio: float      # 0 when the titles share too few words to be worth comparing
    shared_chapters: int    # chapter start times (after the intro) present in both descriptions
    numbers_differ: bool = False  # "Treinou 2000 Dias" vs "Treinou 3000 Dias": likely different stories
    same_thumbnail: bool = False  # the two uploads use the same picture

    @property
    def same_story(self) -> bool:
        return (self.same_thumbnail
                or (self.title_ratio >= TITLE_SAME_RATIO and not self.numbers_differ)
                or self.shared_chapters >= SHARED_CHAPTERS_SAME
                or (self.shared_chapters >= 1 and self.title_ratio >= TITLE_RELATED_RATIO))

    @property
    def worth_reviewing(self) -> bool:
        return self.shared_chapters >= 1 or self.title_ratio >= TITLE_SUGGEST_RATIO


def similar_pairs(videos: Dict[str, dict], parsed: Dict[str, ParsedDescription],
                  overrides: dict, extra_patterns: List[str]) -> List[SimilarPair]:
    """
    Pairs of videos of the same channel whose titles, chapter lists or thumbnails look alike.
    Channels re-upload a story under a reworded title, usually with new parts appended, and
    nothing in the description links the uploads. Every pair of a channel is compared.
    """
    detached = set(overrides.get('detach') or [])
    by_channel: Dict[str, List[str]] = defaultdict(list)
    for ytid, video in videos.items():
        if ytid not in detached:
            by_channel[video.get('channel', '')].append(ytid)

    words = {ytid: title_words(video.get('title', ''), video.get('channel', ''), extra_patterns)
             for ytid, video in videos.items()}
    texts = {ytid: ' '.join(ws) for ytid, ws in words.items()}
    word_sets = {ytid: set(ws) for ytid, ws in words.items()}
    comparable = {ytid for ytid, ws in words.items() if len(''.join(ws)) >= MIN_TITLE_KEY_LEN}
    numbers = {ytid: {word for word in ws if any(c.isdigit() for c in word)} for ytid, ws in word_sets.items()}
    # Every picture known for a video: the downloaded one and each version YouTube has shown since
    thumbs = {ytid: [int(value, 16) for value in [video.get('thumb_hash'), *(video.get('thumb_hashes_youtube') or [])]
                     if value]
              for ytid, video in videos.items()}

    pairs = []
    for members in by_channel.values():
        for a, b in itertools.combinations(sorted(members), 2):
            info_a, info_b = parsed.get(a), parsed.get(b)
            shared = len(info_a.chapter_times & info_b.chapter_times) if info_a and info_b else 0
            ratio = 0.0
            if a in comparable and b in comparable:
                common = len(word_sets[a] & word_sets[b])
                if shared or common * 2 >= min(len(word_sets[a]), len(word_sets[b])):
                    ratio = difflib.SequenceMatcher(None, texts[a], texts[b], autojunk=False).ratio()
            same_thumbnail = any(bin(x ^ y).count('1') <= THUMB_SAME_DISTANCE
                                 for x in thumbs[a] for y in thumbs[b])
            pair = SimilarPair(a, b, ratio, shared, numbers[a] != numbers[b], same_thumbnail)
            if pair.same_story or pair.worth_reviewing:
                pairs.append(pair)
    return pairs


def playlist_is_one_story(members: List[str], uf: UnionFind, videos: Dict[str, dict],
                          parts: Dict[str, Part]) -> bool:
    """
    The groups a story playlist joins fit together as parts of one story: at most one of them
    lacks part numbers (an unnumbered part 1), and no two of them both have a part 1 or share
    two part numbers. Anything else is a list of unrelated stories ("Manhwas Completos").
    """
    roots = {uf.find(ytid) for ytid in members}
    if len(roots) < 2:
        return False
    numbers: Dict[str, Set[int]] = {root: set() for root in roots}
    for ytid in videos:
        root = uf.find(ytid)
        if root in roots and ytid in parts:
            numbers[root].update(range(parts[ytid][0], parts[ytid][1] + 1))
    if sum(1 for found in numbers.values() if not found) > 1:
        return False
    for a, b in itertools.combinations(sorted(roots), 2):
        shared = numbers[a] & numbers[b]
        if 1 in shared or len(shared) >= 2:
            return False
    return True


def description_playlists(videos: Dict[str, dict], parsed: Dict[str, ParsedDescription]) -> List[List[str]]:
    """
    Videos of one channel whose descriptions link the same YouTube playlist: channels put the story's
    playlist at the top of each part. Needs no API, and is judged like a channel playlist (see
    playlist_is_one_story); a link carried by more videos than a story has is the channel's "all uploads" list.
    """
    by_playlist: Dict[Tuple[str, str], List[str]] = defaultdict(list)
    for ytid, info in parsed.items():
        if ytid in videos:
            for playlist in info.playlists:
                by_playlist[(videos[ytid].get('channel', ''), playlist)].append(ytid)
    return [sorted(members) for _, members in sorted(by_playlist.items())
            if 2 <= len(members) <= MAX_STORY_PLAYLIST_ITEMS]


def group_videos(videos: Dict[str, dict], parsed: Dict[str, ParsedDescription],
                 overrides: dict, extra_patterns: List[str],
                 pairs: Optional[List[SimilarPair]] = None,
                 playlists: Optional[List[List[str]]] = None,
                 parts: Optional[Dict[str, Part]] = None) -> List[List[str]]:
    """
    Return connected components of library videos (phantom IDs excluded).
    playlists: video IDs of each story playlist (see story_playlists); parts: part number of each numbered video.
    """
    detached = set(overrides.get('detach') or [])
    uf = UnionFind()

    for ytid in videos:
        uf.find(ytid)

    for ytid, info in parsed.items():
        if ytid in detached:
            continue
        cited = [target for target, _ in info.links] + info.nav_links
        for target in cited:
            if target not in detached:
                uf.union(ytid, target)

    by_key: Dict[Tuple[str, str], List[str]] = defaultdict(list)
    for ytid, video in videos.items():
        if ytid in detached:
            continue
        key = title_key(video.get('title', ''), video.get('channel', ''), extra_patterns)
        if len(key) >= MIN_TITLE_KEY_LEN:
            by_key[(video.get('channel', ''), key)].append(ytid)
    for members in by_key.values():
        for other in members[1:]:
            uf.union(members[0], other)

    if pairs is None:
        pairs = similar_pairs(videos, parsed, overrides, extra_patterns)
    for pair in pairs:
        if pair.same_story:
            uf.union(pair.a, pair.b)

    for playlist in list(playlists or []) + description_playlists(videos, parsed):
        members = [ytid for ytid in playlist if ytid in videos and ytid not in detached]
        if playlist_is_one_story(members, uf, videos, parts or {}):
            for other in members[1:]:
                uf.union(members[0], other)

    for group in overrides.get('merge') or []:
        group = [g for g in group if g in videos]
        for other in group[1:]:
            uf.union(group[0], other)

    components: Dict[str, List[str]] = defaultdict(list)
    for ytid in videos:
        components[uf.find(ytid)].append(ytid)
    return list(components.values())


# --------------------------------------------------------------------------- #
# Part number voting
# --------------------------------------------------------------------------- #

@dataclass
class PartDecision:
    part: Optional[Part]
    source: str = ''
    conflict: bool = False
    votes: List[Tuple[Part, float, str]] = field(default_factory=list)
    strength: float = 0  # heaviest single piece of evidence for the chosen part


def infer_part_from_gap(ytid: str, info: ParsedDescription, videos: Optional[Dict[str, dict]] = None) -> Optional[int]:
    """
    A description lists the other parts: this video is the next number, or the single hole in the list.
    The hole only counts when the list was completed afterwards. A video published after the last listed
    part comes after it: the hole is then a part that was deleted from YouTube.
    """
    if any(target == ytid for target, _ in info.links) or not info.known_numbers:
        return None
    highest = max(info.known_numbers)
    gaps = [n for n in range(1, highest + 1) if n not in info.known_numbers]
    if not gaps:
        return highest + 1
    if len(gaps) == 1:
        own_date = ((videos or {}).get(ytid) or {}).get('date') or ''
        last_dates = [videos[target].get('date') or '' for target, part in info.links
                      if part[1] == highest and videos and target in videos]
        if own_date and last_dates and all(date and date < own_date for date in last_dates):
            return highest + 1
        return gaps[0]
    return None


# Description evidence outranks titles (titles vary and are sometimes wrong)
WEIGHT_THUMB = 4.5  # the number drawn on the thumbnail outranks what the video says of itself (self + gap = 4)
WEIGHT_SELF = 3
WEIGHT_CITED = 2
WEIGHT_TITLE = 1.5
WEIGHT_GAP = 1
STRONG_EVIDENCE = 2


def collect_votes(videos: Dict[str, dict], parsed: Dict[str, ParsedDescription],
                  extra_patterns: List[str]) -> Dict[str, List[Tuple[Part, float, str]]]:
    votes: Dict[str, List[Tuple[Part, float, str]]] = defaultdict(list)

    for ytid, info in parsed.items():
        # "This is part N" is a copy-paste leftover when the same list labels another video as part N
        if info.self_part is not None and not any(
                target != ytid and part[0] <= info.self_part <= part[1] for target, part in info.links):
            votes[ytid].append(((info.self_part, info.self_part), WEIGHT_SELF, 'self'))
        if len(info.timestamp_parts) >= 2:
            span = (min(info.timestamp_parts), max(info.timestamp_parts))
            votes[ytid].append((span, WEIGHT_SELF, 'timestamps'))

        # A description that labels the same video with different numbers is unreliable for it
        numbers_by_target: Dict[str, Set[Part]] = defaultdict(set)
        for target, part in info.links:
            numbers_by_target[target].add(part)
        for target, parts in numbers_by_target.items():
            if target in videos and len(parts) == 1:
                source = 'self-link' if target == ytid else f'cited:{ytid}'
                votes[target].append((next(iter(parts)), WEIGHT_CITED, source))

        gap = infer_part_from_gap(ytid, info, videos)
        if gap is not None:
            votes[ytid].append(((gap, gap), WEIGHT_GAP, 'gap'))

    for ytid, video in videos.items():
        part = parse_title_part(video.get('title', ''), video.get('channel', ''))
        if part:
            votes[ytid].append((part, WEIGHT_TITLE, 'title'))

    return votes


def thumb_part_votes(members: List[dict]) -> Dict[str, Part]:
    """
    Part numbers read from the thumbnails of one series ({ytid: part}), when the series numbers them:
    at least THUMB_PART_MIN_VIDEOS videos with mostly different numbers. A number far beyond the size
    of the series is a misreading (a new "6" pasted over an old "2" reads as 62) or part of the drawing.
    """
    limit = 2 * len(members) + 5
    readings = {video['ytid']: (video['thumb_part'][0], video['thumb_part'][1]) for video in members
                if video.get('thumb_part') and video['thumb_part'][1] <= limit}
    if len(readings) < THUMB_PART_MIN_VIDEOS:
        return {}
    if len(set(readings.values())) < max(THUMB_PART_MIN_VIDEOS, 0.7 * len(readings)):
        return {}
    return readings


def decide_part(votes: List[Tuple[Part, float, str]], forced=None) -> PartDecision:
    if forced is not None:
        part = parse_forced_part(forced)
        return PartDecision(part=part, source='override', votes=votes, strength=WEIGHT_SELF)
    if not votes:
        return PartDecision(part=None, votes=votes)

    totals: Dict[Part, float] = defaultdict(float)
    best_single: Dict[Part, float] = defaultdict(float)
    sources: Dict[Part, List[str]] = defaultdict(list)
    for part, weight, source in votes:
        totals[part] += weight
        best_single[part] = max(best_single[part], weight)
        sources[part].append(source)

    ranked = sorted(totals, key=lambda p: (-totals[p], -best_single[p], p))
    winner = ranked[0]
    strength = best_single[winner]
    # A title "... Recap 5" on a video cited as "Part 1-5" agrees with the range: not a conflict
    def agrees_with_winner(part: Part) -> bool:
        return (part[0] == part[1] == winner[1] and winner[0] < winner[1]
                and all(s == 'title' for s in sources[part]))

    # Only a close contest is a conflict: one wrong reference against many agreeing ones is noise
    conflict = any(
        p != winner and totals[p] >= STRONG_EVIDENCE and totals[p] * 2 >= totals[winner]
        and not agrees_with_winner(p)
        for p in totals
    )
    source = '+'.join(sorted(set(s.split(':')[0] for s in sources[winner])))
    return PartDecision(part=winner, source=source, conflict=conflict, votes=votes, strength=strength)


def parse_forced_part(value) -> Optional[Part]:
    if isinstance(value, int):
        return (value, value)
    match = re.fullmatch(r'\s*(\d+)\s*(?:-\s*(\d+))?\s*', str(value))
    if not match:
        raise ValueError(f"Invalid part override: {value!r}")
    start = int(match.group(1))
    return (start, int(match.group(2)) if match.group(2) else start)


# --------------------------------------------------------------------------- #
# Episode assignment
# --------------------------------------------------------------------------- #

def _date_key(video: dict) -> Tuple[str, str]:
    return (video.get('date') or '', video['ytid'])


def assign_episodes(members: List[dict]) -> None:
    """
    Fill season/episode/episode_end/flags on each member dict (in place).
    Each member has 'ytid', 'date', 'part' (Part or None) and optionally 'full' (whole story in one video)
    and 'part_strength' (weight of the strongest evidence for its part).
    """
    for member in members:
        member.setdefault('flags', [])
    occupied: Set[int] = set()
    specials: List[dict] = []

    def place(member, start, end, *flags):
        member.update(season=1, episode=start, episode_end=end)
        member['flags'].extend(flags)
        occupied.update(range(start, end + 1))

    weak_duplicates: List[dict] = []
    singles = sorted((m for m in members if m['part'] and m['part'][0] == m['part'][1]),
                     key=lambda m: (-m.get('part_strength', STRONG_EVIDENCE), _date_key(m)))
    for member in singles:
        number = member['part'][0]
        if number not in occupied:
            place(member, number, number)
        elif member.get('part_strength', STRONG_EVIDENCE) >= STRONG_EVIDENCE:
            member['flags'].append('duplicada')
            specials.append(member)
        else:
            # Weak evidence (gap/title) colliding with a taken number: place it by date instead
            weak_duplicates.append(member)

    # The first part often has no reference saying it is part 1: an unnumbered video older than
    # every numbered one takes part 1 when no individual video has it
    unnumbered_first = sorted((m for m in members if not m['part']), key=_date_key)
    numbered_all = [m for m in members if m['part']]
    if (unnumbered_first and numbered_all and 1 not in occupied
            and _date_key(unnumbered_first[0]) < min(_date_key(m) for m in numbered_all)):
        place(unnumbered_first[0], 1, 1, 'parte 1 inferida')

    # Smallest compilations first; a compilation takes the numbers no individual video covers
    # (e.g. "Part 1-5" posted as part 5 goes to E05), or S00 when it adds nothing new
    compilations = sorted(
        (m for m in members if m['part'] and m['part'][0] < m['part'][1]),
        key=lambda m: (m['part'][1] - m['part'][0], _date_key(m))
    )
    for member in compilations:
        start, end = member['part']
        free = [n for n in range(start, end + 1) if n not in occupied]
        if len(free) == end - start + 1:
            place(member, start, end, 'multi-episodio')
        elif free and free[-1] - free[0] == len(free) - 1:
            place(member, free[0], free[-1], 'compilacao parcial')
        elif free and free[-1] == end:
            # "Parts 1-3" re-upload when only part 2 exists on its own: its new content is the tail
            tail = end
            while tail - 1 in free:
                tail -= 1
            place(member, tail, end, 'compilacao parcial')
        else:
            member['flags'].append('compilacao')
            specials.append(member)

    unnumbered = sorted([m for m in members if not m['part'] and 'season' not in m] + weak_duplicates,
                        key=_date_key)
    numbered = [m for m in members if m.get('season') == 1]
    for member in unnumbered:
        if member.get('full') and numbered:
            member['flags'].append('compilacao')
            specials.append(member)
            continue
        if not numbered:
            number = 1
            while number in occupied:
                number += 1
            place(member, number, number)
            continue
        earlier = [m for m in numbered if _date_key(m) <= _date_key(member)]
        after = max(earlier, key=_date_key)['episode_end'] if earlier else 0
        number = after + 1
        while number in occupied:
            number += 1
        place(member, number, number, 'inferido pela data')

    for index, member in enumerate(sorted(specials, key=_date_key), start=1):
        member.update(season=0, episode=index, episode_end=index)


# --------------------------------------------------------------------------- #
# Plan
# --------------------------------------------------------------------------- #

def episode_code(season: int, episode: int, episode_end: int) -> str:
    code = f"S{season:02d}E{episode:02d}"
    if episode_end != episode:
        code += f"-E{episode_end:02d}"
    return code


def target_relpath(show: str, member: dict) -> str:
    ext = os.path.splitext(member.get('file') or '')[1] or '.mp4'
    code = episode_code(member['season'], member['episode'], member['episode_end'])
    season_dir = f"Season {member['season']:02d}"
    return os.path.join(show, season_dir, f"{show} - {code} [{member['ytid']}]{ext}")


def dedupe_catalog(catalog: List[dict]) -> Tuple[Dict[str, dict], Dict[str, List[dict]]]:
    """
    Index catalog by YouTube ID. When one ID has several files (video re-downloaded after a
    title change), keep the one already in the library, else the most recently added one, and
    return the others as ignored.
    """
    by_id: Dict[str, List[dict]] = defaultdict(list)
    for entry in catalog:
        if entry.get('ytid'):
            by_id[entry['ytid']].append(entry)

    videos, ignored = {}, {}
    for ytid, entries in by_id.items():
        entries.sort(key=lambda e: (e.get('location') == 'library', e.get('addedAt') or '', e.get('ratingKey') or 0),
                     reverse=True)
        videos[ytid] = entries[0]
        if len(entries) > 1:
            ignored[ytid] = entries[1:]
            logging.warning(f"Duplicate YouTube ID {ytid}: keeping {entries[0].get('file')}")
    return videos, ignored


def story_playlists(state: Optional[dict], videos: Dict[str, dict]) -> List[List[str]]:
    """
    Catalog videos of each channel playlist small enough to be one story (state: playlists.json).
    Only videos of the playlist's own channel count: playlists also collect other channels' videos.
    """
    state = state or {}
    video_channels = state.get('video_channels') or {}
    result = []
    for channel_id, channel in sorted((state.get('channels') or {}).items()):
        for _, playlist in sorted((channel.get('playlists') or {}).items()):
            if playlist.get('count', 0) > MAX_STORY_PLAYLIST_ITEMS:
                continue
            members = [ytid for ytid in dict.fromkeys(playlist.get('items') or [])
                       if ytid in videos and video_channels.get(ytid) == channel_id]
            if len(members) >= 2:
                result.append(members)
    return result


def build_plan(catalog: List[dict], overrides: Optional[dict] = None,
               applied: Optional[dict] = None, extra_patterns: Optional[List[str]] = None,
               playlists: Optional[dict] = None) -> dict:
    """
    Build the reorganization plan from catalog entries.
    applied: previous state ({ytid: {'show': name, ...}}) used to keep show names stable.
    playlists: channel playlists from YouTube (playlists.json), an extra grouping signal.
    """
    overrides = overrides or {}
    applied = applied or {}
    extra_patterns = extra_patterns or []

    videos, ignored_duplicates = dedupe_catalog(catalog)
    parsed = {ytid: parse_description(video.get('summary', '')) for ytid, video in videos.items()}
    votes = collect_votes(videos, parsed, extra_patterns)
    forced_parts = overrides.get('parts') or {}
    show_overrides = overrides.get('show_names') or {}

    pairs = similar_pairs(videos, parsed, overrides, extra_patterns)
    series = []
    likely_parts = {ytid: part for ytid in videos if (part := decide_part(votes.get(ytid, [])).part)}
    for component in group_videos(videos, parsed, overrides, extra_patterns, pairs,
                                  story_playlists(playlists, videos), likely_parts):
        component_votes = {ytid: votes.get(ytid, []) for ytid in component}
        for ytid, part in thumb_part_votes([videos[ytid] for ytid in component]).items():
            others = component_votes[ytid]
            # The title is written for each video: a thumbnail that contradicts it was misread (9 as 6)
            if any(source == 'title' and not part[0] <= voted[1] <= part[1] for voted, _, source in others):
                continue
            # "6" on a video whose chapters or citations say parts 1-6: the last part of that compilation
            ranges = {voted for voted, _, _ in others if voted[0] < voted[1] == part[1]}
            if part[0] == part[1] and len(ranges) == 1:
                part = next(iter(ranges))
            component_votes[ytid] = others + [(part, WEIGHT_THUMB, 'thumb')]
        # "00:00 - Parte 1" chapters are often just sections of a standalone video; they only
        # count as a compilation range when other videos of the series carry real part numbers
        if not any(source != 'timestamps' for vs in component_votes.values() for _, _, source in vs):
            component_votes = {ytid: [v for v in vs if v[2] != 'timestamps'] for ytid, vs in component_votes.items()}

        members = []
        for ytid in component:
            video = videos[ytid]
            decision = decide_part(component_votes[ytid], forced_parts.get(ytid))
            flags = ['conflito'] if decision.conflict else []
            if ytid in ignored_duplicates:
                flags.append('id duplicado')
            members.append({
                'ytid': ytid,
                'title': video.get('title', ''),
                'channel': video.get('channel', ''),
                'date': video.get('date') or '',
                'file': video.get('file', ''),
                'part': decision.part,
                'part_source': decision.source,
                'part_strength': decision.strength,
                'full': is_full_story(video.get('title', '')),
                'votes': [[list(p), w, s] for p, w, s in decision.votes],
                'flags': flags,
            })
        assign_episodes(members)
        members.sort(key=lambda m: (m['season'] == 0, m['season'], m['episode'], _date_key(m)))
        series.append({'members': members, 'name_source': ''})

    for show in series:
        members = show['members']
        ids = [m['ytid'] for m in members]
        override = next((show_overrides[i] for i in ids if i in show_overrides), None)
        pinned = next((applied[i]['show'] for i in ids if applied.get(i, {}).get('show')), None)
        if override:
            name, source = override, 'override'
        elif pinned:
            name, source = pinned, 'estado'
        else:
            season_one = [m for m in members if m['season'] == 1]
            base = min(season_one, key=lambda m: m['episode']) if season_one else min(members, key=_date_key)
            name, source = clean_title(base['title'], base['channel'], extra_patterns), 'titulo'
        show['name'] = sanitize_folder_name(name)
        show['name_source'] = source
        show['channel'] = members[0]['channel']
        show['first_date'] = min(m['date'] for m in members)

    resolve_name_collisions(series)

    for show in series:
        for member in show['members']:
            member['show'] = show['name']
            member['code'] = episode_code(member['season'], member['episode'], member['episode_end'])
            member['target'] = target_relpath(show['name'], member)
            if member['part']:
                member['part'] = list(member['part'])

    series.sort(key=lambda s: s['name'].casefold())
    summary = summarize(series)
    summary['ignored_duplicate_files'] = sum(len(v) for v in ignored_duplicates.values())
    suggestions = merge_suggestions(series, pairs)
    summary['merge_suggestions'] = len(suggestions)
    return {'series': series, 'summary': summary, 'suggestions': suggestions,
            'ignored_duplicates': {k: [e.get('file') for e in v] for k, v in ignored_duplicates.items()}}


def merge_suggestions(series: List[dict], pairs: List[SimilarPair]) -> List[dict]:
    """
    Look-alike videos that ended up in different shows: evidence too weak to merge on its own.
    One row per pair of shows (its strongest pair of videos), with the overrides.yaml line that joins them.
    """
    member_of = {m['ytid']: m for show in series for m in show['members']}
    best: Dict[Tuple[str, str], SimilarPair] = {}
    for pair in pairs:
        shows = (member_of[pair.a]['show'], member_of[pair.b]['show'])
        if shows[0] == shows[1]:
            continue
        key = tuple(sorted(shows))
        rank = (pair.shared_chapters, pair.title_ratio)
        if key not in best or rank > (best[key].shared_chapters, best[key].title_ratio):
            best[key] = pair

    ordered = sorted(best.values(), key=lambda p: (-p.shared_chapters, -p.title_ratio, p.a, p.b))
    return [{
        'a': pair.a, 'b': pair.b,
        'channel': member_of[pair.a]['channel'],
        'title_a': member_of[pair.a]['title'], 'title_b': member_of[pair.b]['title'],
        'show_a': member_of[pair.a]['show'], 'show_b': member_of[pair.b]['show'],
        'title_similarity': round(pair.title_ratio, 2),
        'shared_chapters': pair.shared_chapters,
        'merge': f"- [{pair.a}, {pair.b}]",
    } for pair in ordered]


def resolve_name_collisions(series: List[dict]) -> None:
    """Disambiguate identical show names: keep the pinned/oldest, then '(Channel)', then '(2)'."""
    priority = {'override': 0, 'estado': 1, 'titulo': 2}
    by_name: Dict[str, List[dict]] = defaultdict(list)
    for show in series:
        by_name[show['name'].casefold()].append(show)

    for shows in by_name.values():
        if len(shows) < 2:
            continue
        shows.sort(key=lambda s: (priority[s['name_source']], s['first_date']))
        for show in shows[1:]:
            if show['channel']:
                show['name'] = sanitize_folder_name(f"{show['name']} ({show['channel']})")

    used: Set[str] = set()
    for show in sorted(series, key=lambda s: (priority[s['name_source']], s['first_date'])):
        name, counter = show['name'], 2
        while name.casefold() in used:
            name = sanitize_folder_name(f"{show['name']} ({counter})")
            counter += 1
        show['name'] = name
        used.add(name.casefold())


def summarize(series: List[dict]) -> dict:
    members = [m for s in series for m in s['members']]
    return {
        'videos': len(members),
        'series': len(series),
        'series_with_multiple_videos': sum(1 for s in series if len(s['members']) > 1),
        'multi_episode_files': sum(1 for m in members if m['season'] == 1 and m['episode_end'] != m['episode']),
        'specials': sum(1 for m in members if m['season'] == 0),
        'conflicts': sum(1 for m in members if 'conflito' in m['flags']),
        'inferred_by_date': sum(1 for m in members if 'inferido pela data' in m['flags']),
        'duplicates': sum(1 for m in members if 'duplicada' in m['flags']),
    }


SUGGESTION_CSV_FIELDS = ['channel', 'title_similarity', 'shared_chapters', 'title_a', 'title_b',
                         'show_a', 'show_b', 'merge']
PLAN_CSV_FIELDS = ['show', 'code', 'ytid', 'title', 'date', 'part', 'part_source', 'flags', 'channel', 'file', 'target']


def write_plan(plan: dict, state_dir: str) -> Tuple[str, str]:
    json_path = os.path.join(state_dir, 'plan.json')
    csv_path = os.path.join(state_dir, 'plan.csv')
    save_json(json_path, plan)
    with open(csv_path, 'w', encoding='utf-8-sig', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=PLAN_CSV_FIELDS, extrasaction='ignore')
        writer.writeheader()
        for show in plan['series']:
            for member in show['members']:
                row = dict(member)
                row['part'] = '-'.join(str(n) for n in dict.fromkeys(member['part'])) if member['part'] else ''
                row['flags'] = '; '.join(member['flags'])
                writer.writerow(row)
    # Always rewritten, so a stale list never outlives the plan it came from
    with open(os.path.join(state_dir, 'suggestions.csv'), 'w', encoding='utf-8-sig', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=SUGGESTION_CSV_FIELDS, extrasaction='ignore')
        writer.writeheader()
        writer.writerows(plan.get('suggestions') or [])
    return json_path, csv_path


def print_plan_summary(summary: dict) -> None:
    print("\n📋 Plan summary")
    print(f"   🎞️  Videos:                    {summary['videos']}")
    print(f"   📺 Series:                    {summary['series']} "
          f"({summary['series_with_multiple_videos']} with more than one video)")
    print(f"   🧩 Multi-episode files:       {summary['multi_episode_files']}")
    print(f"   ⭐ Specials (Season 00):      {summary['specials']} ({summary['duplicates']} duplicates)")
    print(f"   ⚠️  Conflicts:                 {summary['conflicts']}")
    print(f"   📅 Inferred by date:          {summary['inferred_by_date']}")
    print(f"   👯 Ignored duplicate files:   {summary.get('ignored_duplicate_files', 0)}")
    print(f"   🔎 Possible merges to review: {summary.get('merge_suggestions', 0)} (suggestions.csv)")


# --------------------------------------------------------------------------- #
# Plex: catalog and watch-state export (read-only)
# --------------------------------------------------------------------------- #

OWNER = '__owner__'


def connect_to_plex(config: dict):
    """Connect to Plex server using URL and token from config/.env."""
    from plexapi.server import PlexServer

    url, token = config['plex']['url'], config['plex']['token']
    if not url or not token:
        raise ValueError("Plex URL and token must be set in config.yaml or .env (PLEX_URL / PLEX_TOKEN)")
    logging.info(f"Connecting to Plex server at {url}")
    plex = PlexServer(url, token, timeout=120)
    logging.info(f"Connected to Plex server: {plex.friendlyName} ({plex.version})")
    return plex


def item_file(item) -> Optional[str]:
    if not item.media or not item.media[0].parts:
        return None
    return item.media[0].parts[0].file


def channel_from_path(path: str) -> str:
    """Channel is the basename part before the first ' - ' (yt-dlp template '%(channel)s - %(title)s [%(id)s]')."""
    base = os.path.basename(path)
    return base.split(' - ', 1)[0].strip() if ' - ' in base else ''


def item_date(item) -> str:
    value = getattr(item, 'originallyAvailableAt', None) or getattr(item, 'addedAt', None)
    return value.strftime('%Y-%m-%d') if value else ''


def plex_to_local(path: str, path_map: Dict[str, str]) -> str:
    """Translate a path seen by Plex into the local path (longest matching prefix wins)."""
    for prefix in sorted(path_map or {}, key=len, reverse=True):
        if path == prefix or path.startswith(prefix.rstrip('/') + '/'):
            return os.path.expanduser(path_map[prefix]) + path[len(prefix.rstrip('/')):]
    return path


def info_json_path(plex_path: str, config: dict) -> str:
    """yt-dlp .info.json next to the video, or in info_json_dir when configured."""
    base = os.path.splitext(os.path.basename(plex_path))[0] + '.info.json'
    if config.get('info_json_dir'):
        return os.path.join(os.path.expanduser(config['info_json_dir']), base)
    return os.path.join(os.path.dirname(plex_to_local(plex_path, config.get('path_map'))), base)


def channel_from_info_json(path: str) -> Optional[str]:
    try:
        with open(path, 'r', encoding='utf-8') as f:
            channel = json.load(f).get('channel')
        return channel.strip() if channel else None
    except (OSError, json.JSONDecodeError):
        return None


def catalog_entry(item, config: Optional[dict] = None, known_channels: Optional[Dict[str, str]] = None) -> Optional[dict]:
    """known_channels: {ytid: channel} already read from .info.json (avoids re-reading every file over NFS)."""
    path = item_file(item)
    ytid = extract_ytid_from_path(path or '')
    if not ytid:
        return None
    channel = (known_channels or {}).get(ytid)
    if channel is None and config is not None:
        channel = channel_from_info_json(info_json_path(path, config))
    added = getattr(item, 'addedAt', None)
    return {
        'ytid': ytid,
        'channel': channel or channel_from_path(path),
        'channel_source': 'info.json' if channel else 'filename',
        'title': item.title or '',
        'summary': item.summary or '',
        'date': item_date(item),
        'addedAt': added.isoformat() if added else '',
        'ratingKey': item.ratingKey,
        'thumb': item.thumb,
        'file': path,
    }


def build_catalog(section, config: Optional[dict] = None,
                  previous: Optional[List[dict]] = None) -> Tuple[List[dict], List[str]]:
    known_channels = {e['ytid']: e['channel'] for e in previous or [] if e.get('channel_source') == 'info.json'}
    entries, skipped = [], []
    for item in section.all():
        entry = catalog_entry(item, config, known_channels)
        if entry:
            entries.append(entry)
        else:
            skipped.append(item_file(item) or item.title)
            logging.warning(f"No YouTube ID in file path, skipping: {skipped[-1]}")
    return entries, skipped


# --------------------------------------------------------------------------- #
# Disk catalog: inbox folder + organized library, metadata from YouTube
# --------------------------------------------------------------------------- #

SUBTITLE_EXTENSIONS = ('.srt', '.vtt', '.ass')


def list_videos(directory: str, recursive: bool) -> List[str]:
    """Video files named '... [ytid].ext' (yt-dlp temp files like '.f137.mp4' or '.part' never match)."""
    if not directory or not os.path.isdir(directory):
        return []
    walker = os.walk(directory) if recursive else [(directory, [], os.listdir(directory))]
    videos = []
    for dirpath, _, filenames in walker:
        for filename in filenames:
            if is_os_junk(filename) or os.path.splitext(filename)[1].lower() not in VIDEO_EXTENSIONS:
                continue
            if FILE_YTID_RE.search(filename):
                videos.append(os.path.join(dirpath, filename))
    return sorted(videos)


_listdir_cache: Dict[str, List[str]] = {}


def clear_listdir_cache() -> None:
    _listdir_cache.clear()


def cached_listdir(directory: str) -> List[str]:
    """One listing per folder and run: the inbox holds thousands of files on a slow network share."""
    if directory not in _listdir_cache:
        try:
            _listdir_cache[directory] = os.listdir(directory)
        except OSError:
            _listdir_cache[directory] = []
    return _listdir_cache[directory]


NUMBERED_THUMB_SUFFIX_RE = re.compile(r'-\d+\.jpg')


def is_companion_name(name: str, video_base: str) -> bool:
    """'X [id].info.json', 'X [id].pt.srt', and the extra thumbnails 'X [id]-1.jpg', 'X [id]-2.jpg'..."""
    if not name.startswith(video_base):
        return False
    rest = name[len(video_base):]
    return rest.startswith('.') or bool(NUMBERED_THUMB_SUFFIX_RE.fullmatch(rest))


def video_sidecars(video: str) -> List[str]:
    """Files next to the video sharing its name: 'X [id].info.json', 'X [id].pt.srt', 'X [id].webp'..."""
    base = os.path.splitext(os.path.basename(video))[0]
    directory = os.path.dirname(video)
    # Only known companions: yt-dlp leftovers like '.f137.mp4.part', '.f140.m4a' or '.temp.mp4' stay put
    names = [os.path.join(directory, name) for name in cached_listdir(directory)
             if is_companion_name(name, base) and name != os.path.basename(video) and not is_os_junk(name)
             and name.lower().endswith(MANAGED_SIDECAR_SUFFIXES)]
    return sorted(path for path in names if os.path.exists(path))


def info_json_metadata(video: str) -> Optional[Dict[str, str]]:
    """Fallback metadata from the yt-dlp .info.json next to the video (same keys as the YouTube cache)."""
    path = os.path.splitext(video)[0] + '.info.json'
    try:
        with open(path, 'r', encoding='utf-8') as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError):
        return None
    upload_date = data.get('upload_date') or ''
    published = f"{upload_date[:4]}-{upload_date[4:6]}-{upload_date[6:8]}" if len(upload_date) == 8 else ''
    return {
        'title': data.get('title') or '',
        'channel_name': data.get('channel') or data.get('uploader') or '',
        'description': data.get('description') or '',
        'published_at': published,
    }


def load_metadata_cache(path: str) -> Dict[str, Dict[str, str]]:
    """
    YouTube metadata cache; an unreadable file (empty, truncated copy) is moved aside as
    '<name>.corrupt-<timestamp>' so the run continues with an empty cache instead of failing.
    """
    try:
        return load_json(path, {})
    except (json.JSONDecodeError, UnicodeDecodeError) as e:
        broken = f"{path}.corrupt-{datetime.now().strftime('%Y%m%d-%H%M%S')}"
        os.replace(path, broken)
        logging.warning(f"Metadata cache {path} is not valid JSON ({e}); moved to {broken}, starting empty")
        return {}


def make_youtube_metadata_fetcher(api_key: Optional[str], cache: Dict[str, Dict[str, str]]):
    """Same lookup as youtube_hydrator.py: cache first, then the YouTube Data API (results are cached)."""
    service_holder = {}

    def fetch(ytid: str) -> Optional[Dict[str, str]]:
        if ytid in cache:
            return cache[ytid]
        if not api_key:
            return None
        from youtube_hydrator import get_youtube_metadata
        if 'service' not in service_holder:
            from googleapiclient.discovery import build
            service_holder['service'] = build('youtube', 'v3', developerKey=api_key, cache_discovery=False)
        return get_youtube_metadata(service_holder['service'], ytid, cache)

    return fetch


def thumb_hash(path) -> Optional[str]:
    """
    Difference hash of an image (a path or a file object) as hex: one bit per pixel of a 16x16 grid, set when the pixel is
    brighter than its right neighbour. Survives resizing, recompression and a small badge.
    None when the file cannot be read or the picture is flat (nothing to compare).
    """
    from PIL import Image
    size = THUMB_HASH_SIZE
    try:
        with Image.open(path) as image:
            pixels = image.convert('L').resize((size + 1, size), Image.LANCZOS).tobytes()
    except Exception as e:   # missing, truncated, unknown format
        logging.debug(f"No thumbnail hash for {path}: {e}")
        return None
    bits = 0
    for row in range(size):
        offset = row * (size + 1)
        for column in range(size):
            bits = (bits << 1) | (pixels[offset + column] > pixels[offset + column + 1])
    detail = bin(bits).count('1')
    if not THUMB_MIN_DETAIL_BITS <= detail <= size * size - THUMB_MIN_DETAIL_BITS:
        return None
    return f"{bits:0{size * size // 4}x}"


def add_thumb_hashes(entries: List[dict], cache: Dict[str, dict]) -> int:
    """
    Set 'thumb_hash' on each catalog entry from the image next to its video. cache
    ({ytid: {size, mtime, hash}}, thumb_hashes.json) spares re-reading unchanged images; it is
    updated in place. Returns how many images were read.
    """
    computed = 0
    for entry in entries:
        image = sidecar_image(entry.get('file') or '')
        if not image:
            entry['thumb_hash'] = None
            continue
        stat = os.stat(image)
        cached = cache.get(entry['ytid']) or {}
        if cached.get('size') != stat.st_size or cached.get('mtime') != stat.st_mtime:
            # The YouTube history of the same cache entry is kept
            cached = dict(cached, size=stat.st_size, mtime=stat.st_mtime, hash=thumb_hash(image))
            cache[entry['ytid']] = cached
            computed += 1
        entry['thumb_hash'] = cached.get('hash')
    return computed


def thumb_numbers(texts: List[Tuple[str, float, float]], height: float) -> Set[Part]:
    """Large, confidently read numbers or ranges among OCR texts (text, confidence, text height in pixels)."""
    numbers = set()
    for text, confidence, text_height in texts or []:
        match = THUMB_PART_RE.fullmatch(text)
        if not match or confidence < THUMB_PART_MIN_CONFIDENCE or text_height < THUMB_PART_MIN_HEIGHT * height:
            continue
        start = int(match.group(1))
        end = int(match.group(2)) if match.group(2) else start
        if 0 < start <= end:
            numbers.add((start, end))
    return numbers


def read_thumb_part(path: str, ocr) -> Optional[Part]:
    """
    The part number drawn on a thumbnail, or None. ocr(image) returns (text, confidence, text height
    in pixels) for each text found. The picture is read twice, as it is and shrunk inside a white
    border: the single large number both readings agree on is the part. One reading alone misreads
    about 1 picture in 100 (measured on the real library); the two together misread none of 368.
    """
    from PIL import Image
    try:
        with Image.open(path) as image:
            picture = image.convert('RGB')
    except Exception as e:   # missing, truncated, unknown format
        logging.debug(f"No thumbnail part for {path}: {e}")
        return None
    first = thumb_numbers(ocr(picture), picture.size[1])
    if not first:
        return None
    width, height = THUMB_OCR_SIZE
    padded = Image.new('RGB', (width + 2 * THUMB_OCR_BORDER, height + 2 * THUMB_OCR_BORDER), 'white')
    padded.paste(picture.resize(THUMB_OCR_SIZE, Image.LANCZOS), (THUMB_OCR_BORDER, THUMB_OCR_BORDER))
    agreed = first & thumb_numbers(ocr(padded), height)
    return next(iter(agreed)) if len(agreed) == 1 else None


def make_thumb_ocr():
    """OCR engine for read_thumb_part, or None when rapidocr-onnxruntime is not installed (optional)."""
    try:
        import numpy
        from rapidocr_onnxruntime import RapidOCR
    except ImportError:
        return None
    engine = RapidOCR()

    def ocr(image) -> List[Tuple[str, float, float]]:
        result, _ = engine(numpy.ascontiguousarray(numpy.asarray(image)[:, :, ::-1]))   # RGB to BGR
        return [(text, float(confidence), max(point[1] for point in box) - min(point[1] for point in box))
                for box, text, confidence in result or []]

    return ocr


def thumbnail_images(video: str) -> List[str]:
    """Every picture of a video: the yt-dlp thumbnail and the later ones from YouTube ('-1.jpg', '-2.jpg'...)."""
    base = os.path.splitext(video)[0]
    images = [image] if (image := sidecar_image(video)) else []
    number = 1
    while os.path.exists(f"{base}-{number}.jpg"):
        images.append(f"{base}-{number}.jpg")
        number += 1
    return images


def add_thumb_parts(entries: List[dict], cache: Dict[str, dict], ocr) -> int:
    """
    Set 'thumb_part' ([start, end] or None) on each catalog entry: the part number drawn on its
    thumbnails. The number on the picture YouTube shows now (youtube_part, read by
    refresh_youtube_thumbs) comes first; otherwise the pictures on disk, which give None when they
    show different numbers. cache (thumb_hashes.json,
    {ytid: {'parts': {image suffix: {size, mtime, part}}}}) spares reading unchanged images again; it
    is updated in place. Without ocr only the cached readings are used. Returns how many images were read.
    """
    read = 0
    for entry in entries:
        video = entry.get('file') or ''
        base = os.path.splitext(video)[0]
        known = (cache.get(entry['ytid']) or {}).get('parts') or {}
        current, parts = {}, set()
        for image in thumbnail_images(video):
            suffix = image[len(base):]
            stat = os.stat(image)
            cached = known.get(suffix) or {}
            if cached.get('size') != stat.st_size or cached.get('mtime') != stat.st_mtime:
                if not ocr:
                    continue
                part = read_thumb_part(image, ocr)
                cached = {'size': stat.st_size, 'mtime': stat.st_mtime, 'part': list(part) if part else None}
                read += 1
            current[suffix] = cached
            if cached.get('part'):
                parts.add(tuple(cached['part']))
        if current or known:
            cache.setdefault(entry['ytid'], {})['parts'] = current
        current_on_youtube = (cache.get(entry['ytid']) or {}).get('youtube_part')
        entry['thumb_part'] = (list(current_on_youtube) if current_on_youtube
                               else list(next(iter(parts))) if len(parts) == 1 else None)
    return read


def fetch_youtube_thumb(ytid: str, quality: str = 'mqdefault') -> Optional[bytes]:
    """
    Current thumbnail of a video from YouTube's image host (no API key or quota); None when it is
    gone. 'mqdefault' (320x180) always exists for a live video, 'maxresdefault' (1280x720) often.
    """
    import requests
    response = requests.get(YOUTUBE_THUMB_URL.format(ytid=ytid, quality=quality), timeout=15)
    if response.status_code == 404:
        return None
    response.raise_for_status()
    return response.content


def save_youtube_thumb(entry: dict, data: bytes, now: datetime) -> Optional[str]:
    """
    Keep a thumbnail YouTube now shows next to the video, under the video's own name: '<video name>.jpg'
    when the video has no image yet, otherwise the first free '<video name>-1.jpg', '-2.jpg'... It is
    saved in full size when YouTube has it (data is the small version already downloaded). No existing
    image is ever replaced. The new file is a sidecar like the subtitles: apply moves it with the video.
    """
    base = os.path.splitext(entry['file'])[0]
    path = f"{base}.jpg"
    number = 0
    while sidecar_image(entry['file']) and (number == 0 or os.path.exists(path)):
        number += 1
        path = f"{base}-{number}.jpg"
    try:
        data = fetch_youtube_thumb(entry['ytid'], 'maxresdefault') or data
    except Exception as e:
        logging.debug(f"No full-size thumbnail for {entry['ytid']}: {describe_api_error(e)}")
    try:
        tmp = f"{path}.tmp"
        with open(tmp, 'wb') as f:
            f.write(data)
        os.replace(tmp, path)
    except OSError as e:
        logging.warning(f"Could not save the new thumbnail {path}: {e}")
        return None
    return path


def refresh_youtube_thumbs(entries: List[dict], cache: Dict[str, dict], fetch, now: datetime,
                           max_age_days: float, workers: int = YOUTUBE_THUMB_WORKERS, save=None,
                           ocr=None, checkpoint=None, checkpoint_every: int = 200) -> dict:
    """
    Channels replace the thumbnail of an old upload with the one of its re-upload, and the image on
    disk is the one from download day. Every max_age_days the current YouTube thumbnail of each
    video is hashed, and a picture not seen before (neither on disk nor earlier on YouTube) is added
    to the video's history in cache (youtube_hashes, youtube_checked) and handed to
    save(entry, data, now). Earlier pictures stay in the history. Sets 'thumb_hashes_youtube' on
    every entry. The first network error ends the run; unchecked videos are tried again next time.

    With ocr (see read_thumb_part) the part number drawn on the current picture is read too, in full
    size, into youtube_part: channels renumber thumbnails after the download ("5" becomes "1-5"), so
    the picture on disk goes out of date. A picture is read again only when its bytes changed
    (youtube_digest), and a video never read is due at once. checkpoint() is called every
    checkpoint_every readings so that a long first run is not lost if it is interrupted.
    """
    import hashlib
    from concurrent.futures import ThreadPoolExecutor
    from io import BytesIO
    stats = {'checked': 0, 'saved': 0, 'error': None}
    if ocr:
        stats['read'] = 0
    by_id = {entry['ytid']: entry for entry in entries}

    def is_due(ytid: str) -> bool:
        cached = cache.get(ytid) or {}
        checked = cached.get('youtube_checked')
        if not checked or now - datetime.fromisoformat(checked) >= timedelta(days=max_age_days):
            return True
        return bool(ocr) and 'youtube_part' not in cached

    def read_part(ytid: str, data: bytes) -> Optional[List[int]]:
        try:
            data = fetch(ytid, 'maxresdefault') or data
        except Exception as e:
            logging.debug(f"No full-size thumbnail for {ytid}: {describe_api_error(e)}")
        part = read_thumb_part(BytesIO(data), ocr)
        return list(part) if part else None

    def check(ytid: str):
        if stats['error']:
            return ytid, False, None, None
        try:
            data = fetch(ytid)
            return ytid, True, thumb_hash(BytesIO(data)) if data else None, data
        except Exception as e:
            stats['error'] = describe_api_error(e)
            return ytid, False, None, None

    due = [entry['ytid'] for entry in entries if is_due(entry['ytid'])] if max_age_days > 0 else []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for ytid, checked, value, data in pool.map(check, due):
            if not checked:
                continue
            cached = cache.setdefault(ytid, {})
            history = cached.setdefault('youtube_hashes', [])
            known = [seen for seen in [cached.get('hash'), *history] if seen]
            if value and all(bin(int(value, 16) ^ int(seen, 16)).count('1') > THUMB_SAME_DISTANCE
                             for seen in known):
                history.append(value)
                if save and save(by_id[ytid], data, now):
                    stats['saved'] += 1
            if ocr:
                digest = hashlib.sha1(data).hexdigest() if data else None
                if 'youtube_part' not in cached or digest != cached.get('youtube_digest'):
                    cached['youtube_part'] = read_part(ytid, data) if data else None
                    cached['youtube_digest'] = digest
                    stats['read'] += 1
                    if stats['read'] % checkpoint_every == 0:
                        logging.info(f"Read the part number on {stats['read']} of {len(due)} YouTube thumbnails")
                        if checkpoint:
                            checkpoint()
            cached['youtube_checked'] = now.isoformat()
            stats['checked'] += 1

    for entry in entries:
        entry['thumb_hashes_youtube'] = list((cache.get(entry['ytid']) or {}).get('youtube_hashes') or [])
    return stats


class YouTubePlaylistApi:
    """The three YouTube Data API reads behind refresh_playlists (1 quota unit per page of 50)."""

    def __init__(self, service):
        self.service = service

    def _pages(self, resource, **params) -> List[dict]:
        items, token = [], None
        while True:
            response = resource.list(maxResults=50, pageToken=token, **params).execute()
            items.extend(response.get('items') or [])
            token = response.get('nextPageToken')
            if not token:
                return items

    def video_channels(self, ytids: List[str]) -> Dict[str, str]:
        response = self.service.videos().list(part='snippet', id=','.join(ytids)).execute()
        return {item['id']: item['snippet']['channelId'] for item in response.get('items') or []}

    def channel_playlists(self, channel_id: str) -> List[dict]:
        return [{'id': item['id'], 'title': item['snippet'].get('title', ''),
                 'count': item['contentDetails'].get('itemCount', 0)}
                for item in self._pages(self.service.playlists(), part='snippet,contentDetails',
                                        channelId=channel_id)]

    def playlist_items(self, playlist_id: str) -> List[str]:
        return [item['contentDetails']['videoId']
                for item in self._pages(self.service.playlistItems(), part='contentDetails',
                                        playlistId=playlist_id)]


def describe_api_error(error: Exception) -> str:
    """Short reason without the request URL (which carries the API key)."""
    response = getattr(error, 'resp', None)
    if response is not None:
        return f"HTTP {response.status} {getattr(error, 'reason', '') or ''}".strip()
    return str(error)


def refresh_playlists(state: dict, ytids: List[str], api, now: datetime, max_age_hours: float) -> dict:
    """
    Update the playlist cache (playlists.json) in place:
      video_channels: {ytid: channel ID, '' when YouTube no longer has the video}
      channels: {channel ID: {fetched_at, playlists: {playlist ID: {title, count, items}}}}
    A channel is read again after max_age_hours, and then only playlists whose size changed are
    downloaded. The first API error ends the run and keeps what was already cached.
    """
    video_channels = state.setdefault('video_channels', {})
    channels = state.setdefault('channels', {})
    stats = {'videos_resolved': 0, 'channels_refreshed': 0, 'playlists_fetched': 0, 'error': None}
    try:
        unknown = [ytid for ytid in ytids if ytid not in video_channels]
        for start in range(0, len(unknown), YOUTUBE_ID_BATCH):
            batch = unknown[start:start + YOUTUBE_ID_BATCH]
            found = api.video_channels(batch)
            for ytid in batch:
                video_channels[ytid] = found.get(ytid, '')
            stats['videos_resolved'] += len(found)

        wanted = sorted({video_channels[ytid] for ytid in ytids if video_channels.get(ytid)})
        for channel_id in wanted:
            cached = channels.get(channel_id) or {}
            fetched_at = cached.get('fetched_at')
            if fetched_at and now - datetime.fromisoformat(fetched_at) < timedelta(hours=max_age_hours):
                continue
            old_playlists = cached.get('playlists') or {}
            playlists = {}
            for playlist in api.channel_playlists(channel_id):
                entry = {'title': playlist['title'], 'count': playlist['count'], 'items': []}
                old = old_playlists.get(playlist['id'])
                if old and old.get('count') == entry['count']:
                    entry['items'] = old.get('items') or []
                elif 2 <= entry['count'] <= MAX_STORY_PLAYLIST_ITEMS:
                    entry['items'] = api.playlist_items(playlist['id'])
                    stats['playlists_fetched'] += 1
                playlists[playlist['id']] = entry
            channels[channel_id] = {'fetched_at': now.isoformat(), 'playlists': playlists}
            stats['channels_refreshed'] += 1
    except Exception as e:  # quota, network: grouping carries on with the cached playlists
        stats['error'] = describe_api_error(e)
    return stats


def update_playlists(config: dict, ytids: List[str]) -> None:
    """Refresh <state_dir>/playlists.json from YouTube; skipped without an API key or with 0 hours."""
    max_age_hours = config.get('playlist_refresh_hours') or 0
    if not config.get('youtube_api_key') or max_age_hours <= 0:
        return
    path = os.path.join(config['state_dir'], 'playlists.json')
    state = load_json(path, {})
    from googleapiclient.discovery import build
    api = YouTubePlaylistApi(build('youtube', 'v3', developerKey=config['youtube_api_key'], cache_discovery=False))
    stats = refresh_playlists(state, ytids, api, datetime.now(), max_age_hours)
    if stats['videos_resolved'] or stats['channels_refreshed']:
        save_json(path, state)
    print(f"   🎵 Playlists: {stats['channels_refreshed']} channels refreshed, "
          f"{stats['playlists_fetched']} playlists downloaded")
    if stats['error']:
        logging.warning(f"Playlist refresh stopped ({stats['error']}); using the cached playlists")


def disk_catalog_entry(video: str, location: str, fetch_metadata) -> dict:
    ytid = extract_ytid_from_path(video)
    metadata, source = fetch_metadata(ytid), 'youtube'
    if not metadata:
        metadata, source = info_json_metadata(video), 'info.json'
    if not metadata:
        metadata, source = {}, 'filename'
    base = os.path.splitext(os.path.basename(video))[0]
    fallback_title = re.sub(r'\s*\[[A-Za-z0-9_-]{11}\]$', '', base)
    channel = metadata.get('channel_name') or channel_from_path(video)
    return {
        'ytid': ytid,
        'channel': channel,
        'channel_source': source,
        'title': metadata.get('title') or fallback_title,
        'summary': metadata.get('description', ''),
        'date': (metadata.get('published_at') or '')[:10],
        'addedAt': datetime.fromtimestamp(os.path.getmtime(video)).isoformat(),
        'location': location,
        'thumb': None,
        'file': video,
    }


def load_download_archive(path: Optional[str]) -> Optional[Set[str]]:
    """IDs of finished downloads from a yt-dlp --download-archive file ('youtube <id>' per line)."""
    if not path:
        return None
    with open(os.path.expanduser(path), 'r', encoding='utf-8') as f:
        return {parts[1] for parts in (line.split() for line in f) if len(parts) >= 2}


def build_disk_catalog(inbox_dir: Optional[str], target_root: str, fetch_metadata,
                       archive_ids: Optional[Set[str]] = None) -> Tuple[List[dict], List[str]]:
    """
    Catalog every video of the library tree and of the inbox (inbox: top level only).
    archive_ids: when given, inbox videos whose ID is not in the yt-dlp download archive are still
    downloading (or failed) and are skipped. Returns (entries, skipped inbox files).
    """
    entries = [disk_catalog_entry(video, 'library', fetch_metadata) for video in list_videos(target_root, True)]
    skipped = []
    for video in list_videos(inbox_dir, False):
        if archive_ids is not None and extract_ytid_from_path(video) not in archive_ids:
            skipped.append(video)
            continue
        entries.append(disk_catalog_entry(video, 'inbox', fetch_metadata))
    return entries, skipped


def plex_user_names(plex, users_setting) -> List[str]:
    """Other Plex users whose watch state must be migrated ('all' | [] | [names])."""
    if users_setting == 'all':
        return [user.title for user in plex.myPlexAccount().users()]
    return list(users_setting or [])


def watch_state_of_section(section, ids: Optional[Set[str]] = None) -> Dict[str, dict]:
    """{ytid: {'played': bool, 'offset': ms}} for items with any watch state."""
    items = section.searchEpisodes() if section.type == 'show' else section.all()
    state: Dict[str, dict] = {}
    for item in items:
        ytid = extract_ytid_from_path(item_file(item) or '')
        if not ytid or (ids is not None and ytid not in ids):
            continue
        played = bool(item.viewCount)
        offset = getattr(item, 'viewOffset', 0) or 0
        if not played and not offset:
            continue
        # A multi-episode file maps one ID to several episodes: keep the most advanced state
        previous = state.get(ytid, {'played': False, 'offset': 0})
        state[ytid] = {'played': played or previous['played'], 'offset': max(offset, previous['offset'])}
    return state


def export_watch(plex, library: str, users_setting, ids: Optional[Set[str]] = None) -> Dict[str, Dict[str, dict]]:
    """Export watch state of a library for the owner and every configured user."""
    result = {OWNER: watch_state_of_section(plex.library.section(library), ids)}
    for name in plex_user_names(plex, users_setting):
        try:
            user_server = plex.switchUser(name)
            result[name] = watch_state_of_section(user_server.library.section(library), ids)
        except Exception as e:
            logging.warning(f"Could not export watch state for user '{name}': {e}")
    return result


# --------------------------------------------------------------------------- #
# Apply: target tree (links, thumbs, posters)
# --------------------------------------------------------------------------- #

LINK_MODES = ('move', 'hardlink', 'symlink', 'copy')
MANAGED_SIDECAR_SUFFIXES = ('.jpg', '.jpeg', '.webp', '.png', '.srt', '.vtt', '.ass', '.info.json')
POSTER_SIZE = (1000, 1500)
POSTER_MAX_LINES = 5
POSTER_FONT_CANDIDATES = [
    'DejaVuSans-Bold.ttf',
    '/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf',
    '/usr/share/fonts/dejavu/DejaVuSans-Bold.ttf',
    '/System/Library/Fonts/Supplemental/Arial Bold.ttf',
    '/Library/Fonts/Arial Bold.ttf',
]
SERIES_ASSETS = ('poster.jpg', 'background.jpg')
# Created by macOS on network shares; never ours, only removed together with an orphan folder
def is_os_junk(name: str) -> bool:
    return name.startswith('._') or name in ('.DS_Store', 'Thumbs.db')


VIDEO_EXTENSIONS = {'.mp4', '.mkv', '.webm', '.avi', '.mov', '.m4v', '.ts'}


@dataclass
class Action:
    kind: str          # link | thumb | poster | background | remove | rmdir | error
    path: str
    detail: str = ''


@dataclass
class ApplyResult:
    actions: List[Action] = field(default_factory=list)
    planned: Set[str] = field(default_factory=set)   # paths that will exist after a real run
    new: List[str] = field(default_factory=list)
    moved: List[str] = field(default_factory=list)
    removed: List[str] = field(default_factory=list)
    applied: Dict[str, dict] = field(default_factory=dict)

    def add(self, kind: str, path: str, detail: str = '') -> None:
        self.actions.append(Action(kind, path, detail))

    def count(self, kind: str) -> int:
        return sum(1 for a in self.actions if a.kind == kind)


def is_inside(path: str, root: str) -> bool:
    path, root = os.path.realpath(path), os.path.realpath(root)
    return path == root or path.startswith(root.rstrip(os.sep) + os.sep)


def thumb_path_for(video_path: str) -> str:
    return os.path.splitext(video_path)[0] + '.jpg'


def same_file(a: str, b: str) -> bool:
    try:
        return os.path.samefile(a, b)
    except OSError:
        return False


def nearest_existing_dir(path: str) -> str:
    while not os.path.exists(path):
        parent = os.path.dirname(path)
        if parent == path:
            break
        path = parent
    return path


def validate_apply_config(config: dict, source_dirs: Set[str]) -> List[str]:
    """Return a list of fatal problems with the target configuration."""
    problems = []
    target_root = os.path.expanduser(config.get('target_root') or '')
    if not target_root:
        return ["target_root is not set in config.yaml"]
    if config.get('link_mode') not in LINK_MODES:
        problems.append(f"link_mode must be one of {LINK_MODES}")
    if config.get('link_mode') == 'move':
        # Library videos are their own source here; only the inbox must stay outside the library
        inbox = config.get('inbox_dir')
        if not inbox:
            problems.append("link_mode 'move' needs inbox_dir")
        elif is_inside(os.path.expanduser(inbox), target_root) or is_inside(target_root, os.path.expanduser(inbox)):
            problems.append(f"inbox_dir {inbox} overlaps target_root {target_root}")
        return problems
    for source_dir in source_dirs:
        if is_inside(target_root, source_dir) or is_inside(source_dir, target_root):
            problems.append(f"target_root {target_root} overlaps the source library folder {source_dir}")
    return problems


def target_writable_problem(target_root: str) -> Optional[str]:
    """Try to create and delete a file in target_root (or its nearest existing parent)."""
    directory = nearest_existing_dir(target_root)
    probe = os.path.join(directory, f".manhwa_organizer_write_test_{os.getpid()}")
    try:
        with open(probe, 'w') as f:
            f.write('ok')
        os.remove(probe)
        return None
    except OSError as e:
        return f"cannot write to {directory}: {e.strerror}"


def save_jpeg(data: bytes, path: str) -> None:
    """Convert any image to JPEG and write it atomically."""
    from io import BytesIO
    from PIL import Image

    image = Image.open(BytesIO(data)).convert('RGB')
    tmp = f"{path}.tmp"
    image.save(tmp, 'JPEG', quality=90)
    os.replace(tmp, path)


def load_poster_font(size: int):
    from PIL import ImageFont

    for candidate in POSTER_FONT_CANDIDATES:
        try:
            return ImageFont.truetype(candidate, size)
        except OSError:
            continue
    return ImageFont.load_default(size=size)


def wrap_text(draw, text: str, font, max_width: int) -> List[str]:
    """Greedy word wrap by rendered pixel width; very long words are split by characters."""
    lines: List[str] = []
    current = ''
    for word in text.split():
        candidate = f"{current} {word}".strip()
        if draw.textlength(candidate, font=font) <= max_width:
            current = candidate
            continue
        if current:
            lines.append(current)
        current = ''
        for char in word:
            if draw.textlength(current + char, font=font) > max_width and current:
                lines.append(current)
                current = ''
            current += char
    if current:
        lines.append(current)
    return lines


def fit_poster_text(draw, text: str, max_width: int, max_height: int):
    """Largest font size whose wrapped text fits in the box (at most POSTER_MAX_LINES lines)."""
    for size in range(96, 27, -4):
        font = load_poster_font(size)
        lines = wrap_text(draw, text, font, max_width)
        line_height = int(size * 1.2)
        if len(lines) <= POSTER_MAX_LINES and len(lines) * line_height <= max_height:
            return font, lines, line_height
    font = load_poster_font(28)
    lines = wrap_text(draw, text, font, max_width)
    if len(lines) > POSTER_MAX_LINES:
        lines = lines[:POSTER_MAX_LINES]
        lines[-1] = lines[-1].rstrip(' .') + '…'
    return font, lines, int(28 * 1.2)


def make_poster(thumb_path: str, title: str, out_path: str) -> None:
    """2:3 poster: blurred dark cover background, full-width 16:9 thumb, show name below."""
    from PIL import Image, ImageDraw, ImageEnhance, ImageFilter

    width, height = POSTER_SIZE
    thumb = Image.open(thumb_path).convert('RGB')

    scale = max(width / thumb.width, height / thumb.height)
    background = thumb.resize((round(thumb.width * scale) + 1, round(thumb.height * scale) + 1), Image.LANCZOS)
    left, top = (background.width - width) // 2, (background.height - height) // 2
    background = background.crop((left, top, left + width, top + height))
    background = background.filter(ImageFilter.GaussianBlur(40))
    background = ImageEnhance.Brightness(background).enhance(0.45)

    front_height = round(thumb.height * width / thumb.width)
    front = thumb.resize((width, front_height), Image.LANCZOS)
    front_top = round(height * 0.37 - front_height / 2)
    background.paste(front, (0, front_top))

    draw = ImageDraw.Draw(background)
    margin = 60
    text_top = front_top + front_height + 50
    font, lines, line_height = fit_poster_text(draw, title, width - 2 * margin, height - text_top - margin)
    y = text_top
    for line in lines:
        x = (width - draw.textlength(line, font=font)) / 2
        draw.text((x + 3, y + 3), line, font=font, fill=(0, 0, 0))
        draw.text((x, y), line, font=font, fill=(255, 255, 255))
        y += line_height

    tmp = f"{out_path}.tmp"
    background.save(tmp, 'JPEG', quality=90)
    os.replace(tmp, out_path)


SIDECAR_IMAGE_EXTENSIONS = ('.jpg', '.jpeg', '.webp', '.png')


def sidecar_image(source: str) -> Optional[str]:
    """Thumbnail written by yt-dlp next to the video (same name, image extension)."""
    base = os.path.splitext(source)[0]
    return next((base + ext for ext in SIDECAR_IMAGE_EXTENSIONS if os.path.exists(base + ext)), None)


def make_image_fetcher(connect_plex, catalog_by_id: Dict[str, dict], timeout: int = 30):
    """
    Episode thumb bytes: yt-dlp sidecar image first (the same file Plex shows), then the Plex
    thumb, then YouTube maxres/hq. connect_plex is called only if a sidecar is missing.
    """
    import requests
    plex_holder = {}

    def fetch(ytid: str, source: str = '') -> Optional[bytes]:
        sidecar = sidecar_image(source) if source else None
        if sidecar:
            with open(sidecar, 'rb') as f:
                return f.read()

        urls = []
        entry = catalog_by_id.get(ytid) or {}
        if entry.get('thumb'):
            if 'plex' not in plex_holder:
                plex_holder['plex'] = connect_plex()
            urls.append(plex_holder['plex'].url(entry['thumb'], includeToken=True))
        urls += [f"https://i.ytimg.com/vi/{ytid}/maxresdefault.jpg",
                 f"https://i.ytimg.com/vi/{ytid}/hqdefault.jpg"]
        for url in urls:
            try:
                response = requests.get(url, timeout=timeout)
                if response.ok and response.content:
                    return response.content
            except requests.RequestException as e:
                logging.debug(f"Thumb download failed for {ytid}: {e}")
        return None

    return fetch


def link_file(source: str, target: str, mode: str) -> None:
    if mode == 'hardlink':
        os.link(source, target)
    elif mode == 'symlink':
        os.symlink(source, target)
    else:
        import shutil
        shutil.copy2(source, target)


def link_is_current(source: str, target: str, mode: str) -> bool:
    if mode == 'symlink':
        return os.path.islink(target) and os.readlink(target) == source
    if mode == 'copy':
        return os.path.exists(target) and os.path.getsize(target) == os.path.getsize(source)
    return same_file(source, target)


def sidecar_destination(sidecar: str, video: str, target: str) -> str:
    """'X [id].pt.srt' next to video 'X [id].mp4' -> '<target base>.pt.srt'; images become the episode .jpg."""
    suffix = os.path.basename(sidecar)[len(os.path.splitext(os.path.basename(video))[0]):]
    if suffix.lower() in SIDECAR_IMAGE_EXTENSIONS:
        return thumb_path_for(target)
    return os.path.splitext(target)[0] + suffix


def move_file(source: str, destination: str) -> None:
    """Rename (same filesystem); non-JPEG images are converted to the JPEG destination."""
    if destination.endswith('.jpg') and os.path.splitext(source)[1].lower() not in ('.jpg', '.jpeg'):
        with open(source, 'rb') as f:
            save_jpeg(f.read(), destination)
        os.remove(source)
    else:
        os.rename(source, destination)


def move_sidecars(video: str, target: str, result: ApplyResult, dry_run: bool, drop_existing: bool = False) -> None:
    """
    Move the files that accompany a video (info.json, subtitles, thumbnail) next to its new name.
    drop_existing: delete a sidecar whose destination already exists (inbox twin adoption) instead of erroring.
    """
    for sidecar in video_sidecars(video):
        destination = sidecar_destination(sidecar, video, target)
        if os.path.exists(destination) or destination in result.planned:
            if drop_existing:
                result.add('remove', sidecar, 'already in library')
                if not dry_run:
                    os.remove(sidecar)
            else:
                result.add('error', sidecar, f"not moved, {destination} already exists")
            continue
        result.add('move', destination, sidecar)
        result.planned.add(destination)
        if not dry_run:
            move_file(sidecar, destination)


def remove_managed_file(path: str, target_root: str, result: ApplyResult, dry_run: bool, detail: str) -> None:
    """Delete a file we created; refuses anything outside target_root."""
    if not os.path.lexists(path):
        return
    if not is_inside(os.path.dirname(path), target_root):
        result.add('error', path, 'refusing to delete outside target_root')
        return
    result.add('remove', path, detail)
    if not dry_run:
        os.remove(path)


def rebuild_applied_from_tree(target_root: str) -> Dict[str, dict]:
    """Recover applied.json from the target tree ('<Show>/Season NN/<Show> - SxxEyy [ytid].ext')."""
    applied: Dict[str, dict] = {}
    if not os.path.isdir(target_root):
        return applied
    for dirpath, _, filenames in os.walk(target_root):
        for filename in filenames:
            if is_os_junk(filename) or os.path.splitext(filename)[1].lower() not in VIDEO_EXTENSIONS:
                continue
            ytid = extract_ytid_from_path(filename)
            if not ytid:
                continue
            target = os.path.relpath(os.path.join(dirpath, filename), target_root)
            if ytid in applied:
                logging.warning(f"{ytid} found twice in target tree: {applied[ytid]['target']} and {target}")
                continue
            applied[ytid] = {'show': target.split(os.sep, 1)[0], 'target': target}
    return applied


def load_applied(config: dict) -> Dict[str, dict]:
    """applied.json, or (empty state, e.g. a fresh volume) rebuilt from the existing target tree and saved."""
    path = os.path.join(config['state_dir'], 'applied.json')
    if os.path.exists(path):
        return load_json(path, {})
    applied = rebuild_applied_from_tree(os.path.expanduser(config['target_root'] or ''))
    if applied:
        save_json(path, applied)
        print(f"♻️  Rebuilt {path} from the target tree ({len(applied)} videos)")
    return applied


def plan_members(plan: dict) -> List[Tuple[dict, dict]]:
    return [(show, member) for show in plan['series'] for member in show['members']]


def apply_plan(plan: dict, config: dict, applied: Dict[str, dict], fetch_image,
               dry_run: bool = True, force_posters: bool = False) -> ApplyResult:
    """
    Build/update the target tree from the plan.
    link_mode 'move': videos (and their sidecars) are moved from the inbox, or renamed inside the library
    when their episode changes; inbox copies that are hardlinks of a library file are adopted (deleted
    once confirmed to be the same inode). Other modes link/copy and never touch the originals.
    applied: previous state {ytid: {'show', 'target', ...}}; returns the new one in result.applied.
    """
    result = ApplyResult()
    clear_listdir_cache()
    path_map = config.get('path_map') or {}
    mode = config.get('link_mode', 'hardlink')
    moving = mode == 'move'
    target_root = os.path.expanduser(config['target_root'])
    desired = {member['ytid']: (show, member) for show, member in plan_members(plan)}

    # 1. Videos that left the plan or changed place (move mode renames them in step 2; files of
    #    removed videos are already gone, cleanup_orphans drops what is left around them)
    for ytid, previous in applied.items():
        current = desired.get(ytid)
        if current and current[1]['target'] == previous.get('target'):
            continue
        (result.moved if current else result.removed).append(ytid)
        if moving:
            continue
        old_video = os.path.join(target_root, previous['target'])
        remove_managed_file(old_video, target_root, result, dry_run, f"{'moved' if current else 'removed'} {ytid}")
        remove_managed_file(thumb_path_for(old_video), target_root, result, dry_run, f"thumb of {ytid}")

    # 2. Videos and episode thumbs
    for ytid, (show, member) in desired.items():
        if ytid not in applied:
            result.new.append(ytid)
        source = plex_to_local(member['file'], path_map)
        target = os.path.join(target_root, member['target'])
        result.applied[ytid] = {'show': show['name'], 'season': member['season'], 'episode': member['episode'],
                                'episode_end': member['episode_end'], 'target': member['target']}

        if not os.path.exists(source):
            result.add('error', target, f"source missing: {source}")
            result.applied.pop(ytid)
            continue
        if moving and os.path.exists(target) and same_file(source, target):
            pass
        elif os.path.lexists(target):
            if moving or not link_is_current(source, target, mode):
                result.add('error', target, f"exists and is not {'the video' if moving else f'a {mode} of'} {source}")
        else:
            result.add('move' if moving else 'link', target, source)
            result.planned.add(target)
            try:
                if moving:
                    sidecars_first = video_sidecars(source)
                    if not dry_run:
                        os.makedirs(os.path.dirname(target), exist_ok=True)
                        os.rename(source, target)
                    for sidecar in sidecars_first:
                        destination = sidecar_destination(sidecar, source, target)
                        if os.path.exists(destination) or destination in result.planned:
                            result.add('error', sidecar, f"not moved, {destination} already exists")
                            continue
                        result.add('move', destination, sidecar)
                        result.planned.add(destination)
                        if not dry_run:
                            move_file(sidecar, destination)
                elif not dry_run:
                    os.makedirs(os.path.dirname(target), exist_ok=True)
                    link_file(source, target, mode)
            except OSError as e:
                result.add('error', target, f"{mode} failed: {e}")
                result.applied.pop(ytid)
                continue

        thumb = thumb_path_for(target)
        if not os.path.exists(thumb) and thumb not in result.planned:
            result.add('thumb', thumb, ytid)
            if not dry_run:
                try:
                    data = fetch_image(ytid, source)
                    if data:
                        save_jpeg(data, thumb)
                    else:
                        result.add('error', thumb, f"no thumbnail found for {ytid}")
                except (OSError, ValueError) as e:
                    result.add('error', thumb, f"thumbnail failed: {e}")

    # 2b. Inbox copies that are the same file as a library video (hardlink twins): adopt them
    if moving and config.get('inbox_dir'):
        adopt_inbox_twins(os.path.expanduser(config['inbox_dir']), target_root, desired, result, dry_run)

    # 3. Series poster (2:3) and background, from the first part's thumb
    for show in plan['series']:
        members = [m for m in show['members'] if m['ytid'] in result.applied]
        if not members:
            continue
        first = min(members, key=lambda m: (m['season'] == 0, m['episode']))
        first_thumb = thumb_path_for(os.path.join(target_root, first['target']))
        show_dir = os.path.join(target_root, show['name'])
        poster, background = os.path.join(show_dir, 'poster.jpg'), os.path.join(show_dir, 'background.jpg')

        try:
            if force_posters or not os.path.exists(poster):
                result.add('poster', poster, first['ytid'])
                if not dry_run and os.path.exists(first_thumb):
                    make_poster(first_thumb, show['name'], poster)
            if not os.path.exists(background):
                result.add('background', background, first['ytid'])
                if not dry_run and os.path.exists(first_thumb):
                    import shutil
                    shutil.copyfile(first_thumb, background)
        except (OSError, ValueError) as e:
            result.add('error', show_dir, f"poster/background failed: {e}")

    # 4. Show folders left without videos: drop our assets and empty folders
    if os.path.isdir(target_root):
        cleanup_orphans(target_root, result, dry_run)
    return result


def adopt_inbox_twins(inbox_dir: str, target_root: str, desired: Dict[str, Tuple[dict, dict]],
                      result: ApplyResult, dry_run: bool) -> None:
    """Delete inbox videos that are hardlinks of their library file (same inode), keeping their sidecars."""
    for video in list_videos(inbox_dir, False):
        ytid = extract_ytid_from_path(video)
        if ytid not in desired:
            continue
        target = os.path.join(target_root, desired[ytid][1]['target'])
        if not (os.path.exists(target) and same_file(video, target)):
            continue
        move_sidecars(video, target, result, dry_run, drop_existing=True)
        result.add('adopt', video, target)
        if not dry_run:
            os.remove(video)


def is_managed_sidecar(path: str) -> bool:
    return path.lower().endswith(MANAGED_SIDECAR_SUFFIXES)


def cleanup_orphans(target_root: str, result: ApplyResult, dry_run: bool) -> None:
    """Remove orphan sidecars (thumbs, subtitles, info.json), series assets and empty folders in target_root."""
    removed_paths = {a.path for a in result.actions if a.kind == 'remove'}
    moved_away = {a.detail for a in result.actions if a.kind == 'move'}
    created = {a.path for a in result.actions if a.kind in ('link', 'move')}

    def alive(path: str) -> bool:
        return (os.path.exists(path) and path not in removed_paths and path not in moved_away) or path in created

    for dirpath, dirnames, filenames in os.walk(target_root, topdown=False):
        if dirpath == target_root:
            continue
        junk = [os.path.join(dirpath, f) for f in filenames if is_os_junk(f)]
        files = [os.path.join(dirpath, f) for f in filenames if not is_os_junk(f)]
        videos = [f for f in files if os.path.splitext(f)[1].lower() in VIDEO_EXTENSIONS and alive(f)]
        video_bases = [os.path.splitext(v)[0] for v in videos]
        for path in files:
            if (path in removed_paths or path in moved_away or os.path.basename(path) in SERIES_ASSETS
                    or os.path.splitext(path)[1].lower() in VIDEO_EXTENSIONS or not is_managed_sidecar(path)):
                continue
            if not any(is_companion_name(path, base) for base in video_bases):
                remove_managed_file(path, target_root, result, dry_run, 'orphan sidecar')

        subdirs_alive = any(os.path.isdir(os.path.join(dirpath, d)) and
                            os.path.join(dirpath, d) not in {a.path for a in result.actions if a.kind == 'rmdir'}
                            for d in dirnames)
        if videos or subdirs_alive:
            continue
        for asset in SERIES_ASSETS:
            asset_path = os.path.join(dirpath, asset)
            if asset_path in files and asset_path not in removed_paths:
                remove_managed_file(asset_path, target_root, result, dry_run, 'orphan series asset')
        gone = {a.path for a in result.actions if a.kind == 'remove'} | moved_away
        leftovers = [f for f in files if f not in gone]
        if leftovers:
            result.add('error', dirpath, f"not removed, unknown files: {[os.path.basename(f) for f in leftovers]}")
            continue
        for path in junk:
            remove_managed_file(path, target_root, result, dry_run, 'os junk')
        result.add('rmdir', dirpath)
        if not dry_run:
            os.rmdir(dirpath)


def print_apply_report(result: ApplyResult, dry_run: bool, report_path: Optional[str]) -> None:
    title = "🧪 DRY RUN: nothing was changed" if dry_run else "✅ Apply finished"
    print(f"\n{title}")
    labels = [('link', '🔗 Video links'), ('move', '🚚 Moved files'), ('adopt', '🤝 Inbox twins adopted'),
              ('thumb', '🖼️  Episode thumbs'), ('poster', '🎨 Posters'),
              ('background', '🌄 Backgrounds'), ('remove', '🗑️  Removed files'), ('rmdir', '📁 Removed folders'),
              ('error', '❌ Errors')]
    for kind, label in labels:
        print(f"   {label + ':':22} {result.count(kind)}")
    print(f"   🆕 New videos:          {len(result.new)}")
    print(f"   🔀 Moved videos:        {len(result.moved)}")
    print(f"   ➖ Removed videos:      {len(result.removed)}")
    for action in [a for a in result.actions if a.kind == 'error'][:10]:
        print(f"   ❌ {action.path}: {action.detail}")
    if report_path:
        with open(report_path, 'w', encoding='utf-8') as f:
            for action in result.actions:
                f.write(f"{action.kind}\t{action.path}\t{action.detail}\n")
        print(f"\n📝 Full action list: {report_path}")


# --------------------------------------------------------------------------- #
# Refresh: scan target library, write metadata, restore watch state
# --------------------------------------------------------------------------- #

SCAN_POLL_SECONDS = 10


def local_to_plex(path: str, path_map: Dict[str, str]) -> str:
    """Inverse of plex_to_local (longest matching local prefix wins)."""
    pairs = sorted(((os.path.expanduser(local).rstrip('/'), prefix.rstrip('/'))
                    for prefix, local in (path_map or {}).items()), key=lambda p: len(p[0]), reverse=True)
    for local, prefix in pairs:
        if path == local or path.startswith(local + '/'):
            return prefix + path[len(local):]
    return path


def expected_plex_paths(applied: Dict[str, dict], ids: Set[str], config: dict) -> Dict[str, str]:
    target_root = os.path.expanduser(config['target_root'])
    return {ytid: local_to_plex(os.path.join(target_root, applied[ytid]['target']), config.get('path_map'))
            for ytid in ids if ytid in applied}


def select_refresh_ids(applied: Dict[str, dict], last_apply: dict, all_ids: bool,
                       only: Optional[List[str]]) -> Set[str]:
    """--all: everything applied; --only: whole series of the given IDs; default: last apply's new+moved."""
    if all_ids:
        return set(applied)
    if only:
        shows = {applied[ytid]['show'] for ytid in only if ytid in applied}
        return {ytid for ytid, entry in applied.items() if entry['show'] in shows}
    return set(last_apply.get('new', [])) | set(last_apply.get('moved', []))


def index_episodes_by_path(section) -> Dict[str, list]:
    index: Dict[str, list] = defaultdict(list)
    for episode in section.searchEpisodes():
        # Unset fields (e.g. no date yet) would otherwise trigger one full reload request per episode
        episode._autoReload = False
        path = item_file(episode)
        if path:
            index[path].append(episode)
    return index


def wait_for_episodes(section, expected: Dict[str, str], timeout_seconds: float, interval: float = SCAN_POLL_SECONDS,
                      sleep=None, clock=None) -> Tuple[Dict[str, list], Set[str]]:
    """Poll until every expected ID exists as episode(s) at its expected path, or timeout."""
    import time
    sleep = sleep or time.sleep
    clock = clock or time.monotonic
    deadline = clock() + timeout_seconds
    while True:
        index = index_episodes_by_path(section)
        found = {ytid: index[path] for ytid, path in expected.items() if path in index}
        missing = set(expected) - set(found)
        if not missing or clock() >= deadline:
            return found, missing
        logging.info(f"Waiting for Plex to scan {len(missing)} episode(s)...")
        sleep(interval)


def episode_title(season: int, index: int, part: Optional[List[int]]) -> str:
    """'Parte N' (the show name already carries the story title); specials show their part range."""
    if season != 0:
        return f"Parte {index}"
    if part and part[0] != part[1]:
        return f"Partes {part[0]}-{part[1]}"
    if part:
        return f"Parte {part[0]}"
    return f"Especial {index}"


def episode_metadata(entry: dict, episode, part: Optional[List[int]] = None) -> Dict[str, str]:
    return {
        'title': episode_title(episode.seasonNumber, episode.index, part),
        'summary': entry.get('summary', ''),
        'date': entry.get('date', ''),
    }


def metadata_is_current(episode, metadata: Dict[str, str]) -> bool:
    current_date = episode.originallyAvailableAt.strftime('%Y-%m-%d') if episode.originallyAvailableAt else ''
    return (episode.title == metadata['title'] and (episode.summary or '') == metadata['summary']
            and current_date == metadata['date'])


def write_episode_metadata(episode, metadata: Dict[str, str]) -> None:
    edits = {'title.value': metadata['title'], 'title.locked': 1,
             'summary.value': metadata['summary'], 'summary.locked': 1}
    if metadata['date']:
        edits.update({'originallyAvailableAt.value': metadata['date'], 'originallyAvailableAt.locked': 1})
    episode.edit(**edits)


def write_show_metadata(plex, found: Dict[str, list], applied: Dict[str, dict], show_channels: Dict[str, str],
                        dry_run: bool, refresh_artwork: bool = False,
                        shows_by_key: Optional[Dict[int, object]] = None) -> Tuple[int, int, List[str]]:
    """
    Force and lock the planned show name (the series scanner mangles folder names: '0.01%' -> '0 01%')
    and the YouTube channel as Studio. With refresh_artwork, shows still without poster get a metadata
    refresh so the Local Media Assets agent picks up poster.jpg/background.jpg (Plex also does this on
    its own in the background, slowly, after a big scan).
    Returns (shows edited, shows refreshed for artwork, errors).
    """
    show_keys: Dict[str, Set[int]] = defaultdict(set)
    for ytid, episodes in found.items():
        for episode in episodes:
            show_keys[applied[ytid]['show']].add(episode.grandparentRatingKey)

    edited, refreshed, errors = 0, 0, []
    for name, keys in sorted(show_keys.items()):
        channel = show_channels.get(name, '')
        for key in keys:
            try:
                show = (shows_by_key or {}).get(key) or plex.fetchItem(key)
                edits = {}
                if show.title != name:
                    edits.update({'title.value': name, 'title.locked': 1})
                if channel and (show.studio or '') != channel:
                    edits.update({'studio.value': channel, 'studio.locked': 1})
                if edits:
                    edited += 1
                    if not dry_run:
                        show.edit(**edits)
                if refresh_artwork and not show.thumb:
                    refreshed += 1
                    if not dry_run:
                        show.refresh()
            except Exception as e:
                errors.append(f"show '{name}': {e}")
    return edited, refreshed, errors


def restore_watch_state(server, found: Dict[str, list], state: Dict[str, dict], dry_run: bool,
                        refetch: bool = True) -> Dict[str, int]:
    """
    Mark played / set progress as one user. found maps ytid -> episodes; other users must refetch them
    (watch state is per user), the owner can use the scanned objects as they are.
    """
    counts = {'played': 0, 'progress': 0, 'already': 0}
    for ytid, watch in state.items():
        if ytid not in found:
            continue
        episodes = [server.fetchItem(ep.ratingKey) for ep in found[ytid]] if refetch else found[ytid]
        if watch.get('played'):
            pending = [ep for ep in episodes if not ep.isPlayed]
            if not pending:
                counts['already'] += 1
                continue
            counts['played'] += 1
            if not dry_run:
                for episode in pending:
                    episode.markPlayed()
        elif watch.get('offset'):
            episode = episodes[0]
            if (getattr(episode, 'viewOffset', 0) or 0) == watch['offset']:
                counts['already'] += 1
                continue
            counts['progress'] += 1
            if not dry_run:
                episode.updateProgress(watch['offset'], state='stopped')
    return counts


def show_scan_paths(applied: Dict[str, dict], ids: Set[str], config: dict) -> List[str]:
    """Plex paths of the show folders containing the given IDs."""
    target_root = os.path.expanduser(config['target_root'])
    shows = sorted({applied[ytid]['show'] for ytid in ids if ytid in applied})
    return [local_to_plex(os.path.join(target_root, show), config.get('path_map')) for show in shows]


def refresh_library(plex, config: dict, applied: Dict[str, dict], catalog_by_id: Dict[str, dict],
                    watch: Dict[str, Dict[str, dict]], ids: Set[str], dry_run: bool = True,
                    sleep=None, clock=None, scan_paths: Optional[List[str]] = None,
                    parts: Optional[Dict[str, List[int]]] = None,
                    show_channels: Optional[Dict[str, str]] = None, refresh_artwork: bool = False) -> dict:
    """scan_paths: scan only these folders (None = whole library). parts: {ytid: [start, end]} from the plan."""
    section = plex.library.section(config['target_library'])
    expected = expected_plex_paths(applied, ids, config)

    if dry_run:
        found, missing = wait_for_episodes(section, expected, 0, sleep=sleep, clock=clock)
    else:
        if scan_paths is None:
            logging.info(f"Scanning library {section.title}...")
            section.update()
        else:
            for path in scan_paths:
                logging.info(f"Scanning {path}")
                section.update(path=path)
        timeout = float(config.get('scan_timeout_minutes', 30)) * 60
        found, missing = wait_for_episodes(section, expected, timeout, sleep=sleep, clock=clock)

    metadata_pending, metadata_errors = 0, []
    for ytid, episodes in found.items():
        for episode in episodes:
            metadata = episode_metadata(catalog_by_id.get(ytid, {}), episode, (parts or {}).get(ytid))
            if metadata_is_current(episode, metadata):
                continue
            metadata_pending += 1
            if not dry_run:
                try:
                    write_episode_metadata(episode, metadata)
                except Exception as e:
                    metadata_errors.append(f"{ytid}: {e}")

    try:
        shows_by_key = {show.ratingKey: show for show in section.search(libtype='show')}
    except Exception as e:
        logging.warning(f"Could not list shows at once, fetching one by one: {e}")
        shows_by_key = {}
    shows_pending, shows_refreshed, show_errors = write_show_metadata(plex, found, applied, show_channels or {},
                                                                      dry_run, refresh_artwork, shows_by_key)
    metadata_errors += show_errors

    watch_counts = {}
    for user, state in watch.items():
        try:
            server = plex if user == OWNER else plex.switchUser(user)
            watch_counts[user] = restore_watch_state(server, found, {k: v for k, v in state.items() if k in ids},
                                                     dry_run, refetch=user != OWNER)
        except Exception as e:
            logging.warning(f"Could not restore watch state for user '{user}': {e}")
            watch_counts[user] = {'error': str(e)}

    trash_emptied = False
    if not dry_run and not missing:
        section.emptyTrash()
        trash_emptied = True

    return {'expected': len(expected), 'found': len(found), 'missing': sorted(missing),
            'metadata_pending': metadata_pending, 'metadata_errors': metadata_errors,
            'show_titles_pending': shows_pending, 'shows_refreshed': shows_refreshed,
            'watch': watch_counts, 'trash_emptied': trash_emptied}


def print_refresh_report(report: dict, dry_run: bool) -> None:
    print(f"\n{'🧪 DRY RUN: nothing was changed' if dry_run else '✅ Refresh finished'}")
    print(f"   📺 Episodes expected:     {report['expected']}")
    print(f"   🔎 Found in Plex:         {report['found']}")
    print(f"   ⏳ Missing:               {len(report['missing'])}")
    verb = 'to write' if dry_run else 'written'
    print(f"   📝 Metadata {verb}:      {report['metadata_pending']}")
    print(f"   🏷️  Shows title/studio {verb}: {report['show_titles_pending']}")
    print(f"   🖼️  Shows {'to refresh' if dry_run else 'refreshed'} for poster: {report['shows_refreshed']}")
    for user, counts in report['watch'].items():
        label = 'owner' if user == OWNER else user
        if 'error' in counts:
            print(f"   👤 {label}: ❌ {counts['error']}")
        else:
            print(f"   👤 {label}: {counts['played']} played, {counts['progress']} in progress, "
                  f"{counts['already']} already restored")
    if report['trash_emptied']:
        print("   🗑️  Library trash emptied")
    for error in report['metadata_errors'][:10]:
        print(f"   ❌ {error}")
    if report['missing']:
        print(f"   ⏳ Missing IDs (first 10): {report['missing'][:10]}")


# --------------------------------------------------------------------------- #
# Sync helpers
# --------------------------------------------------------------------------- #

def diff_plan(plan: dict, applied: Dict[str, dict]) -> Tuple[List[str], List[str], List[str]]:
    """(new, moved, removed) video IDs between the plan and what is already applied."""
    desired = {member['ytid']: member['target'] for _, member in plan_members(plan)}
    new = sorted(ytid for ytid in desired if ytid not in applied)
    moved = sorted(ytid for ytid in desired if ytid in applied and applied[ytid].get('target') != desired[ytid])
    removed = sorted(ytid for ytid in applied if ytid not in desired)
    return new, moved, removed


def filter_watch(watch: Dict[str, Dict[str, dict]], ids: Set[str]) -> Dict[str, Dict[str, dict]]:
    return {user: {k: v for k, v in state.items() if k in ids} for user, state in watch.items()}


def forward_watch_changes(old_watch: Dict[str, Dict[str, dict]], new_watch: Dict[str, Dict[str, dict]],
                          ids: Set[str]) -> Dict[str, Dict[str, dict]]:
    """
    Watch progress made in the old library after migration, to carry into the new one. Forward only:
    played wins, a larger offset wins; nothing is ever unmarked or rewound in the new library.
    """
    changes: Dict[str, Dict[str, dict]] = {}
    for user, old_state in old_watch.items():
        new_state = new_watch.get(user, {})
        for ytid, old in old_state.items():
            if ytid not in ids:
                continue
            new = new_state.get(ytid, {'played': False, 'offset': 0})
            if new['played']:
                continue
            if old['played']:
                change = {'played': True, 'offset': 0}
            elif old['offset'] > new['offset']:
                change = {'played': False, 'offset': old['offset']}
            else:
                continue
            changes.setdefault(user, {})[ytid] = change
    return changes


def push_watch_forward(plex, config: dict, applied: Dict[str, dict], changes: Dict[str, Dict[str, dict]],
                       dry_run: bool = True) -> Dict[str, dict]:
    """Apply forward_watch_changes to the target library episodes (all episodes of multi-episode files)."""
    ids = {ytid for state in changes.values() for ytid in state}
    if not ids:
        return {}
    section = plex.library.section(config['target_library'])
    expected = expected_plex_paths(applied, ids, config)
    index = index_episodes_by_path(section)
    found = {ytid: index[path] for ytid, path in expected.items() if path in index}
    counts: Dict[str, dict] = {}
    for user, state in changes.items():
        try:
            server = plex if user == OWNER else plex.switchUser(user)
            counts[user] = restore_watch_state(server, found, state, dry_run, refetch=user != OWNER)
        except Exception as e:
            logging.warning(f"Could not forward watch state for user '{user}': {e}")
            counts[user] = {'error': str(e)}
    return counts


def print_watch_forward(changes: Dict[str, Dict[str, dict]], counts: Dict[str, dict], dry_run: bool) -> None:
    print(f"\n👁️  Watch progress from the old library ({'dry run' if dry_run else 'applied'}):")
    if not any(changes.values()):
        print("   ✅ Nothing new")
        return
    for user, counted in counts.items():
        label = 'owner' if user == OWNER else user
        if 'error' in counted:
            print(f"   👤 {label}: ❌ {counted['error']}")
        else:
            print(f"   👤 {label}: {counted['played']} to played, {counted['progress']} progress advanced, "
                  f"{counted['already']} already up to date")


def merge_watch(*exports: Dict[str, Dict[str, dict]]) -> Dict[str, Dict[str, dict]]:
    merged: Dict[str, Dict[str, dict]] = {}
    for export in exports:
        for user, state in export.items():
            merged.setdefault(user, {}).update(state)
    return merged


# --------------------------------------------------------------------------- #
# Channel collections
# --------------------------------------------------------------------------- #

def ensure_channel_collections(section, channels: Set[str], dry_run: bool = True) -> Tuple[List[str], int, List[str]]:
    """One smart collection of shows per channel (Studio is exactly the channel). Existing ones are kept."""
    existing = {collection.title for collection in section.collections()}
    created, errors = [], []
    for channel in sorted(c for c in channels if c):
        if channel in existing:
            continue
        created.append(channel)
        if not dry_run:
            try:
                section.createCollection(title=channel, smart=True, libtype='show',
                                         filters={'studio==': channel}, sort='titleSort:asc')
            except Exception as e:
                errors.append(f"{channel}: {e}")
    return created, len(channels & existing), errors


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #

def cmd_catalog(args, config: dict) -> int:
    if config.get('inbox_dir'):
        return catalog_from_disk(config, dry_run=getattr(args, 'dry_run', False))
    plex = connect_to_plex(config)
    section = plex.library.section(config['source_library'])
    print(f"\n📚 Reading library: {section.title} ({section.type}, {section.totalSize} items)")

    path = os.path.join(config['state_dir'], 'catalog.json')
    entries, skipped = build_catalog(section, config, load_json(path, []))
    save_json(path, entries)

    channels = {e['channel'] for e in entries}
    print(f"   🎞️  Videos with YouTube ID: {len(entries)}")
    print(f"   📡 Channels:               {len(channels)}")
    print(f"   ⏭️  Skipped (no ID):        {len(skipped)}")
    from_filename = sum(1 for e in entries if e['channel_source'] == 'filename')
    print(f"   🏷️  Channel from filename:  {from_filename} (no .info.json found)")
    print(f"\n💾 Saved {path}")
    return 0


def catalog_from_disk(config: dict, dry_run: bool = False) -> int:
    """Catalog the library tree and the inbox; metadata from the YouTube cache/API like youtube_hydrator.py."""
    state_dir = config['state_dir']
    inbox_dir = os.path.expanduser(config['inbox_dir'])
    target_root = os.path.expanduser(config['target_root'])
    if not os.path.isdir(inbox_dir):
        print(f"❌ Error: inbox_dir {inbox_dir} does not exist")
        return 1
    cache_path = os.path.expanduser(config.get('metadata_cache') or os.path.join(state_dir, 'youtube_metadata_cache.json'))
    cache = load_metadata_cache(cache_path)
    cached_before = len(cache)
    fetch = make_youtube_metadata_fetcher(config.get('youtube_api_key'), cache)

    archive_name = config.get('download_archive')   # file name inside inbox_dir
    archive_ids = load_download_archive(os.path.join(inbox_dir, archive_name) if archive_name else None)

    print(f"\n📚 Reading videos: library {target_root}, inbox {inbox_dir}")
    entries, skipped = build_disk_catalog(inbox_dir, target_root, fetch, archive_ids)
    if len(cache) != cached_before:
        save_json(cache_path, cache)
    thumbs_path = os.path.join(state_dir, 'thumb_hashes.json')
    thumb_cache = load_json(thumbs_path, {})
    thumbs_read = add_thumb_hashes(entries, thumb_cache)
    # A dry run writes nothing next to the videos, so it only uses the thumbnails already known
    thumb_ocr = make_thumb_ocr() if config.get('thumb_ocr') else None
    if config.get('thumb_ocr') and not thumb_ocr:
        logging.warning("thumb_ocr is on but rapidocr-onnxruntime is not installed: only thumbnails read before count")
    youtube_thumbs = refresh_youtube_thumbs(entries, thumb_cache, fetch_youtube_thumb, datetime.now(),
                                            0 if dry_run else config.get('thumb_refresh_days') or 0,
                                            save=save_youtube_thumb, ocr=thumb_ocr,
                                            checkpoint=lambda: save_json(thumbs_path, thumb_cache))
    parts_read = add_thumb_parts(entries, thumb_cache, thumb_ocr) if config.get('thumb_ocr') else 0
    if thumbs_read or youtube_thumbs['checked'] or parts_read:
        save_json(thumbs_path, thumb_cache)
    path = os.path.join(state_dir, 'catalog.json')
    save_json(path, entries)

    sources = defaultdict(int)
    for entry in entries:
        sources[entry['channel_source']] += 1
    print(f"   🎞️  Library videos:         {sum(1 for e in entries if e['location'] == 'library')}")
    print(f"   📥 Inbox videos:           {sum(1 for e in entries if e['location'] == 'inbox')}")
    if archive_ids is not None:
        print(f"   ⏳ Inbox not in archive:   {len(skipped)} (still downloading or failed, skipped)")
    print(f"   📡 Channels:               {len({e['channel'] for e in entries})}")
    print(f"   🌐 Metadata: YouTube {sources['youtube']} ({len(cache) - cached_before} API calls), "
          f".info.json {sources['info.json']}, filename only {sources['filename']}")
    print(f"   🖼️  Thumbnails: {sum(1 for e in entries if e.get('thumb_hash'))} hashed ({thumbs_read} read now), "
          f"{youtube_thumbs['checked']} checked on YouTube, {youtube_thumbs['saved']} new saved")
    print(f"   🔢 Part numbers on thumbnails: {sum(1 for e in entries if e.get('thumb_part'))} "
          f"({parts_read} local images and {youtube_thumbs.get('read', 0)} YouTube thumbnails read now)")
    if youtube_thumbs['error']:
        logging.warning(f"YouTube thumbnail refresh stopped ({youtube_thumbs['error']}); retried on the next run")
    if not config.get('youtube_api_key'):
        print("   ⚠️  No YOUTUBE_API_KEY: only cached metadata and .info.json are used")
    update_playlists(config, [entry['ytid'] for entry in entries if entry.get('ytid')])
    print(f"\n💾 Saved {path}")
    return 0


def cmd_export_watch(args, config: dict) -> int:
    plex = connect_to_plex(config)
    library = config['target_library'] if args.library == 'target' else config['source_library']
    watch = export_watch(plex, library, config.get('users'))
    path = args.output or os.path.join(config['state_dir'], 'watch.json')
    save_json(path, watch)
    backup = os.path.join(config['state_dir'], 'backups',
                          f"watch-{args.library}-{datetime.now().strftime('%Y%m%d-%H%M%S')}.json")
    save_json(backup, watch)

    print(f"\n👁️  Watch state exported from library: {library}")
    for user, state in watch.items():
        played = sum(1 for s in state.values() if s['played'])
        label = 'owner' if user == OWNER else user
        print(f"   👤 {label}: {played} played, {len(state) - played} in progress")
    print(f"\n💾 Saved {path}")
    print(f"🛟 Backup {backup}")
    return 0


def cmd_plan(args, config: dict) -> int:
    state_dir = config['state_dir']
    catalog_path = args.catalog or os.path.join(state_dir, 'catalog.json')
    if not os.path.exists(catalog_path):
        print(f"❌ Error: catalog not found at {catalog_path} (run 'catalog' first)")
        return 1

    catalog = load_json(catalog_path, [])
    overrides = load_yaml(args.overrides)
    applied = load_applied(config)
    playlists = load_json(os.path.join(state_dir, 'playlists.json'), {})
    plan = build_plan(catalog, overrides, applied, config.get('strip_title_patterns') or [], playlists)

    json_path, csv_path = write_plan(plan, state_dir)
    print_plan_summary(plan['summary'])
    print(f"\n💾 Saved {json_path}")
    print(f"💾 Saved {csv_path}")
    return 0


def cmd_apply(args, config: dict) -> int:
    state_dir = config['state_dir']
    plan = load_json(os.path.join(state_dir, 'plan.json'), None)
    if plan is None:
        print(f"❌ Error: plan not found in {state_dir} (run 'plan' first)")
        return 1
    applied_path = os.path.join(state_dir, 'applied.json')
    applied = load_applied(config)
    path_map = config.get('path_map') or {}

    sources = [plex_to_local(m['file'], path_map) for _, m in plan_members(plan)]
    problems = validate_apply_config(config, {os.path.dirname(p) for p in sources})
    if problems:
        for problem in problems:
            print(f"❌ Error: {problem}")
        return 1

    target_root = os.path.expanduser(config['target_root'])
    mode = config['link_mode']
    print(f"\n📂 Target root: {target_root} ({mode})")
    if mode == 'hardlink':
        existing_source = next((p for p in sources if os.path.exists(p)), None)
        if existing_source and os.stat(existing_source).st_dev != os.stat(nearest_existing_dir(target_root)).st_dev:
            print("❌ Error: target_root is not on the same filesystem as the videos (hardlinks impossible)")
            return 1

    write_problem = target_writable_problem(target_root)
    if write_problem:
        print(f"{'⚠️  Warning' if args.dry_run else '❌ Error'}: {write_problem}")
        if not args.dry_run:
            return 1

    fetch_image = None
    if not args.dry_run:
        catalog = load_json(os.path.join(state_dir, 'catalog.json'), [])
        fetch_image = make_image_fetcher(lambda: connect_to_plex(config), {e['ytid']: e for e in catalog})

    result = apply_plan(plan, config, applied, fetch_image, dry_run=args.dry_run,
                        force_posters=args.force_posters)
    report = os.path.join(state_dir, 'apply_dryrun.tsv' if args.dry_run else 'apply_actions.tsv')
    print_apply_report(result, args.dry_run, report)

    if not args.dry_run:
        save_json(applied_path, result.applied)
        save_json(os.path.join(state_dir, 'last_apply.json'),
                  {'new': result.new, 'moved': result.moved, 'removed': result.removed})
        print(f"💾 Saved {applied_path}")
    return 1 if result.count('error') else 0


def cmd_refresh(args, config: dict) -> int:
    state_dir = config['state_dir']
    applied = load_applied(config)
    if not applied:
        print("❌ Error: nothing applied yet (run 'apply' first)")
        return 1
    last_apply = load_json(os.path.join(state_dir, 'last_apply.json'), {})
    ids = select_refresh_ids(applied, last_apply, args.all, args.only)
    unknown = [ytid for ytid in args.only or [] if ytid not in applied]
    if unknown:
        print(f"❌ Error: not in applied.json: {unknown}")
        return 1
    if not ids:
        print("✅ Nothing to refresh")
        return 0

    watch_path = args.watch or os.path.join(state_dir, 'watch.json')
    if not os.path.exists(watch_path):
        print(f"❌ Error: watch state not found at {watch_path} (run 'export-watch' first)")
        return 1
    watch = load_json(watch_path, {})
    catalog = {e['ytid']: e for e in load_json(os.path.join(state_dir, 'catalog.json'), [])}

    shows = sorted({applied[ytid]['show'] for ytid in ids})
    print(f"\n🔄 Refreshing {len(ids)} video(s) in {len(shows)} show(s) of library '{config['target_library']}'")
    for show in shows[:5]:
        print(f"   📺 {show}")
    plex = connect_to_plex(config)
    scan_paths = None if args.all else show_scan_paths(applied, ids, config)
    plan = load_json(os.path.join(state_dir, 'plan.json'), {'series': []})
    parts = {member['ytid']: member['part'] for _, member in plan_members(plan)}
    show_channels = {show['name']: show.get('channel', '') for show in plan['series']}
    report = refresh_library(plex, config, applied, catalog, watch, ids, dry_run=args.dry_run,
                             scan_paths=scan_paths, parts=parts, show_channels=show_channels,
                             refresh_artwork=args.refresh_artwork)
    print_refresh_report(report, args.dry_run)
    return 1 if report['missing'] or report['metadata_errors'] else 0


def cmd_collections(args, config: dict) -> int:
    plan = load_json(os.path.join(config['state_dir'], 'plan.json'), None)
    if plan is None:
        print("❌ Error: plan not found (run 'plan' first)")
        return 1
    channels = {show.get('channel', '') for show in plan['series']} - {''}
    plex = connect_to_plex(config)
    section = plex.library.section(config['target_library'])
    created, existing, errors = ensure_channel_collections(section, channels, dry_run=args.dry_run)

    print(f"\n{'🧪 DRY RUN: nothing was changed' if args.dry_run else '✅ Collections updated'}")
    print(f"   📡 Channels:            {len(channels)}")
    print(f"   ➕ {'To create' if args.dry_run else 'Created'}:           {len(created) - len(errors)}")
    print(f"   ✔️  Already existing:    {existing}")
    for channel in created[:10]:
        print(f"      • {channel}")
    for error in errors:
        print(f"   ❌ {error}")
    return 1 if errors else 0


def cmd_sync(args, config: dict) -> int:
    """Incremental run after new downloads: catalog -> plan -> watch export -> apply -> refresh new/moved."""
    state_dir = config['state_dir']
    if cmd_catalog(args, config):
        return 1
    if cmd_plan(argparse.Namespace(catalog=None, overrides=args.overrides), config):
        return 1

    plan = load_json(os.path.join(state_dir, 'plan.json'), {'series': []})
    applied = load_applied(config)
    new, moved, removed = diff_plan(plan, applied)
    print(f"\n🔁 Sync: {len(new)} new, {len(moved)} moved, {len(removed)} removed")

    # Watch state is read before files move: moved videos from the new library, new ones from the old
    plex = connect_to_plex(config)
    users = config.get('users')
    old_library = config.get('source_library')   # only in the hardlink setup with a separate "inbox" library
    old_watch = export_watch(plex, old_library, users) if old_library else {}
    new_watch = export_watch(plex, config['target_library'], users) if applied else {}

    status = 0
    if new or moved or removed:
        watch = merge_watch(filter_watch(old_watch, set(new)), filter_watch(new_watch, set(moved)))
        watch_path = os.path.join(state_dir, 'watch_sync.json')
        save_json(watch_path, watch)
        save_json(os.path.join(state_dir, 'backups', f"watch-sync-{datetime.now().strftime('%Y%m%d-%H%M%S')}.json"),
                  watch)

        status = cmd_apply(argparse.Namespace(dry_run=args.dry_run, force_posters=False), config)
        if status and not args.dry_run:
            return status
        if args.dry_run:
            print("\n🧪 Refresh skipped in dry run (the new files are not in Plex yet)")
        elif new or moved:
            status = cmd_refresh(argparse.Namespace(dry_run=False, all=False, only=None, watch=watch_path,
                                                    refresh_artwork=False), config)
    else:
        print("✅ No file changes")

    if not old_library:
        return status

    # Videos already migrated and still in place: carry over progress made in the old library
    migrated = set(applied) - set(moved) - set(removed)
    changes = forward_watch_changes(old_watch, new_watch, migrated)
    counts = push_watch_forward(plex, config, applied, changes, dry_run=args.dry_run)
    print_watch_forward(changes, counts, args.dry_run)
    return status or (1 if any('error' in c for c in counts.values()) else 0)


def cmd_sync_watch(args, config: dict) -> int:
    """Only the forward watch-state step of sync."""
    if not config.get('source_library'):
        print("❌ Error: sync-watch needs source_library (the old library to read watch state from)")
        return 1
    applied = load_applied(config)
    if not applied:
        print("❌ Error: nothing applied yet (run 'apply' first)")
        return 1
    plex = connect_to_plex(config)
    users = config.get('users')
    changes = forward_watch_changes(export_watch(plex, config['source_library'], users),
                                    export_watch(plex, config['target_library'], users), set(applied))
    counts = push_watch_forward(plex, config, applied, changes, dry_run=args.dry_run)
    print_watch_forward(changes, counts, args.dry_run)
    return 1 if any('error' in c for c in counts.values()) else 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Organize manhwa recap videos into Plex TV shows")
    parser.add_argument('--config', default='config.yaml', help="Path to config.yaml")
    parser.add_argument('--overrides', default='overrides.yaml', help="Path to overrides.yaml")
    subparsers = parser.add_subparsers(dest='command', required=True)

    catalog_parser = subparsers.add_parser('catalog', help="Read the videos into catalog.json (read-only in Plex)")
    catalog_parser.add_argument('--dry-run', action='store_true',
                                help="Do not check YouTube for new thumbnails (they are saved next to the videos)")
    catalog_parser.set_defaults(func=cmd_catalog)

    watch_parser = subparsers.add_parser('export-watch', help="Export watch state to watch.json (read-only)")
    watch_parser.add_argument('--library', choices=['source', 'target'], default='source')
    watch_parser.add_argument('--output', help="Output file (default: <state_dir>/watch.json)")
    watch_parser.set_defaults(func=cmd_export_watch)

    plan_parser = subparsers.add_parser('plan', help="Build plan.json / plan.csv from the catalog")
    plan_parser.add_argument('--catalog', help="Catalog JSON (default: <state_dir>/catalog.json)")
    plan_parser.set_defaults(func=cmd_plan)

    apply_parser = subparsers.add_parser('apply', help="Create/update the target tree (links, thumbs, posters)")
    apply_parser.add_argument('--dry-run', action='store_true', help="Only print what would be done")
    apply_parser.add_argument('--force-posters', action='store_true', help="Regenerate existing poster.jpg files")
    apply_parser.set_defaults(func=cmd_apply)

    refresh_parser = subparsers.add_parser('refresh', help="Scan target library, write metadata, restore watch state")
    refresh_parser.add_argument('--dry-run', action='store_true', help="Only report what would be done (no scan/edits)")
    refresh_parser.add_argument('--all', action='store_true', help="Every applied video (default: last apply's new+moved)")
    refresh_parser.add_argument('--only', nargs='+', metavar='YTID', help="Only the series containing these video IDs")
    refresh_parser.add_argument('--watch', help="Watch state JSON to restore (default: <state_dir>/watch.json)")
    refresh_parser.add_argument('--refresh-artwork', action='store_true',
                                help="Ask Plex to refresh metadata of shows still without poster")
    refresh_parser.set_defaults(func=cmd_refresh)

    sync_parser = subparsers.add_parser('sync', help="Incremental: catalog, plan, apply and refresh new/moved videos")
    sync_parser.add_argument('--dry-run', action='store_true', help="Catalog and plan, then only report file changes")
    sync_parser.set_defaults(func=cmd_sync)

    sync_watch_parser = subparsers.add_parser('sync-watch',
                                              help="Carry watch progress made in the old library into the new one")
    sync_watch_parser.add_argument('--dry-run', action='store_true', help="Only report what would change")
    sync_watch_parser.set_defaults(func=cmd_sync_watch)

    collections_parser = subparsers.add_parser('collections', help="Create one smart collection per channel")
    collections_parser.add_argument('--dry-run', action='store_true', help="Only list collections to create")
    collections_parser.set_defaults(func=cmd_collections)

    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    setup_logging(os.getenv("LOG_LEVEL", "INFO"))
    config = load_config(args.config)
    return args.func(args, config)


if __name__ == "__main__":
    sys.exit(main())
