"""Thumbnail likeness as a grouping signal: re-uploads of a story keep the same picture."""
import json
import os
import random

from PIL import Image, ImageDraw

import manhwa_organizer as mo
from tests.test_move import METADATA, env, files, run  # noqa: F401  (env: pytest fixture)
from tests.test_plan import shows_by_id, video


def picture(seed, size=(1280, 720)):
    """A busy, repeatable image: coloured blocks on a 8x5 grid."""
    rng = random.Random(seed)
    image = Image.new('RGB', (320, 200))
    draw = ImageDraw.Draw(image)
    for row in range(5):
        for column in range(8):
            draw.rectangle([column * 40, row * 40, column * 40 + 39, row * 40 + 39],
                           fill=tuple(rng.randrange(256) for _ in range(3)))
    return image.resize(size)


def save(image, path, fmt):
    image.save(path, fmt)
    return str(path)


def distance(a, b):
    return bin(int(a, 16) ^ int(b, 16)).count('1')


def test_same_picture_in_another_size_and_format_hashes_alike(tmp_path):
    original = mo.thumb_hash(save(picture(1), tmp_path / 'a.webp', 'WEBP'))
    relabelled = picture(1)
    ImageDraw.Draw(relabelled).rectangle([1100, 20, 1260, 90], fill=(255, 255, 0))   # a new "PART 2" badge
    small = mo.thumb_hash(save(relabelled.resize((320, 180)), tmp_path / 'b.jpg', 'JPEG'))
    other = mo.thumb_hash(save(picture(2), tmp_path / 'c.jpg', 'JPEG'))

    assert distance(original, small) <= mo.THUMB_SAME_DISTANCE
    assert distance(original, other) > 3 * mo.THUMB_SAME_DISTANCE


def test_blank_or_unreadable_thumbnails_have_no_hash(tmp_path):
    blank = save(Image.new('RGB', (1280, 720), (10, 120, 200)), tmp_path / 'blank.jpg', 'JPEG')
    broken = tmp_path / 'broken.webp'
    broken.write_bytes(b'not an image')
    assert mo.thumb_hash(blank) is None
    assert mo.thumb_hash(str(broken)) is None
    assert mo.thumb_hash(str(tmp_path / 'missing.jpg')) is None


def hashed(tmp_path, seed):
    return mo.thumb_hash(save(picture(seed), tmp_path / f'{seed}.jpg', 'JPEG'))


def test_same_thumbnail_joins_retitled_uploads_of_a_channel(tmp_path):
    same, different = hashed(tmp_path, 1), hashed(tmp_path, 2)
    catalog = [
        dict(video('THUMBAAAAA1', "Um Deus da Espada Reencarnou… e Virou um Streamer de VR!"), thumb_hash=same),
        dict(video('THUMBBBBBB1', "Ninguém Sabia… Mas o Novo Streamer Era um Deus Antigo!"), thumb_hash=same),
        dict(video('THUMBCCCCC1', "Fazendeiro constrói um império no deserto"), thumb_hash=different),
        dict(video('THUMBOTHER1', "Outro canal usando a mesma arte", channel='Other'), thumb_hash=same),
        dict(video('THUMBNONE01', "Vídeo sem miniatura nenhuma no disco"), thumb_hash=None),
    ]
    shows = shows_by_id(mo.build_plan(catalog))
    assert shows['THUMBAAAAA1'] == shows['THUMBBBBBB1']
    assert len({shows[i] for i in ('THUMBAAAAA1', 'THUMBCCCCC1', 'THUMBOTHER1', 'THUMBNONE01')}) == 4

    detached = shows_by_id(mo.build_plan(catalog, {'detach': ['THUMBBBBBB1']}))
    assert detached['THUMBAAAAA1'] != detached['THUMBBBBBB1']


def test_thumbnail_hashes_are_cached_until_the_image_changes(tmp_path, monkeypatch):
    video_path = tmp_path / 'Chan - Story [THUMBAAAAA1].mp4'
    video_path.write_bytes(b'video')
    save(picture(1), tmp_path / 'Chan - Story [THUMBAAAAA1].webp', 'WEBP')
    entries = [{'ytid': 'THUMBAAAAA1', 'file': str(video_path)},
               {'ytid': 'NOTHUMBNOT1', 'file': str(tmp_path / 'Chan - Bare [NOTHUMBNOT1].mp4')}]
    cache = {}
    assert mo.add_thumb_hashes(entries, cache) == 1
    first = entries[0]['thumb_hash']
    assert first and entries[1]['thumb_hash'] is None

    monkeypatch.setattr(mo, 'thumb_hash', lambda path: (_ for _ in ()).throw(AssertionError('cache not used')))
    assert mo.add_thumb_hashes(entries, cache) == 0 and entries[0]['thumb_hash'] == first

    monkeypatch.undo()
    save(picture(2), tmp_path / 'Chan - Story [THUMBAAAAA1].webp', 'WEBP')
    assert mo.add_thumb_hashes(entries, cache) == 1 and entries[0]['thumb_hash'] != first


def test_catalog_stores_thumbnail_hashes(env):  # noqa: F811
    save(picture(7), env['inbox'] / 'Chan - Lone Story Here [LONELONELON].webp', 'WEBP')
    assert mo.catalog_from_disk(dict(env['config'], youtube_api_key=None)) == 0
    state = env['inbox'].parent / 'state'
    catalog = {e['ytid']: e for e in json.loads((state / 'catalog.json').read_text())}
    assert catalog['LONELONELON']['thumb_hash']
    assert catalog['SWORDPART01']['thumb_hash'] is None          # fixture thumbnails are a flat colour
    assert json.loads((state / 'thumb_hashes.json').read_text())['LONELONELON']['hash'] == \
        catalog['LONELONELON']['thumb_hash']


# --------------------------------------------------------------------------- #
# Weekly refresh of the current YouTube thumbnail
# --------------------------------------------------------------------------- #

from datetime import datetime, timedelta   # noqa: E402
from io import BytesIO                      # noqa: E402

NOW = datetime(2026, 12, 2, 12, 0, 0)


def jpeg_bytes(seed, size=(320, 180)):
    buffer = BytesIO()
    picture(seed, size).save(buffer, 'JPEG')
    return buffer.getvalue()


class FakeYouTube:
    def __init__(self, pictures):
        self.pictures = pictures    # {ytid: seed}; a missing ID is a video YouTube no longer has
        self.calls = []

    def __call__(self, ytid, quality='mqdefault'):
        self.calls.append(ytid if quality == 'mqdefault' else f'{ytid}:{quality}')
        seed = self.pictures.get(ytid)
        if seed is None or (quality == 'maxresdefault' and not self.has_maxres):
            return None
        return jpeg_bytes(seed, (1280, 720) if quality == 'maxresdefault' else (320, 180))

    has_maxres = True


def entries_for(*ytids):
    return [{'ytid': ytid, 'file': f'/media/Chan - x [{ytid}].mp4'} for ytid in ytids]


def test_refresh_fetches_each_thumbnail_once_a_week():
    youtube = FakeYouTube({'THUMBAAAAA1': 1})
    entries, cache = entries_for('THUMBAAAAA1', 'GONEGONEGO1'), {}
    stats = mo.refresh_youtube_thumbs(entries, cache, youtube, NOW, 7)
    assert sorted(youtube.calls) == ['GONEGONEGO1', 'THUMBAAAAA1'] and stats == {'checked': 2, 'saved': 0, 'error': None}
    assert len(entries[0]['thumb_hashes_youtube']) == 1 and entries[1]['thumb_hashes_youtube'] == []

    youtube.calls.clear()
    again = entries_for('THUMBAAAAA1', 'GONEGONEGO1')
    assert mo.refresh_youtube_thumbs(again, cache, youtube, NOW + timedelta(days=6), 7)['checked'] == 0
    assert youtube.calls == [] and again[0]['thumb_hashes_youtube'] == entries[0]['thumb_hashes_youtube']

    mo.refresh_youtube_thumbs(again, cache, youtube, NOW + timedelta(days=8), 7)
    assert sorted(youtube.calls) == ['GONEGONEGO1', 'THUMBAAAAA1']


def test_changed_thumbnail_is_added_and_the_previous_one_is_kept():
    youtube = FakeYouTube({'THUMBAAAAA1': 1})
    entries, cache = entries_for('THUMBAAAAA1'), {}
    mo.refresh_youtube_thumbs(entries, cache, youtube, NOW, 7)
    first = list(entries[0]['thumb_hashes_youtube'])

    youtube.pictures['THUMBAAAAA1'] = 2
    mo.refresh_youtube_thumbs(entries, cache, youtube, NOW + timedelta(days=8), 7)
    assert entries[0]['thumb_hashes_youtube'][:1] == first and len(entries[0]['thumb_hashes_youtube']) == 2

    mo.refresh_youtube_thumbs(entries, cache, youtube, NOW + timedelta(days=16), 7)   # unchanged: no duplicate
    assert len(entries[0]['thumb_hashes_youtube']) == 2

    del youtube.pictures['THUMBAAAAA1']                                               # video deleted later
    mo.refresh_youtube_thumbs(entries, cache, youtube, NOW + timedelta(days=24), 7)
    assert len(entries[0]['thumb_hashes_youtube']) == 2


def test_network_failure_stops_the_refresh_and_keeps_what_is_known():
    youtube = FakeYouTube({'THUMBAAAAA1': 1, 'THUMBBBBBB1': 2})
    entries, cache = entries_for('THUMBAAAAA1', 'THUMBBBBBB1'), {}
    mo.refresh_youtube_thumbs(entries, cache, youtube, NOW, 7)
    known = [list(e['thumb_hashes_youtube']) for e in entries]

    calls = []

    def offline(ytid, quality='mqdefault'):
        calls.append(ytid)
        raise OSError('network unreachable')
    stats = mo.refresh_youtube_thumbs(entries, cache, offline, NOW + timedelta(days=8), 7, workers=1)
    assert stats == {'checked': 0, 'saved': 0, 'error': 'network unreachable'} and len(calls) == 1
    assert [e['thumb_hashes_youtube'] for e in entries] == known
    assert mo.refresh_youtube_thumbs(entries, cache, youtube, NOW + timedelta(days=8), 7)['checked'] == 2


def test_zero_days_turns_the_refresh_off():
    youtube = FakeYouTube({'THUMBAAAAA1': 1})
    entries = entries_for('THUMBAAAAA1')
    assert mo.refresh_youtube_thumbs(entries, {}, youtube, NOW, 0) == {'checked': 0, 'saved': 0, 'error': None}
    assert youtube.calls == [] and entries[0]['thumb_hashes_youtube'] == []


def test_any_known_thumbnail_of_a_video_can_match(tmp_path):
    downloaded, replaced, other = hashed(tmp_path, 1), hashed(tmp_path, 2), hashed(tmp_path, 3)
    catalog = [
        # Downloaded with picture 1; the channel later gave it picture 2, the same as the new upload
        dict(video('ZOMBIEOLD01', "Ele DESTRÓI Hordas de Zumbis só Pra Encontrar uma Namorada!"),
             thumb_hash=downloaded, thumb_hashes_youtube=[replaced]),
        dict(video('ZOMBIENEW01', "Ninguém Sobrevive aos Zumbis… Exceto o Cara Desesperado Para CASAR!"),
             thumb_hash=replaced, thumb_hashes_youtube=[replaced]),
        dict(video('UNRELATED01', "Fazendeiro constrói um império no deserto"),
             thumb_hash=other, thumb_hashes_youtube=[]),
    ]
    shows = shows_by_id(mo.build_plan(catalog))
    assert shows['ZOMBIEOLD01'] == shows['ZOMBIENEW01'] != shows['UNRELATED01']


def test_rereading_the_local_thumbnail_keeps_the_youtube_history(tmp_path):
    video_path = tmp_path / 'Chan - Story [THUMBAAAAA1].mp4'
    video_path.write_bytes(b'video')
    save(picture(1), tmp_path / 'Chan - Story [THUMBAAAAA1].webp', 'WEBP')
    entries, cache = [{'ytid': 'THUMBAAAAA1', 'file': str(video_path)}], {}
    mo.add_thumb_hashes(entries, cache)
    mo.refresh_youtube_thumbs(entries, cache, FakeYouTube({'THUMBAAAAA1': 2}), NOW, 7)
    history = list(entries[0]['thumb_hashes_youtube'])

    save(picture(3), tmp_path / 'Chan - Story [THUMBAAAAA1].webp', 'WEBP')
    assert mo.add_thumb_hashes(entries, cache) == 1
    assert cache['THUMBAAAAA1']['youtube_hashes'] == history and cache['THUMBAAAAA1']['youtube_checked']


def test_catalog_refreshes_youtube_thumbnails_without_touching_local_files(env, monkeypatch):  # noqa: F811
    local = env['inbox'] / 'Chan - Lone Story Here [LONELONELON].webp'
    save(picture(7), local, 'WEBP')
    before = local.read_bytes()
    monkeypatch.setattr(mo, 'fetch_youtube_thumb', FakeYouTube({'LONELONELON': 8}))
    assert mo.catalog_from_disk(dict(env['config'], youtube_api_key=None)) == 0

    state = env['inbox'].parent / 'state'
    catalog = {e['ytid']: e for e in json.loads((state / 'catalog.json').read_text())}
    assert len(catalog['LONELONELON']['thumb_hashes_youtube']) == 1
    assert catalog['LONELONELON']['thumb_hashes_youtube'][0] != catalog['LONELONELON']['thumb_hash']
    assert catalog['SWORDPART01']['thumb_hashes_youtube'] == []
    assert local.read_bytes() == before


# --------------------------------------------------------------------------- #
# The new YouTube thumbnail is saved next to the video; the downloaded one stays
# --------------------------------------------------------------------------- #

def test_new_youtube_thumbnail_is_saved_beside_the_video_and_the_old_one_stays(tmp_path, monkeypatch):
    video_path = tmp_path / 'Chan - Story [THUMBAAAAA1].mp4'
    video_path.write_bytes(b'video')
    original = tmp_path / 'Chan - Story [THUMBAAAAA1].webp'
    save(picture(1), original, 'WEBP')
    before = original.read_bytes()
    entries, cache = [{'ytid': 'THUMBAAAAA1', 'file': str(video_path)}], {}
    mo.add_thumb_hashes(entries, cache)

    youtube = FakeYouTube({'THUMBAAAAA1': 1})
    monkeypatch.setattr(mo, 'fetch_youtube_thumb', youtube)
    stats = mo.refresh_youtube_thumbs(entries, cache, youtube, NOW, 7, save=mo.save_youtube_thumb)
    assert stats['saved'] == 0 and entries[0]['thumb_hashes_youtube'] == []     # same picture as on disk

    youtube.pictures['THUMBAAAAA1'] = 2
    stats = mo.refresh_youtube_thumbs(entries, cache, youtube, NOW + timedelta(days=8), 7, save=mo.save_youtube_thumb)
    saved = tmp_path / 'Chan - Story [THUMBAAAAA1]-1.jpg'
    assert stats['saved'] == 1 and saved.read_bytes() == jpeg_bytes(2, (1280, 720))   # full-size version
    assert original.read_bytes() == before

    youtube.pictures['THUMBAAAAA1'] = 3
    youtube.has_maxres = False
    mo.refresh_youtube_thumbs(entries, cache, youtube, NOW + timedelta(days=16), 7, save=mo.save_youtube_thumb)
    assert (tmp_path / 'Chan - Story [THUMBAAAAA1]-2.jpg').read_bytes() == jpeg_bytes(3)
    assert saved.read_bytes() == jpeg_bytes(2, (1280, 720)) and original.read_bytes() == before
    assert mo.sidecar_image(str(video_path)) == str(original)                    # still the downloaded one


def test_saved_youtube_thumbnail_follows_the_video_into_the_library(env, monkeypatch):  # noqa: F811
    save(picture(7), env['inbox'] / 'Chan - Lone Story Here [LONELONELON].webp', 'WEBP')
    monkeypatch.setattr(mo, 'fetch_youtube_thumb', FakeYouTube({'LONELONELON': 8}))
    assert mo.catalog_from_disk(dict(env['config'], youtube_api_key=None)) == 0
    assert (env['inbox'] / 'Chan - Lone Story Here [LONELONELON]-1.jpg').exists()

    result, _ = run(env)
    assert not result.count('error')
    episode = os.path.join('Lone Story Here', 'Season 01', 'Lone Story Here - S01E01 [LONELONELON]')
    library = files(env['library'])
    assert f'{episode}-1.jpg' in library and f'{episode}.jpg' in library

    again, _ = run(env, applied=result.applied)                                   # nothing left to do, nothing lost
    assert not again.count('error') and files(env['library']) == library

    renamed, _ = run(env, applied=again.applied, overrides={'show_names': {'LONELONELON': 'Renamed'}})
    moved = os.path.join('Renamed', 'Season 01', 'Renamed - S01E01 [LONELONELON]')
    assert not renamed.count('error')
    assert {f'{moved}-1.jpg', f'{moved}.jpg'} <= set(files(env['library']))
    assert not any('Lone Story Here' in path for path in files(env['library']))


def test_dry_run_catalog_does_not_download_thumbnails(env, monkeypatch):  # noqa: F811
    youtube = FakeYouTube({'LONELONELON': 8})
    monkeypatch.setattr(mo, 'fetch_youtube_thumb', youtube)
    before = files(env['inbox'])
    assert mo.catalog_from_disk(dict(env['config'], youtube_api_key=None), dry_run=True) == 0
    assert youtube.calls == [] and files(env['inbox']) == before


def test_video_without_a_thumbnail_gets_the_youtube_one_under_its_own_name(tmp_path, monkeypatch):
    video_path = tmp_path / 'Chan - Story [THUMBAAAAA1].mp4'
    video_path.write_bytes(b'video')
    entries, cache = [{'ytid': 'THUMBAAAAA1', 'file': str(video_path)}], {}
    mo.add_thumb_hashes(entries, cache)
    youtube = FakeYouTube({'THUMBAAAAA1': 1})
    monkeypatch.setattr(mo, 'fetch_youtube_thumb', youtube)

    mo.refresh_youtube_thumbs(entries, cache, youtube, NOW, 7, save=mo.save_youtube_thumb)
    assert sorted(p.name for p in tmp_path.glob('*.jpg')) == ['Chan - Story [THUMBAAAAA1].jpg']

    youtube.pictures['THUMBAAAAA1'] = 2
    mo.refresh_youtube_thumbs(entries, cache, youtube, NOW + timedelta(days=8), 7, save=mo.save_youtube_thumb)
    assert sorted(p.name for p in tmp_path.glob('*.jpg')) == ['Chan - Story [THUMBAAAAA1]-1.jpg',
                                                              'Chan - Story [THUMBAAAAA1].jpg']


def test_numbered_thumbnail_of_a_deleted_video_is_an_orphan(env, monkeypatch):  # noqa: F811
    save(picture(7), env['inbox'] / 'Chan - Lone Story Here [LONELONELON].webp', 'WEBP')
    monkeypatch.setattr(mo, 'fetch_youtube_thumb', FakeYouTube({'LONELONELON': 8}))
    assert mo.catalog_from_disk(dict(env['config'], youtube_api_key=None)) == 0
    result, _ = run(env)
    episode = os.path.join('Lone Story Here', 'Season 01', 'Lone Story Here - S01E01 [LONELONELON]')
    assert f'{episode}-1.jpg' in files(env['library'])

    os.remove(env['library'] / f'{episode}.mp4')                                  # deleted in Plex
    cleanup = mo.ApplyResult()
    mo.cleanup_orphans(str(env['library']), cleanup, dry_run=False)
    assert not any('LONELONELON' in path for path in files(env['library']))

