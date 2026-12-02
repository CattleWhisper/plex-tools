"""Thumbnail likeness as a grouping signal: re-uploads of a story keep the same picture."""
import json
import random

from PIL import Image, ImageDraw

import manhwa_organizer as mo
from tests.test_move import METADATA, env  # noqa: F401  (pytest fixture)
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
