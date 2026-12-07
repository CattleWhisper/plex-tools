"""Part number printed on the thumbnail: channels number the pictures even when titles and descriptions are copies."""
import os

from PIL import Image

import manhwa_organizer as mo
from tests.test_plan import members_by_id, video


def fake_ocr(*passes):
    """An OCR engine that answers each call with the next list of (text, confidence, text height in pixels)."""
    calls = []

    def ocr(image):
        calls.append(image.size)
        return passes[(len(calls) - 1) % len(passes)]

    ocr.calls = calls
    return ocr


def thumbnail(path, size=(1280, 720)):
    Image.new('RGB', size, (30, 90, 200)).save(path, 'JPEG')
    return str(path)


def big(text, confidence=0.99):
    """A number as large as channels draw it: a quarter of the picture, in both passes (720 and 360 pixels high)."""
    return [(text, confidence, 180)], [(text, confidence, 90)]


def test_large_number_read_the_same_in_both_passes_is_the_part(tmp_path):
    ocr = fake_ocr(*big('33'))
    assert mo.read_thumb_part(thumbnail(tmp_path / 'a.jpg'), ocr) == (33, 33)
    # The second pass sees the picture shrunk inside a white border: numbers touching the edge are found there
    assert ocr.calls == [(1280, 720), (880, 600)]


def test_range_on_the_thumbnail_is_a_compilation(tmp_path):
    assert mo.read_thumb_part(thumbnail(tmp_path / 'a.jpg'), fake_ocr(*big('7-10'))) == (7, 10)
    assert mo.read_thumb_part(thumbnail(tmp_path / 'b.jpg'), fake_ocr(*big('1-6'))) == (1, 6)


def test_small_numbers_of_the_story_are_ignored(tmp_path):
    ocr = fake_ocr([('31', 0.99, 150), ('999', 0.99, 60), ('+20 STRENGTH', 0.98, 40)],
                   [('31', 0.99, 75), ('999', 0.99, 30)])
    assert mo.read_thumb_part(thumbnail(tmp_path / 'a.jpg'), ocr) == (31, 31)
    only_small = fake_ocr([('999', 0.99, 60)], [('999', 0.99, 30)])
    assert mo.read_thumb_part(thumbnail(tmp_path / 'b.jpg'), only_small) is None


def test_doubtful_readings_give_no_part(tmp_path):
    image = thumbnail(tmp_path / 'a.jpg')
    assert mo.read_thumb_part(image, fake_ocr([('2', 0.99, 180)], [])) is None                      # one pass only
    assert mo.read_thumb_part(image, fake_ocr([('13', 0.99, 180)], [('3', 0.99, 90)])) is None      # passes differ
    assert mo.read_thumb_part(image, fake_ocr(*big('1', confidence=0.7))) is None                   # unsure
    two = fake_ocr([('5', 0.99, 180), ('30', 0.99, 170)], [('5', 0.99, 90), ('30', 0.99, 85)])
    assert mo.read_thumb_part(image, two) is None                                                   # which one?
    assert mo.read_thumb_part(image, fake_ocr(*big('GENIUS'))) is None
    assert mo.read_thumb_part(image, fake_ocr(*big('0'))) is None
    assert mo.read_thumb_part(str(tmp_path / 'missing.jpg'), fake_ocr(*big('4'))) is None


def test_catalog_reads_each_image_once(tmp_path):
    video_file = tmp_path / 'Chan - Story [THUMBPART01].mp4'
    video_file.write_bytes(b'v')
    thumbnail(tmp_path / 'Chan - Story [THUMBPART01].jpg')
    entries = [{'ytid': 'THUMBPART01', 'file': str(video_file)}]
    cache = {'THUMBPART01': {'hash': 'abc'}}
    ocr = fake_ocr(*big('12'))

    assert mo.add_thumb_parts(entries, cache, ocr) == 1
    assert entries[0]['thumb_part'] == [12, 12]
    assert cache['THUMBPART01']['hash'] == 'abc'            # the hash cache of the same video is kept

    assert mo.add_thumb_parts(entries, cache, fake_ocr(*big('99'))) == 0
    assert entries[0]['thumb_part'] == [12, 12]
    # Without an OCR engine the parts already read are still used
    entries[0].pop('thumb_part')
    assert mo.add_thumb_parts(entries, cache, None) == 0
    assert entries[0]['thumb_part'] == [12, 12]


def test_catalog_reads_the_newer_thumbnails_saved_next_to_the_video(tmp_path):
    video_file = tmp_path / 'Chan - Story [THUMBPART02].mp4'
    video_file.write_bytes(b'v')
    thumbnail(tmp_path / 'Chan - Story [THUMBPART02].webp')          # download day: no number
    thumbnail(tmp_path / 'Chan - Story [THUMBPART02]-1.jpg')         # YouTube now: numbered
    entries = [{'ytid': 'THUMBPART02', 'file': str(video_file)}]

    # The first picture has no number, so its second pass is skipped
    reading = fake_ocr([], *big('8'))
    mo.add_thumb_parts(entries, {}, reading)
    assert entries[0]['thumb_part'] == [8, 8]


def test_thumbnails_of_one_video_that_disagree_give_no_part(tmp_path):
    video_file = tmp_path / 'Chan - Story [THUMBPART03].mp4'
    video_file.write_bytes(b'v')
    thumbnail(tmp_path / 'Chan - Story [THUMBPART03].jpg')
    thumbnail(tmp_path / 'Chan - Story [THUMBPART03]-1.jpg')
    entries = [{'ytid': 'THUMBPART03', 'file': str(video_file)}]
    ocr = fake_ocr(*big('4'), *big('5'))
    mo.add_thumb_parts(entries, {}, ocr)
    assert entries[0]['thumb_part'] is None


def numbered(ytid, title, summary='', date='2026-01-01', thumb=None):
    entry = video(ytid, title, summary, date)
    entry['thumb_part'] = [thumb, thumb] if isinstance(thumb, int) else thumb
    return entry


COPIED = ('Part 1 https://youtu.be/MOSQUITO001\nPart 2 https://youtu.be/MOSQUITO002\n'
          'This is part 3 special for my subscribers')


def test_thumbnail_number_outranks_a_copied_description():
    # Every description is a copy of part 3's; the re-upload of the deleted part 4 was published last
    catalog = [
        numbered('MOSQUITO001', 'Mosquito Evolves', 'This is part 1', '2026-01-01', None),
        numbered('MOSQUITO002', 'Mosquito Evolves', 'Part 1 https://youtu.be/MOSQUITO001', '2026-01-08', 2),
        numbered('MOSQUITO003', 'Mosquito Evolves', COPIED, '2026-01-15', 3),
        numbered('MOSQUITO005', 'Mosquito Evolves', COPIED, '2026-01-29', 5),
        numbered('MOSQUITO006', 'Mosquito Evolves', COPIED, '2026-02-05', 6),
        numbered('MOSQUITO004', 'Mosquito Evolves', COPIED, '2026-03-01', 4),
    ]
    by_id = members_by_id(mo.build_plan(catalog))
    assert {ytid: m['code'] for ytid, m in by_id.items()} == {
        'MOSQUITO001': 'S01E01', 'MOSQUITO002': 'S01E02', 'MOSQUITO003': 'S01E03',
        'MOSQUITO004': 'S01E04', 'MOSQUITO005': 'S01E05', 'MOSQUITO006': 'S01E06'}
    assert 'thumb' in by_id['MOSQUITO004']['part_source']
    assert not any('duplicada' in m['flags'] for m in by_id.values())


def test_thumbnail_range_is_a_compilation():
    catalog = [
        numbered('RANGERANGE1', 'Iron Ball', 'This is part 1', '2026-01-01', [1, 3]),
        numbered('RANGERANGE2', 'Iron Ball', '', '2026-01-08', 4),
        numbered('RANGERANGE3', 'Iron Ball', '', '2026-01-15', 5),
    ]
    by_id = members_by_id(mo.build_plan(catalog))
    assert by_id['RANGERANGE1']['code'] == 'S01E01-E03'
    assert by_id['RANGERANGE2']['code'] == 'S01E04' and by_id['RANGERANGE3']['code'] == 'S01E05'


def test_thumbnail_numbers_only_count_when_the_series_numbers_its_thumbnails():
    # Two numbers are not a numbering: "5" may be part of the story's picture
    catalog = [
        numbered('FEWFEWFEW01', 'Lucky Farmer', 'This is part 1', '2026-01-01', None),
        numbered('FEWFEWFEW02', 'Lucky Farmer', 'Part 1 https://youtu.be/FEWFEWFEW01\nThis is part 2', '2026-01-08', 5),
        numbered('FEWFEWFEW03', 'Lucky Farmer', 'Part 1 https://youtu.be/FEWFEWFEW01\nThis is part 3', '2026-01-15', 9),
    ]
    by_id = members_by_id(mo.build_plan(catalog))
    assert [by_id[i]['code'] for i in ('FEWFEWFEW01', 'FEWFEWFEW02', 'FEWFEWFEW03')] == ['S01E01', 'S01E02', 'S01E03']


def test_same_number_on_every_thumbnail_is_not_a_part():
    catalog = [numbered(f'SAMESAME00{n}', 'Level 7 Hero', f'This is part {n}', f'2026-01-0{n}', 7) for n in (1, 2, 3, 4)]
    by_id = members_by_id(mo.build_plan(catalog))
    assert [by_id[f'SAMESAME00{n}']['code'] for n in (1, 2, 3, 4)] == ['S01E01', 'S01E02', 'S01E03', 'S01E04']


def test_thumbnail_number_far_beyond_the_series_is_ignored():
    # "62" is a new "6" pasted over an old "2": no series of four videos has a part 62
    catalog = [
        numbered('FARFARFAR01', 'Trash Van', 'This is part 1', '2026-01-01', 1),
        numbered('FARFARFAR02', 'Trash Van', 'This is part 2', '2026-01-08', 2),
        numbered('FARFARFAR03', 'Trash Van', 'This is part 3', '2026-01-15', 3),
        numbered('FARFARFAR04', 'Trash Van', 'This is part 4', '2026-01-22', 62),
    ]
    by_id = members_by_id(mo.build_plan(catalog))
    assert by_id['FARFARFAR04']['code'] == 'S01E04' and 'thumb' not in by_id['FARFARFAR04']['part_source']
    assert 'thumb' in by_id['FARFARFAR03']['part_source']


def test_many_videos_citing_a_part_outvote_an_outdated_thumbnail():
    # The picture saved on download day still says 3; the channel renumbered it and every later part cites it as 4
    cites = 'Part 1 https://youtu.be/STALESTALE1\nPart 2 https://youtu.be/STALESTALE2\nPart 4 https://youtu.be/STALESTALE4'
    catalog = [
        numbered('STALESTALE1', 'Ant Queen', 'This is part 1', '2026-01-01', 1),
        numbered('STALESTALE2', 'Ant Queen', 'Part 1 https://youtu.be/STALESTALE1', '2026-01-08', 2),
        numbered('STALESTALE4', 'Ant Queen', 'Part 1 https://youtu.be/STALESTALE1', '2026-01-22', 3),
        numbered('STALESTALE5', 'Ant Queen', cites, '2026-01-29', 5),
        numbered('STALESTALE6', 'Ant Queen', cites, '2026-02-05', 6),
        numbered('STALESTALE7', 'Ant Queen', cites, '2026-02-12', 7),
    ]
    by_id = members_by_id(mo.build_plan(catalog))
    assert by_id['STALESTALE4']['code'] == 'S01E04'


def test_thumbnail_showing_the_last_part_of_a_compilation_keeps_the_range():
    # The picture says "6", the chapters of the video say parts 1 to 6: it is the compilation, not part 6 alone
    chapters = '\n'.join(f'{n}:00:00 Part {n + 1}' for n in range(6))
    catalog = [
        numbered('LASTLAST001', 'Silver Queen', chapters, '2026-01-01', 6),
        numbered('LASTLAST002', 'Silver Queen', 'Part 1-6 https://youtu.be/LASTLAST001', '2026-01-08', 7),
        numbered('LASTLAST003', 'Silver Queen', 'Part 1-6 https://youtu.be/LASTLAST001', '2026-01-15', 8),
    ]
    by_id = members_by_id(mo.build_plan(catalog))
    assert by_id['LASTLAST001']['code'] == 'S01E01-E06'
    assert by_id['LASTLAST002']['code'] == 'S01E07'


def test_thumbnail_number_that_contradicts_the_title_is_a_misreading():
    # A stylized 9 reads as 6; the title of each video is written for it, unlike the description
    catalog = [
        numbered('TITLETITLE7', '(7) Dragon Slayer', '', '2026-01-01', 7),
        numbered('TITLETITLE8', '(8) Dragon Slayer', '', '2026-01-08', 8),
        numbered('TITLETITLE9', '(9) Dragon Slayer', '', '2026-01-15', 6),
        numbered('TITLETITL10', '(10) Dragon Slayer', '', '2026-01-22', 10),
    ]
    by_id = members_by_id(mo.build_plan(catalog))
    assert by_id['TITLETITLE9']['code'] == 'S01E09' and 'thumb' not in by_id['TITLETITLE9']['part_source']
    assert 'thumb' in by_id['TITLETITLE8']['part_source']


# --------------------------------------------------------------------------- #
# The weekly refresh reads the thumbnail YouTube shows now
# --------------------------------------------------------------------------- #

def number_ocr(number):
    """An OCR engine that sees one large number (ocr.number, None for no number) on every picture."""
    def ocr(image):
        ocr.calls += 1
        return [(str(ocr.number), 0.99, image.size[1] // 4)] if ocr.number else []
    ocr.number, ocr.calls = number, 0
    return ocr


def test_weekly_refresh_reads_the_part_on_the_current_youtube_thumbnail(tmp_path):
    from datetime import timedelta
    from tests.test_thumbs import NOW, FakeYouTube
    video_file = tmp_path / 'Chan - Story [RENUMBERED1].mp4'
    video_file.write_bytes(b'v')
    thumbnail(tmp_path / 'Chan - Story [RENUMBERED1].jpg')
    entries, cache = [{'ytid': 'RENUMBERED1', 'file': str(video_file)}], {}
    mo.add_thumb_parts(entries, cache, number_ocr(23))               # the picture saved on download day
    assert entries[0]['thumb_part'] == [23, 23]

    youtube, ocr = FakeYouTube({'RENUMBERED1': 1}), number_ocr(24)   # the channel renumbered it since
    mo.refresh_youtube_thumbs(entries, cache, youtube, NOW, 7, ocr=ocr)
    assert 'RENUMBERED1:maxresdefault' in youtube.calls              # read in full size
    mo.add_thumb_parts(entries, cache, None)
    assert entries[0]['thumb_part'] == [24, 24]

    # A week later the picture is the same: it is not read again
    ocr.calls = 0
    mo.refresh_youtube_thumbs(entries, cache, youtube, NOW + timedelta(days=8), 7, ocr=ocr)
    assert ocr.calls == 0
    # Another week later the channel changed it again
    youtube.pictures['RENUMBERED1'], ocr.number = 2, 25
    mo.refresh_youtube_thumbs(entries, cache, youtube, NOW + timedelta(days=16), 7, ocr=ocr)
    mo.add_thumb_parts(entries, cache, None)
    assert entries[0]['thumb_part'] == [25, 25]


def test_youtube_thumbnail_without_a_number_leaves_the_local_reading(tmp_path):
    from tests.test_thumbs import NOW, FakeYouTube
    video_file = tmp_path / 'Chan - Story [NONUMBERYT1].mp4'
    video_file.write_bytes(b'v')
    thumbnail(tmp_path / 'Chan - Story [NONUMBERYT1].jpg')
    entries, cache = [{'ytid': 'NONUMBERYT1', 'file': str(video_file)}], {}
    mo.add_thumb_parts(entries, cache, number_ocr(7))
    mo.refresh_youtube_thumbs(entries, cache, FakeYouTube({'NONUMBERYT1': 1}), NOW, 7, ocr=number_ocr(None))
    mo.add_thumb_parts(entries, cache, None)
    assert entries[0]['thumb_part'] == [7, 7]


def test_thumbnails_never_read_on_youtube_are_read_at_the_next_run():
    from datetime import timedelta
    from tests.test_thumbs import NOW, FakeYouTube, entries_for
    youtube = FakeYouTube({'NEVERREAD01': 1})
    entries, cache = entries_for('NEVERREAD01', 'GONEGONEGO1'), {}
    mo.refresh_youtube_thumbs(entries, cache, youtube, NOW, 7)                       # before the OCR existed
    tomorrow, ocr = NOW + timedelta(days=1), number_ocr(4)
    assert mo.refresh_youtube_thumbs(entries, cache, youtube, tomorrow, 7)['checked'] == 0
    assert mo.refresh_youtube_thumbs(entries, cache, youtube, tomorrow, 7, ocr=ocr)['checked'] == 2
    assert cache['NEVERREAD01']['youtube_part'] == [4, 4] and cache['GONEGONEGO1']['youtube_part'] is None
    # Read once: the video deleted from YouTube is not asked for again every run
    assert mo.refresh_youtube_thumbs(entries, cache, youtube, tomorrow + timedelta(days=1), 7, ocr=ocr)['checked'] == 0


def test_refresh_saves_its_progress_while_reading():
    from tests.test_thumbs import NOW, FakeYouTube, entries_for
    ids = [f'PROGRESS{n:03d}' for n in range(5)]
    saved = []
    mo.refresh_youtube_thumbs(entries_for(*ids), {}, FakeYouTube({i: 1 for i in ids}), NOW, 7,
                              ocr=number_ocr(3), checkpoint=lambda: saved.append(1), checkpoint_every=2)
    assert len(saved) == 2
