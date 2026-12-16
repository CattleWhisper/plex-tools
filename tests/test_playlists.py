from datetime import datetime, timedelta

import manhwa_organizer as mo
from tests.test_plan import shows_by_id, video

NOW = datetime(2026, 12, 2, 12, 0, 0)


class FakeApi:
    """Stands in for YouTubePlaylistApi: channels -> playlists -> items, counting every call."""

    def __init__(self, video_channels, playlists):
        self.channels = video_channels          # {ytid: channel_id}
        self.playlists = playlists              # {channel_id: {playlist_id: (title, [ytids])}}
        self.calls = []

    def video_channels(self, ytids):
        self.calls.append(('videos', tuple(ytids)))
        return {y: self.channels[y] for y in ytids if y in self.channels}

    def channel_playlists(self, channel_id):
        self.calls.append(('playlists', channel_id))
        return [{'id': pid, 'title': title, 'count': len(items)}
                for pid, (title, items) in self.playlists.get(channel_id, {}).items()]

    def playlist_items(self, playlist_id):
        self.calls.append(('items', playlist_id))
        return next(items for lists in self.playlists.values() for pid, (_, items) in lists.items()
                    if pid == playlist_id)


def state_for(video_channels, playlists):
    state = {}
    mo.refresh_playlists(state, list(video_channels), FakeApi(video_channels, playlists), NOW, 24)
    return state


BUG = [video('BUGPART0001', "The WEAKEST BUG Becomes an APEX PREDATOR!", date='2026-11-11'),
       video('BUGPART0002', "(2) TRASH TRILOBITE Evolves Into a GOD!", date='2026-11-19'),
       video('BUGPART0003', "(3) 600 MILLION YEARS to Become a GOD!", date='2026-11-28')]
BUG_IDS = [v['ytid'] for v in BUG]


# --------------------------------------------------------------------------- #
# Grouping
# --------------------------------------------------------------------------- #

def test_story_playlist_joins_parts_with_unrelated_titles():
    state = state_for({i: 'UC1' for i in BUG_IDS}, {'UC1': {'PL1': ('The WEAKEST BUG', BUG_IDS + ['NOTINLIBRARY'])}})
    assert len(mo.build_plan(BUG)['series']) == 3

    plan = mo.build_plan(BUG, playlists=state)
    assert len(plan['series']) == 1
    assert [m['code'] for m in plan['series'][0]['members']] == ['S01E01', 'S01E02', 'S01E03']


def test_playlist_of_several_unnumbered_videos_is_a_genre_list():
    catalog = [video('COMPLETO001', "O Ultimo Herói Reencarnou Como Um Escravo (Completo)"),
               video('COMPLETO002', "Ele Reencarnou Por 3 BILHÕES De Anos e Se Tornou O Mais Forte"),
               video('COMPLETO003', "o GÊNIO do BOXE Foi Abandonado Mas Se Tornou o MAIOR CAMPEÃO")]
    ids = [v['ytid'] for v in catalog]
    state = state_for({i: 'UC1' for i in ids}, {'UC1': {'PL1': ('Manhwas Completos', ids)}})
    assert len(mo.build_plan(catalog, playlists=state)['series']) == 3


def test_huge_playlist_is_ignored_and_its_items_are_not_fetched():
    filler = [f"FILLER{n:05d}" for n in range(mo.MAX_STORY_PLAYLIST_ITEMS)]
    channels = {i: 'UC1' for i in BUG_IDS}
    api = FakeApi(channels, {'UC1': {'PLALL': ('Manhwa Recap', BUG_IDS + filler)}})
    state = {}
    mo.refresh_playlists(state, BUG_IDS, api, NOW, 24)
    assert ('items', 'PLALL') not in api.calls
    assert len(mo.build_plan(BUG, playlists=state)['series']) == 3


def test_playlist_only_joins_videos_of_its_own_channel():
    other = video('OTHERCHAN02', "(2) Something Else Entirely About Farming", channel='Other')
    state = state_for({**{i: 'UC1' for i in BUG_IDS}, 'OTHERCHAN02': 'UC2'},
                      {'UC1': {'PL1': ('Bug', BUG_IDS + ['OTHERCHAN02'])}})
    shows = shows_by_id(mo.build_plan(BUG + [other], playlists=state))
    assert shows['BUGPART0001'] == shows['BUGPART0003'] != shows['OTHERCHAN02']


def test_detached_video_is_left_out_of_its_playlist():
    state = state_for({i: 'UC1' for i in BUG_IDS}, {'UC1': {'PL1': ('Bug', BUG_IDS)}})
    shows = shows_by_id(mo.build_plan(BUG, {'detach': ['BUGPART0003']}, playlists=state))
    assert shows['BUGPART0001'] == shows['BUGPART0002'] != shows['BUGPART0003']


# --------------------------------------------------------------------------- #
# Playlist link in the description
# --------------------------------------------------------------------------- #

PLAYLIST_LINE = "playlist  https://www.youtube.com/playlist?list=PLvikings01&si=abc\n\nA farmer in the 9th century."
VIKING = [video('VIKING00001', "Others Got Cheat Systems, I Got a Frozen Farm", PLAYLIST_LINE, '2026-09-03'),
          video('VIKING00002', "(2) He Was REBORN as a POOR Viking", PLAYLIST_LINE, '2026-09-04'),
          video('VIKING00003', "(3) A Modern Man Built His Own EMPIRE!", PLAYLIST_LINE, '2026-09-06'),
          video('VIKING00004', "(4 END) NO SYSTEM, NO MAGIC! He Used His BRAIN", PLAYLIST_LINE, '2026-09-08')]


def test_description_playlist_link_joins_parts_with_unrelated_titles():
    plan = mo.build_plan(VIKING)
    assert len(plan['series']) == 1
    assert [m['code'] for m in plan['series'][0]['members']] == ['S01E01', 'S01E02', 'S01E03', 'S01E04']
    assert plan['series'][0]['name'] == "Others Got Cheat Systems, I Got a Frozen Farm"


def test_description_playlist_link_inside_a_watch_url_counts():
    summary = "Watch in order: https://www.youtube.com/watch?v=VIKING00001&list=PLvikings01"
    catalog = [video(v['ytid'], v['title'], summary, v['date']) for v in VIKING[:3]]
    assert len(mo.build_plan(catalog)['series']) == 1


def test_description_playlist_link_shared_by_unnumbered_videos_is_a_channel_list():
    link = "All my recaps: https://www.youtube.com/playlist?list=PLeverything"
    catalog = [video('COMPLETO001', "O Ultimo Herói Reencarnou Como Um Escravo (Completo)", link),
               video('COMPLETO002', "Ele Reencarnou Por 3 BILHÕES De Anos e Se Tornou O Mais Forte", link),
               video('COMPLETO003', "o GÊNIO do BOXE Foi Abandonado Mas Se Tornou o MAIOR CAMPEÃO", link)]
    assert len(mo.build_plan(catalog)['series']) == 3


def test_description_playlist_link_only_joins_videos_of_one_channel():
    other = video('OTHERCHAN02', "(5) Something Else Entirely About Farming", PLAYLIST_LINE, channel='Other')
    shows = shows_by_id(mo.build_plan(VIKING + [other]))
    assert shows['VIKING00001'] == shows['VIKING00004'] != shows['OTHERCHAN02']


def test_detached_video_is_left_out_of_its_description_playlist():
    shows = shows_by_id(mo.build_plan(VIKING, {'detach': ['VIKING00003']}))
    assert shows['VIKING00001'] == shows['VIKING00002'] != shows['VIKING00003']


def test_description_playlist_link_on_too_many_videos_is_ignored():
    link = "https://www.youtube.com/playlist?list=PLuploads"
    catalog = [video(f"UPLOAD{n:05d}", f"({n}) Story number {n} with its own words {n * 7919}", link)
               for n in range(1, mo.MAX_STORY_PLAYLIST_ITEMS + 2)]
    assert len(mo.build_plan(catalog)['series']) == len(catalog)


# --------------------------------------------------------------------------- #
# Fetching and caching
# --------------------------------------------------------------------------- #

def test_refresh_fetches_once_then_waits_for_the_refresh_interval():
    channels = {i: 'UC1' for i in BUG_IDS}
    api = FakeApi(channels, {'UC1': {'PL1': ('Bug', BUG_IDS)}})
    state = {}
    mo.refresh_playlists(state, BUG_IDS + ['DELETEDVID1'], api, NOW, 24)
    assert api.calls == [('videos', tuple(BUG_IDS + ['DELETEDVID1'])), ('playlists', 'UC1'), ('items', 'PL1')]
    assert state['video_channels']['DELETEDVID1'] == ''      # gone from YouTube: not asked again

    api.calls.clear()
    stats = mo.refresh_playlists(state, BUG_IDS + ['DELETEDVID1'], api, NOW + timedelta(hours=1), 24)
    assert api.calls == [] and stats['channels_refreshed'] == 0


def test_stale_channel_refetches_only_playlists_whose_size_changed():
    channels = {i: 'UC1' for i in BUG_IDS}
    api = FakeApi(channels, {'UC1': {'PL1': ('Bug', BUG_IDS[:2]), 'PL2': ('Other', BUG_IDS[:2])}})
    state = {}
    mo.refresh_playlists(state, BUG_IDS, api, NOW, 24)

    api.playlists['UC1']['PL1'] = ('Bug', BUG_IDS)
    api.calls.clear()
    mo.refresh_playlists(state, BUG_IDS, api, NOW + timedelta(hours=25), 24)
    assert api.calls == [('playlists', 'UC1'), ('items', 'PL1')]
    assert state['channels']['UC1']['playlists']['PL1']['items'] == BUG_IDS
    assert state['channels']['UC1']['playlists']['PL2']['items'] == BUG_IDS[:2]


def test_api_failure_keeps_the_previous_playlists():
    channels = {i: 'UC1' for i in BUG_IDS}
    api = FakeApi(channels, {'UC1': {'PL1': ('Bug', BUG_IDS)}})
    state = {}
    mo.refresh_playlists(state, BUG_IDS, api, NOW, 24)

    def quota_exceeded(channel_id):
        raise RuntimeError('quotaExceeded')
    api.channel_playlists = quota_exceeded
    stats = mo.refresh_playlists(state, BUG_IDS, api, NOW + timedelta(hours=25), 24)
    assert stats['error'] == 'quotaExceeded'
    assert len(mo.build_plan(BUG, playlists=state)['series']) == 1


def test_plan_command_reads_playlists_from_state(tmp_path):
    state_dir = tmp_path / 'state'
    mo.save_json(str(state_dir / 'catalog.json'), BUG)
    mo.save_json(str(state_dir / 'playlists.json'),
                 state_for({i: 'UC1' for i in BUG_IDS}, {'UC1': {'PL1': ('Bug', BUG_IDS)}}))
    config = tmp_path / 'config.yaml'
    config.write_text(f"state_dir: {state_dir}\ntarget_root: {tmp_path / 'library'}\n")
    assert mo.main(['--config', str(config), '--overrides', str(tmp_path / 'none.yaml'), 'plan']) == 0
    assert mo.load_json(str(state_dir / 'plan.json'), {})['summary']['series'] == 1


def test_playlist_of_series_with_overlapping_part_numbers_is_a_genre_list():
    chapters = "00:00 - Parte 1\n1:00:00 - Parte 2\n2:00:00 - Parte 3"
    catalog = [video('HEROPART001', "O Ultimo Herói Reencarnou Como Um Escravo (Completo)", chapters),
               video('HEROPART002', "(2) O Ultimo Herói Reencarnou Como Um Escravo"),
               video('BOXEPART001', "o GÊNIO do BOXE Foi Abandonado Mas Se Tornou o MAIOR CAMPEÃO",
                     "00:00 - Parte 1\n1:10:10 - Parte 2\n2:20:20 - Parte 3"),
               video('BOXEPART002', "(2) o GÊNIO do BOXE Foi Abandonado Mas Se Tornou o MAIOR CAMPEÃO"),
               video('BILHOES0001', "Ele Reencarnou Por 3 BILHÕES De Anos e Se Tornou O Mais Forte")]
    ids = [v['ytid'] for v in catalog]
    state = state_for({i: 'UC1' for i in ids}, {'UC1': {'PL1': ('Manhwas Completos', ids)}})
    assert len(mo.build_plan(catalog, playlists=state)['series']) == 3


def test_playlist_tolerates_one_repeated_late_part_number():
    catalog = BUG + [video('BUGPART003B', "(3) He Finally Became the APEX GOD of the Ocean", date='2026-11-29')]
    ids = [v['ytid'] for v in catalog]
    state = state_for({i: 'UC1' for i in ids}, {'UC1': {'PL1': ('Bug', ids)}})
    assert len(mo.build_plan(catalog, playlists=state)['series']) == 1
