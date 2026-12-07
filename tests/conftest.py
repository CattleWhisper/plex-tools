import pytest

import manhwa_organizer as mo


@pytest.fixture(autouse=True)
def no_youtube_thumbnail_downloads(monkeypatch):
    """The catalog step refreshes thumbnails from YouTube; tests never touch the network."""
    monkeypatch.setattr(mo, 'fetch_youtube_thumb', lambda ytid, quality='mqdefault': None)


@pytest.fixture(autouse=True)
def no_thumbnail_ocr(monkeypatch):
    """Reading part numbers from thumbnails needs the optional OCR engine; tests pass a fake one."""
    monkeypatch.setattr(mo, 'make_thumb_ocr', lambda: None)
