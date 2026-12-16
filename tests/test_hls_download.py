"""
Tests for the HLS download checks: ffmpeg skips a segment it cannot fetch and
still exits 0, which used to shift every later caption early by that segment.

    python3 -m unittest discover -s tests -v

The end-to-end cases need ffmpeg/ffprobe and are skipped without them.
"""

import functools
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import HTTPServer, SimpleHTTPRequestHandler
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))

from ipfs_fetcher import (  # noqa: E402
    IPFSFetcher,
    audio_holes,
    first_variant_uri,
    parse_audio_packets,
    playlist_seconds,
)


class TestPacketParsing(unittest.TestCase):
    def test_reads_pts_and_duration_and_skips_unusable_rows(self):
        csv = "0.000000,0.023220\n0.023220,0.023220,\nN/A,0.023220\n\n0.046440\n"
        self.assertEqual(parse_audio_packets(csv),
                         [(0.0, 0.02322), (0.02322, 0.02322), (0.04644, 0.0)])

    def test_sorts_by_pts(self):
        self.assertEqual(parse_audio_packets("2.0,0.5\n1.0,0.5\n"), [(1.0, 0.5), (2.0, 0.5)])


class TestAudioHoles(unittest.TestCase):
    def frames(self, start, count, step=0.02322):
        return [(round(start + i * step, 5), step) for i in range(count)]

    def test_continuous_audio_has_no_holes(self):
        self.assertEqual(audio_holes(self.frames(0, 500)), [])

    def test_skipped_segment_is_found_even_when_the_packet_before_it_is_stretched(self):
        before = self.frames(0, 100)
        # The mp4 muxer gives the last packet before a gap the gap's length.
        before[-1] = (before[-1][0], 20.8)
        after = self.frames(before[-1][0] + 20.8, 100)
        holes = audio_holes(before + after)
        self.assertEqual(len(holes), 1)
        self.assertAlmostEqual(holes[0][0], before[-1][0], places=2)
        self.assertAlmostEqual(holes[0][1], 20.8, places=2)

    def test_short_jitter_is_not_a_hole(self):
        packets = self.frames(0, 10) + self.frames(0.6, 10)
        self.assertEqual(audio_holes(packets), [])


class TestPlaylists(unittest.TestCase):
    MASTER = ("#EXTM3U\n#EXT-X-VERSION:3\n"
              "#EXT-X-STREAM-INF:BANDWIDTH=1800000,RESOLUTION=854x480\n480p/index.m3u8\n"
              "#EXT-X-STREAM-INF:BANDWIDTH=800000,RESOLUTION=640x360\n360p/index.m3u8\n")
    MEDIA = ("#EXTM3U\n#EXT-X-TARGETDURATION:21\n#EXTINF:20.833333,\n480p_0.ts\n"
             "#EXTINF:10.416667,\n480p_1.ts\n#EXTINF:8.458333,\n480p_2.ts\n#EXT-X-ENDLIST\n")

    def test_first_variant(self):
        self.assertEqual(first_variant_uri(self.MASTER), '480p/index.m3u8')
        self.assertIsNone(first_variant_uri("#EXTM3U\n"))

    def test_playlist_seconds_sums_extinf(self):
        self.assertAlmostEqual(playlist_seconds(self.MEDIA), 39.708333, places=5)
        self.assertEqual(playlist_seconds(self.MASTER), 0.0)


class _QuietHandler(SimpleHTTPRequestHandler):
    def log_message(self, *args):
        pass


@unittest.skipUnless(shutil.which('ffmpeg') and shutil.which('ffprobe'), 'needs ffmpeg and ffprobe')
class TestDownloadEndToEnd(unittest.TestCase):
    """A 20 s HLS video in 2 s segments, served over HTTP as fake gateways:
    good/<cid>, plus copies with the first, a middle or the last segment gone."""

    SEGMENTS = 10

    @classmethod
    def setUpClass(cls):
        cls.root = Path(tempfile.mkdtemp(prefix='hls-test-'))
        good = cls.root / 'good' / 'cid'
        (good / '480p').mkdir(parents=True)
        subprocess.run(
            ['ffmpeg', '-v', 'error', '-y',
             '-f', 'lavfi', '-i', 'testsrc=size=160x90:rate=25',
             '-f', 'lavfi', '-i', 'sine=frequency=440:sample_rate=44100',
             '-t', str(2 * cls.SEGMENTS),
             '-c:v', 'libx264', '-g', '50', '-keyint_min', '50', '-sc_threshold', '0',
             '-c:a', 'aac', '-ar', '44100',
             '-f', 'hls', '-hls_time', '2', '-hls_playlist_type', 'vod',
             '-hls_segment_filename', str(good / '480p' / 'seg_%d.ts'),
             str(good / '480p' / 'index.m3u8')],
            check=True, capture_output=True,
        )
        (good / 'manifest.m3u8').write_text(
            "#EXTM3U\n#EXT-X-VERSION:3\n"
            "#EXT-X-STREAM-INF:BANDWIDTH=500000,RESOLUTION=160x90\n480p/index.m3u8\n")
        # A recording whose own audio stops 5 s before the picture does.
        short = cls.root / 'shortaudio' / 'cid'
        (short / '480p').mkdir(parents=True)
        subprocess.run(
            ['ffmpeg', '-v', 'error', '-y',
             '-f', 'lavfi', '-i', 'testsrc=size=160x90:rate=25',
             '-f', 'lavfi', '-i', f'sine=frequency=440:sample_rate=44100:duration={2 * cls.SEGMENTS - 5}',
             '-t', str(2 * cls.SEGMENTS),
             '-c:v', 'libx264', '-g', '50', '-keyint_min', '50', '-sc_threshold', '0',
             '-c:a', 'aac', '-ar', '44100',
             '-f', 'hls', '-hls_time', '2', '-hls_playlist_type', 'vod',
             '-hls_segment_filename', str(short / '480p' / 'seg_%d.ts'),
             str(short / '480p' / 'index.m3u8')],
            check=True, capture_output=True,
        )
        shutil.copy(good / 'manifest.m3u8', short / 'manifest.m3u8')
        # Real 3Speak segments run 10-20 s: ffmpeg closes up a skip that long.
        long_ = cls.root / 'long' / 'cid'
        (long_ / '480p').mkdir(parents=True)
        subprocess.run(
            ['ffmpeg', '-v', 'error', '-y',
             '-f', 'lavfi', '-i', 'testsrc=size=160x90:rate=25',
             '-f', 'lavfi', '-i', 'sine=frequency=440:sample_rate=44100',
             '-t', '36',
             '-c:v', 'libx264', '-g', '300', '-keyint_min', '300', '-sc_threshold', '0',
             '-c:a', 'aac', '-ar', '44100',
             '-f', 'hls', '-hls_time', '12', '-hls_playlist_type', 'vod',
             '-hls_segment_filename', str(long_ / '480p' / 'seg_%d.ts'),
             str(long_ / '480p' / 'index.m3u8')],
            check=True, capture_output=True,
        )
        shutil.copy(good / 'manifest.m3u8', long_ / 'manifest.m3u8')
        shutil.copytree(cls.root / 'long', cls.root / 'longmiddle')
        (cls.root / 'longmiddle' / 'cid' / '480p' / 'seg_1.ts').unlink()
        for name, seg in (('first', 0), ('middle', 4), ('last', cls.SEGMENTS - 1)):
            shutil.copytree(cls.root / 'good', cls.root / name)
            (cls.root / name / 'cid' / '480p' / f'seg_{seg}.ts').unlink()

        handler = functools.partial(_QuietHandler, directory=str(cls.root))
        cls.server = HTTPServer(('127.0.0.1', 0), handler)
        cls.base = f"http://127.0.0.1:{cls.server.server_address[1]}/"
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        shutil.rmtree(cls.root, ignore_errors=True)

    def fetcher(self, *gateways):
        f = IPFSFetcher.__new__(IPFSFetcher)  # skip __init__: it creates /app/temp
        f.gateways = [self.base + g + '/' for g in gateways]
        f.timeout = 30
        f.ffmpeg_timeout = 120
        f.ipfs_api_url = 'http://127.0.0.1:9'
        f.temp_dir = Path(tempfile.mkdtemp(prefix='hls-out-', dir=self.root))
        return f

    def remux(self, gateway):
        out = self.root / f'{gateway}.mp4'
        result = subprocess.run(
            ['ffmpeg', '-y', '-i', f'{self.base}{gateway}/cid/manifest.m3u8', '-c', 'copy', str(out)],
            capture_output=True,
        )
        return result, out

    def test_ffmpeg_exits_0_despite_a_missing_segment(self):
        # The behaviour the checks exist for; if a future ffmpeg fails here instead, fine.
        result, out = self.remux('middle')
        self.assertEqual(result.returncode, 0)
        self.assertIn(b'Failed to open segment', result.stderr)
        self.assertTrue(out.exists())

    def test_complete_copy_passes(self):
        f = self.fetcher('good')
        _, out = self.remux('good')
        expected = f.hls_expected_seconds(f'{self.base}good/cid/manifest.m3u8')
        self.assertAlmostEqual(expected, 2.0 * self.SEGMENTS, delta=0.5)
        self.assertIsNone(f.check_hls_copy(str(out), expected))

    def test_audio_that_ends_early_in_the_video_itself_passes(self):
        f = self.fetcher('shortaudio')
        _, out = self.remux('shortaudio')
        expected = f.hls_expected_seconds(f'{self.base}shortaudio/cid/manifest.m3u8')
        self.assertIsNone(f.check_hls_copy(str(out), expected))

    def test_missing_middle_segment_is_a_gap(self):
        f = self.fetcher('middle')
        _, out = self.remux('middle')
        problem = f.check_hls_copy(str(out))
        self.assertIsNotNone(problem)
        self.assertIn('gap', problem)

    def test_long_skipped_segment_is_closed_up_and_caught_by_the_playlist_length(self):
        f = self.fetcher('longmiddle')
        _, out = self.remux('longmiddle')
        self.assertIsNone(f.check_hls_copy(str(out)))  # no gap left in the copy
        expected = f.hls_expected_seconds(f'{self.base}longmiddle/cid/manifest.m3u8')
        self.assertAlmostEqual(expected, 36.0, delta=0.5)
        problem = f.check_hls_copy(str(out), expected)
        self.assertIsNotNone(problem)
        self.assertIn('skipped', problem)
        self.assertIsNone(f.check_hls_copy(str(self.remux('long')[1]), expected))

    def test_missing_first_or_last_segment_is_caught_by_the_playlist_length(self):
        for gateway in ('first', 'last'):
            with self.subTest(gateway=gateway):
                f = self.fetcher(gateway)
                _, out = self.remux(gateway)
                # No gap inside the copy: ffmpeg starts it at 0 either way.
                self.assertIsNone(f.check_hls_copy(str(out)))
                expected = f.hls_expected_seconds(f'{self.base}{gateway}/cid/manifest.m3u8')
                problem = f.check_hls_copy(str(out), expected)
                self.assertIsNotNone(problem)
                self.assertIn('skipped', problem)

    def test_download_moves_on_to_a_gateway_with_the_whole_video(self):
        f = self.fetcher('middle', 'good')
        path = f.download_hls_video('cid', 'author', 'permlink')
        self.assertIsNotNone(path)
        self.assertIsNone(f.check_hls_copy(path, 2.0 * self.SEGMENTS))

    def test_download_fails_when_every_gateway_misses_a_segment(self):
        f = self.fetcher('middle', 'last')
        self.assertIsNone(f.download_hls_video('cid', 'author', 'permlink'))
        self.assertEqual(list(f.temp_dir.iterdir()), [])

    def test_a_shortened_earlier_download_is_replaced(self):
        f = self.fetcher('long')
        _, broken = self.remux('longmiddle')
        cached = f.temp_dir / 'author_permlink_cid.mp4'
        shutil.copy(broken, cached)
        path = f.download_hls_video('cid', 'author', 'permlink')
        self.assertEqual(path, str(cached))
        self.assertIsNone(f.check_hls_copy(path, 36.0))

    def test_an_incomplete_earlier_download_is_replaced(self):
        f = self.fetcher('good')
        _, broken = self.remux('middle')
        cached = f.temp_dir / 'author_permlink_cid.mp4'
        shutil.copy(broken, cached)
        path = f.download_hls_video('cid', 'author', 'permlink')
        self.assertEqual(path, str(cached))
        self.assertIsNone(f.check_hls_copy(path, 2.0 * self.SEGMENTS))


if __name__ == '__main__':
    unittest.main()
