"""
IPFS Video Fetcher
Downloads videos from IPFS gateways with fallback support
"""

import os
import logging
import subprocess
import requests
from typing import Optional, List, Tuple
from pathlib import Path
from urllib.parse import urljoin

logger = logging.getLogger(__name__)

# When ffmpeg cannot fetch an HLS segment it logs "Failed to open segment",
# skips it and still exits 0. A skip over 10 s is closed up as a timestamp
# discontinuity, so the copy is simply shorter; a shorter skip leaves a gap in
# the audio. Whisper reads the audio end to end without its timestamps, so
# either way every caption after the skip comes out early by its length. The
# checks below reject such a copy so the next gateway (or a later retry) is used.

# A normal AAC track has a packet every ~23 ms; a skipped segment leaves seconds.
MAX_AUDIO_HOLE_S = 1.0
# The playlist's #EXTINF values are the segment lengths, so a complete copy is
# as long as the playlist give or take a frame.
DURATION_SLACK_S = 1.0


def parse_audio_packets(packet_csv: str) -> List[Tuple[float, float]]:
    """(pts, duration) per packet from
    `ffprobe -select_streams a:0 -show_entries packet=pts_time,duration_time -of csv=p=0`,
    sorted by pts. Rows without a usable pts are left out."""
    packets = []
    for line in packet_csv.splitlines():
        fields = line.strip().split(',')
        try:
            pts = float(fields[0])
        except (ValueError, IndexError):
            continue
        try:
            duration = float(fields[1])
        except (ValueError, IndexError):
            duration = 0.0
        packets.append((pts, duration))
    packets.sort()
    return packets


def audio_holes(packets: List[Tuple[float, float]],
                max_hole: float = MAX_AUDIO_HOLE_S) -> List[Tuple[float, float]]:
    """Gaps in the audio as (at_seconds, length_seconds). Compares the timestamps
    of neighbouring packets, not their durations: the mp4 muxer stretches the
    packet before a gap so that it looks like one long packet."""
    return [(round(a[0], 3), round(b[0] - a[0], 3))
            for a, b in zip(packets, packets[1:])
            if b[0] - a[0] > max_hole]


def playlist_seconds(playlist: str) -> float:
    """Sum of the #EXTINF durations in an HLS media playlist."""
    total = 0.0
    for line in playlist.splitlines():
        if line.startswith('#EXTINF:'):
            try:
                total += float(line[len('#EXTINF:'):].split(',')[0])
            except ValueError:
                continue
    return total


def first_variant_uri(master: str) -> Optional[str]:
    """The first rendition listed in an HLS master playlist."""
    for line in master.splitlines():
        line = line.strip()
        if line and not line.startswith('#'):
            return line
    return None


class IPFSFetcher:
    """Handles downloading videos from IPFS"""

    def __init__(self, config: dict):
        """Initialize IPFS fetcher with configuration"""
        self.gateways = config['ipfs']['gateways']
        self.timeout = config['ipfs']['timeout']
        self.ffmpeg_timeout = config['ipfs'].get('ffmpeg_timeout', 3600)
        self.ipfs_api_url = config['ipfs'].get('api_url', 'http://localhost:5001')
        self.temp_dir = Path('/app/temp')
        self.temp_dir.mkdir(exist_ok=True)

    def download_video(self, cid: str, author: str, permlink: str) -> Optional[str]:
        """
        Download video from IPFS using available gateways

        Args:
            cid: IPFS content identifier
            author: Video author
            permlink: Video permlink

        Returns:
            Path to downloaded video file, or None if failed
        """
        # Create safe filename
        filename = f"{author}_{permlink}_{cid[:8]}.mp4"
        output_path = self.temp_dir / filename

        # Skip if already exists
        if output_path.exists():
            logger.info(f"Video already exists: {filename}")
            return str(output_path)

        # Try each gateway
        for gateway in self.gateways:
            url = f"{gateway}{cid}"
            logger.info(f"Attempting to download from: {url}")

            try:
                response = requests.get(
                    url,
                    stream=True,
                    timeout=self.timeout
                )
                response.raise_for_status()

                # Download with progress
                total_size = int(response.headers.get('content-length', 0))
                downloaded = 0

                with open(output_path, 'wb') as f:
                    for chunk in response.iter_content(chunk_size=8192):
                        if chunk:
                            f.write(chunk)
                            downloaded += len(chunk)

                            # Log progress every 10MB
                            if downloaded % (10 * 1024 * 1024) == 0:
                                mb_downloaded = downloaded / (1024 * 1024)
                                logger.info(f"Downloaded {mb_downloaded:.1f} MB...")

                file_size = output_path.stat().st_size / (1024 * 1024)
                logger.info(f"Successfully downloaded: {filename} ({file_size:.1f} MB)")
                return str(output_path)

            except requests.exceptions.RequestException as e:
                logger.warning(f"Failed to download from {gateway}: {e}")
                continue

            except Exception as e:
                logger.error(f"Unexpected error downloading from {gateway}: {e}")
                continue

        logger.error(f"Failed to download video {cid} from all gateways")
        return None

    def download_hls_video(self, manifest_cid: str, author: str, permlink: str) -> Optional[str]:
        """
        Download an HLS video (embed-video collection) by fetching the m3u8 manifest
        via ffmpeg with gateway fallback.

        Args:
            manifest_cid: The manifest CID (without ipfs:// prefix)
            author: Video author
            permlink: Video permlink

        Returns:
            Path to downloaded MP4 file, or None if all gateways failed
        """
        filename = f"{author}_{permlink}_{manifest_cid[:8]}.mp4"
        output_path = self.temp_dir / filename

        if output_path.exists():
            problem = self.check_hls_copy(str(output_path), self.hls_expected_seconds(
                f"{self.gateways[0]}{manifest_cid}/manifest.m3u8") if self.gateways else None)
            if not problem:
                logger.info(f"HLS video already exists: {filename}")
                return str(output_path)
            logger.warning(f"Discarding incomplete earlier download {filename}: {problem}")
            output_path.unlink()

        for gateway in self.gateways:
            manifest_url = f"{gateway}{manifest_cid}/manifest.m3u8"
            logger.info(f"Attempting HLS download from: {manifest_url}")

            try:
                cmd = [
                    'ffmpeg', '-y',
                    '-i', manifest_url,
                    '-c', 'copy',
                    str(output_path)
                ]
                result = subprocess.run(
                    cmd,
                    capture_output=True,
                    timeout=self.ffmpeg_timeout
                )

                if result.returncode == 0 and output_path.exists() and output_path.stat().st_size > 0:
                    # Exit code 0 is not enough: ffmpeg skips segments it cannot fetch.
                    stderr = result.stderr.decode(errors='replace')
                    skipped = [l.strip() for l in stderr.splitlines() if 'Failed to open segment' in l]
                    problem = self.check_hls_copy(str(output_path),
                                                  self.hls_expected_seconds(manifest_url))
                    if problem:
                        logger.warning(f"Incomplete HLS copy from {gateway}: {problem}"
                                       + (f" (ffmpeg: {'; '.join(skipped[:5])})" if skipped else ""))
                        output_path.unlink()
                        continue
                    file_size = output_path.stat().st_size / (1024 * 1024)
                    logger.info(f"Successfully downloaded HLS: {filename} ({file_size:.1f} MB)")
                    return str(output_path)
                else:
                    logger.warning(f"ffmpeg failed for {manifest_url}: "
                                   f"{result.stderr.decode(errors='replace')[:300]}")
                    if output_path.exists():
                        output_path.unlink()

            except subprocess.TimeoutExpired:
                logger.warning(f"HLS download timed out ({self.ffmpeg_timeout}s) from {gateway}")
                if output_path.exists():
                    output_path.unlink()
            except Exception as e:
                logger.warning(f"Error downloading HLS from {gateway}: {e}")
                if output_path.exists():
                    output_path.unlink()

        logger.error(f"Failed to download HLS for manifest_cid={manifest_cid}")
        return None

    def hls_expected_seconds(self, manifest_url: str) -> Optional[float]:
        """The video's length per its HLS playlist (first rendition), or None
        when the playlist cannot be read."""
        try:
            response = requests.get(manifest_url, timeout=30)
            response.raise_for_status()
            text, url = response.text, response.url
            if '#EXTINF' not in text:
                variant = first_variant_uri(text)
                if not variant:
                    return None
                response = requests.get(urljoin(url, variant), timeout=30)
                response.raise_for_status()
                text = response.text
            return playlist_seconds(text) or None
        except Exception as e:
            logger.warning(f"Could not read the playlist length from {manifest_url}: {e}")
            return None

    def check_hls_copy(self, video_path: str,
                       expected_seconds: Optional[float] = None) -> Optional[str]:
        """Why a downloaded HLS copy is unusable for timed captions, or None when
        it is whole: no gaps in its audio and, given the playlist length, as long
        as the playlist. The length catches long skips (closed up by ffmpeg) and
        skips at the start or end; the gap check catches the rest."""
        try:
            probe = subprocess.run(
                ['ffprobe', '-v', 'error', '-select_streams', 'a:0',
                 '-show_entries', 'packet=pts_time,duration_time',
                 '-of', 'csv=p=0', video_path],
                capture_output=True, text=True, timeout=600,
            )
            length = subprocess.run(
                ['ffprobe', '-v', 'error', '-show_entries', 'format=duration',
                 '-of', 'csv=p=0', video_path],
                capture_output=True, text=True, timeout=60,
            )
        except Exception as e:
            return f"ffprobe failed: {e}"
        if probe.returncode != 0:
            return f"ffprobe failed: {probe.stderr.strip()[:200]}"

        holes = audio_holes(parse_audio_packets(probe.stdout))
        if holes:
            missing = sum(size for _, size in holes)
            at = ', '.join(f"{start:.1f}s" for start, _ in holes[:5])
            return f"{len(holes)} gap(s) in the audio, {missing:.1f}s missing, at {at}"

        if expected_seconds:
            try:
                seconds = float(length.stdout.strip())
            except ValueError:
                return f"could not read the length of {video_path}"
            if seconds < expected_seconds - DURATION_SLACK_S:
                return (f"copy is {seconds:.1f}s of the playlist's {expected_seconds:.1f}s, "
                        f"segments were skipped")
        return None

    def cleanup_video(self, video_path: str) -> bool:
        """
        Delete temporary video file

        Args:
            video_path: Path to video file

        Returns:
            True if successful
        """
        try:
            if os.path.exists(video_path):
                os.remove(video_path)
                logger.info(f"Cleaned up: {os.path.basename(video_path)}")
                return True
            return False
        except Exception as e:
            logger.error(f"Error cleaning up {video_path}: {e}")
            return False

    def add_to_ipfs(self, file_path: str) -> Optional[str]:
        """
        Add a file to the local IPFS node.
        The node pins it automatically on add.

        Returns:
            IPFS CID string, or None on failure.
        """
        try:
            with open(file_path, 'rb') as f:
                response = requests.post(
                    f"{self.ipfs_api_url}/api/v0/add",
                    files={'file': f},
                    timeout=30
                )
            response.raise_for_status()
            cid = response.json()['Hash']
            logger.info(f"Added to IPFS: {cid} ({os.path.basename(file_path)})")
            return cid
        except Exception as e:
            logger.error(f"Failed to add {file_path} to IPFS: {e}")
            return None

    def pin_remote(self, cid: str, remote_url: str,
                   file_path: Optional[str] = None) -> bool:
        """
        Get a CID pinned on a remote IPFS node.

        With file_path, the file itself is uploaded to the remote's /add
        (derived from remote_url) instead of pin-by-CID. Pin-by-CID makes the
        supernode fetch the blocks from us over bitswap, which silently stalls
        (2026-09/10: ~1.4k subtitles never reached the gateway). Same bytes and
        CIDv0 -> same CID, which is checked.

        Args:
            cid: The IPFS CID to pin (as returned by our local add).
            remote_url: Full URL of the remote pin endpoint
                        (e.g. http://65.21.201.94:5002/api/v0/pin/add)
            file_path: Local file whose content is `cid`.

        Returns:
            True if the remote now holds the CID pinned.
        """
        try:
            if file_path:
                add_url = remote_url.replace('/pin/add', '/add')
                with open(file_path, 'rb') as f:
                    response = requests.post(
                        f"{add_url}?pin=true&cid-version=0",
                        files={'file': f},
                        timeout=60
                    )
                response.raise_for_status()
                remote_cid = response.json().get('Hash')
                if remote_cid != cid:
                    logger.warning(f"Remote add CID mismatch for {os.path.basename(file_path)}: "
                                   f"local {cid}, remote {remote_cid}")
                    return False
            else:
                response = requests.post(
                    f"{remote_url}?arg={cid}",
                    timeout=30
                )
                response.raise_for_status()
            logger.info(f"Pinned remotely: {cid}")
            return True
        except Exception as e:
            logger.warning(f"Remote pin failed for {cid}: {e}")
            return False

    def get_video_info(self, video_path: str) -> dict:
        """
        Get video information using ffprobe

        Args:
            video_path: Path to video file

        Returns:
            Dictionary with video info
        """
        try:
            import ffmpeg

            probe = ffmpeg.probe(video_path)
            video_info = next(
                (stream for stream in probe['streams'] if stream['codec_type'] == 'video'),
                None
            )
            audio_info = next(
                (stream for stream in probe['streams'] if stream['codec_type'] == 'audio'),
                None
            )

            return {
                'duration': float(probe['format'].get('duration', 0)),
                'size': int(probe['format'].get('size', 0)),
                'video_codec': video_info.get('codec_name') if video_info else None,
                'audio_codec': audio_info.get('codec_name') if audio_info else None,
                'has_audio': audio_info is not None
            }

        except Exception as e:
            logger.error(f"Error getting video info: {e}")
            return {}
