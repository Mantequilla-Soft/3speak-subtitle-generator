"""
Whisper Transcriber
Handles speech-to-text transcription using faster-whisper with batched inference
"""

import re
import logging
import subprocess
from typing import List, Dict, Any, Optional, Tuple
from faster_whisper import WhisperModel, BatchedInferencePipeline, decode_audio

from translator import LANGUAGE_MAP

logger = logging.getLogger(__name__)


class NoAudioError(Exception):
    """Raised when a video file has no audio stream."""
    pass


class NoSpeechError(Exception):
    """Raised when no speech is detected in the audio."""
    pass


class Segment:
    """Represents a transcription segment with timing"""

    def __init__(self, start: float, end: float, text: str):
        self.start = start
        self.end = end
        self.text = text.strip()

    def __repr__(self):
        return f"Segment({self.start:.2f}s - {self.end:.2f}s: {self.text[:30]}...)"


class Transcriber:
    """Handles video transcription using Whisper"""

    def __init__(self, config: dict):
        """Initialize Whisper model"""
        self.config = config['models']['whisper']
        self.model = None
        self.pipeline = None
        self._load_model()

    def _load_model(self):
        """Load Whisper model with batched inference pipeline"""
        try:
            model_size = self.config['model_size']
            logger.info(f"Loading Whisper model: {model_size}")
            self.model = WhisperModel(
                model_size,
                device=self.config['device'],
                compute_type=self.config['compute_type'],
                download_root="/app/models"
            )
            self.pipeline = BatchedInferencePipeline(model=self.model)
            logger.info(f"Whisper model loaded with batched inference pipeline")
        except Exception as e:
            logger.error(f"Failed to load Whisper model: {e}")
            raise

    @staticmethod
    def has_audio_stream(video_path: str) -> bool:
        """Check if the video file contains an audio stream using ffprobe."""
        try:
            result = subprocess.run(
                ['ffprobe', '-v', 'quiet', '-select_streams', 'a',
                 '-show_entries', 'stream=index', '-of', 'csv=p=0', video_path],
                capture_output=True, text=True, timeout=30
            )
            return bool(result.stdout.strip())
        except Exception as e:
            logger.warning(f"ffprobe check failed: {e}, assuming audio exists")
            return True

    def detect_language(self, audio, hint: Optional[str] = None) -> Tuple[str, float]:
        """
        Spoken language of the audio.

        Whisper is asked over several stretches of speech (VAD-filtered, so
        intros of music or silence don't decide it), then cross-checked with
        `hint`, the language of the title/description. Whisper alone is not
        reliable enough: in tests large-v3 called an English chess video
        Yoruba (0.86) and silent clips Norwegian. When Whisper is really unsure
        and the hint is a real runner-up, the hint wins. It must not win more
        easily: Indian creators often title Malayalam or Kannada videos in
        English, and Whisper was right there at 0.85 with English at 0.04.
        """
        segments = self.config.get('language_detection_segments', 4)
        threshold = self.config.get('language_detection_threshold', 0.5)
        sure = self.config.get('language_confident_probability', 0.5)
        hint_min = self.config.get('language_hint_min_probability', 0.1)
        try:
            lang, prob, all_probs = self.model.detect_language(
                audio, vad_filter=True,
                language_detection_segments=segments,
                language_detection_threshold=threshold,
            )
        except Exception as e:
            # e.g. VAD left nothing to look at
            logger.warning(f"Language detection failed ({e}); using hint {hint or 'en'}")
            return hint or 'en', 0.0
        probs = dict(all_probs)
        logger.info(f"Whisper language: {lang} ({prob:.2f})"
                    + (f", metadata says {hint} ({probs.get(hint, 0):.2f})" if hint else ""))
        if hint and hint != lang and prob < sure and probs.get(hint, 0) >= hint_min:
            logger.info(f"Using metadata language {hint} over unsure Whisper guess {lang}")
            return hint, probs.get(hint, 0)
        return lang, prob

    def transcribe(self, video_path: str, language: str = None,
                   hint_language: Optional[str] = None,
                   hotwords: List[str] = None) -> Tuple[List[Segment], str, str]:
        """
        Transcribe video audio to text with timestamps, in whatever language is spoken.

        Args:
            video_path: Path to video file
            language: Force this spoken language (ISO 639-1), or None to detect it
            hint_language: Language of the title/description, used to settle an
                           unsure detection (see detect_language)
            hotwords: Platform-specific words to prime the model with

        Returns:
            (segments, track_language, spoken_language). track_language is the
            language of the segment text: the spoken language, or 'en' when the
            spoken one is in `translate_to_english` (Whisper can't write it well)
            or has no NLLB code (nothing could translate it onward); then Whisper
            translates the speech to English itself.

        Raises:
            NoAudioError: If the video has no audio stream
            NoSpeechError: If no speech is detected (VAD removes everything)
        """
        # Check for audio stream before attempting transcription
        if not self.has_audio_stream(video_path):
            raise NoAudioError(f"No audio stream found in {video_path}")

        try:
            audio = decode_audio(video_path)
            spoken = language or self.detect_language(audio, hint_language)[0]

            translate_set = set(self.config.get('translate_to_english') or [])
            if spoken != 'en' and (spoken in translate_set or spoken not in LANGUAGE_MAP):
                task, track = 'translate', 'en'
            else:
                task, track = 'transcribe', spoken
            logger.info(f"Starting transcription: {video_path} (spoken {spoken}"
                        + (", Whisper translates to English" if task == 'translate' else "") + ")")

            transcribe_kwargs = dict(
                language=spoken,
                task=task,
                beam_size=self.config.get('beam_size', 3),
                batch_size=self.config.get('batch_size', 16),
                word_timestamps=True,
            )

            # Prime model with platform-specific vocabulary, for English speech
            # only. large-v3 copies the prompt back as the transcript ("3Speak,
            # HBD, SPK, Hive Engine, ...") over music and over speech it
            # translates, and in front of other languages it pulls the decoder
            # into English.
            # Not as initial_prompt too: with both, large-v3 wrote "3Speak, 3Speak,
            # 3Speak" over an English video's intro music.
            if hotwords and spoken == 'en':
                transcribe_kwargs['hotwords'] = ', '.join(hotwords)
                logger.info(f"Using {len(hotwords)} hotwords for transcription")

            segments = self._run(audio, transcribe_kwargs)

            # If VAD removed all audio, retry with a more permissive VAD threshold
            # (covers quiet/background speech that the default 0.5 threshold rejected)
            if not segments:
                logger.warning("VAD produced 0 segments, retrying with permissive VAD threshold...")
                transcribe_kwargs['vad_parameters'] = dict(
                    threshold=0.1,
                    min_speech_duration_ms=100,
                    min_silence_duration_ms=500,
                )
                segments = self._run(audio, transcribe_kwargs)

            if not segments:
                raise NoSpeechError(f"No speech detected in {video_path}")

            logger.info(f"Transcription complete: {len(segments)} segments")
            return segments, track, spoken

        except (NoAudioError, NoSpeechError):
            raise
        except Exception as e:
            logger.error(f"Transcription failed: {e}")
            raise

    def _run(self, audio, transcribe_kwargs: dict) -> List[Segment]:
        """One Whisper pass; long segments are split using word timestamps."""
        max_words = self.config.get('max_words_per_segment', 8)
        segments_iterator, _info = self.pipeline.transcribe(audio, **transcribe_kwargs)
        segments = []
        for segment in segments_iterator:
            words = segment.words if segment.words else []
            if len(words) > max_words:
                segments.extend(self._split_segment(words, max_words))
            else:
                segments.append(Segment(
                    start=segment.start,
                    end=segment.end,
                    text=segment.text,
                ))
        return segments

    @staticmethod
    def _split_segment(words, max_words: int) -> List['Segment']:
        """Split a list of Word objects into shorter Segments.

        Tries to break at sentence-ending punctuation (.!?) first,
        then at clause punctuation (,;:), then at the word limit.
        """
        SENTENCE_END = re.compile(r'[.!?]$')
        CLAUSE_BREAK = re.compile(r'[,;:]$')

        segments = []
        buf = []

        def flush():
            if not buf:
                return
            text = ''.join(w.word for w in buf).strip()
            if text:
                segments.append(Segment(
                    start=buf[0].start,
                    end=buf[-1].end,
                    text=text,
                ))
            buf.clear()

        for word in words:
            buf.append(word)

            at_limit = len(buf) >= max_words
            word_text = word.word.strip()

            if SENTENCE_END.search(word_text):
                flush()
            elif at_limit and CLAUSE_BREAK.search(word_text):
                flush()
            elif at_limit:
                # Look ahead not possible; just cut here
                flush()

        flush()
        return segments

    @staticmethod
    def apply_corrections(segments: List['Segment'],
                          corrections: List[Dict[str, str]]) -> List['Segment']:
        """Apply text corrections (case-insensitive) to all segments."""
        if not corrections:
            return segments
        patterns = [
            (re.compile(re.escape(c['from']), re.IGNORECASE), c['to'])
            for c in corrections
        ]
        for seg in segments:
            for pattern, replacement in patterns:
                seg.text = pattern.sub(replacement, seg.text)
        return segments

    def get_transcript_text(self, segments: List[Segment],
                           max_duration: Optional[float] = None) -> str:
        """
        Get full transcript text from segments

        Args:
            segments: List of transcription segments
            max_duration: Optional maximum duration in seconds (for sampling)

        Returns:
            Full transcript as string
        """
        if max_duration:
            # Filter segments within duration
            filtered_segments = [
                s for s in segments if s.start < max_duration
            ]
        else:
            filtered_segments = segments

        return ' '.join(s.text for s in filtered_segments)

    def get_segments_for_language(self, segments: List[Segment]) -> List[Dict[str, Any]]:
        """
        Convert segments to dictionary format for translation

        Args:
            segments: List of Segment objects

        Returns:
            List of segment dictionaries
        """
        return [
            {
                'start': seg.start,
                'end': seg.end,
                'text': seg.text
            }
            for seg in segments
        ]
