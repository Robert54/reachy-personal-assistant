import base64
import logging
import time
from pipecat.processors.frame_processor import FrameProcessor, FrameDirection
from pipecat.frames.frames import (
    AudioRawFrame, 
    Frame,
    BotStartedSpeakingFrame,
    BotStoppedSpeakingFrame,
    UserStartedSpeakingFrame
)
from .reachy_service import ReachyService
logger = logging.getLogger(__name__)

class ReachyWobblerProcessor(FrameProcessor):
    def __init__(self):
        super().__init__()
        self.service = ReachyService.get_instance()
        # Attempt connection on initialization
        if not self.service.connected:
            self.service.connect()
        
        # Track bot speaking state
        self.bot_is_speaking = False
        self._last_bot_audio_ts = 0.0
    
    def reset_state(self):
        """Reset processor state (called on disconnect)."""
        self.bot_is_speaking = False
        self._last_bot_audio_ts = 0.0

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        await super().process_frame(frame, direction)
        
        # Track bot speaking state
        if isinstance(frame, BotStartedSpeakingFrame):
            self.bot_is_speaking = True
            self._last_bot_audio_ts = time.monotonic()
            self.service.reset_wobbler()
            
        elif isinstance(frame, BotStoppedSpeakingFrame):
            self.bot_is_speaking = False
            self.service.reset_wobbler()
            self.service.set_listening_pose()
            
        elif isinstance(frame, UserStartedSpeakingFrame):
            if self.bot_is_speaking:
                logger.debug("Ignoring UserStartedSpeakingFrame while bot is speaking")
            else:
                self.bot_is_speaking = False
                self.service.reset_wobbler()
                self.service.set_listening_pose()
        
        # Only feed audio if bot is actively speaking
        elif isinstance(frame, AudioRawFrame) and direction == FrameDirection.DOWNSTREAM:
            if self.bot_is_speaking:
                self._last_bot_audio_ts = time.monotonic()
                # Feed all bot speech chunks to avoid starving long utterances.
                b64_audio = base64.b64encode(frame.audio).decode('utf-8')
                self.service.feed_audio(b64_audio)

        await self.push_frame(frame, direction)
