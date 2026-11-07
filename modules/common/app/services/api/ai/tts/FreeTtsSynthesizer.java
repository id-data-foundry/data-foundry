package services.api.ai.tts;

import com.sun.speech.freetts.Voice;
import com.sun.speech.freetts.VoiceManager;
import com.sun.speech.freetts.audio.SingleFileAudioPlayer;
import play.Logger;

import javax.sound.sampled.AudioFileFormat;
import java.io.File;
import java.io.IOException;

/**
 * High-intelligibility diphone concatenative text-to-speech synthesizer using FreeTTS.
 * Produces crisp, clear 16kHz speech with classic robotic computer timbre.
 */
public class FreeTtsSynthesizer {

    private static final Logger.ALogger logger = Logger.of(FreeTtsSynthesizer.class);

    /**
     * Maximum input length to prevent Denial of Service (DoS) and excessive memory usage.
     */
    public static final int MAX_INPUT_LENGTH = 1024;

    private static final String VOICE_NAME = "kevin16";
    private static final float DEFAULT_WORDS_PER_MINUTE = 150.0f;

    static {
        // Register the 16kHz Kevin diphone voice directory
        System.setProperty(
            "freetts.voices",
            "com.sun.speech.freetts.en.us.cmu_us_kal.KevinVoiceDirectory"
        );
    }

    /**
     * Synthesizes the given text to a WAV file using FreeTTS.
     *
     * @param rawText    the text to speak (max 1,024 characters; tags stripped)
     * @param outputFile the destination file to write the WAV audio to
     * @param speed      playback speed multiplier (default 1.0)
     * @throws IOException if synthesis or file output fails
     */
    public static synchronized void synthesize(String rawText, File outputFile, double speed) throws IOException {
        if (rawText == null || rawText.trim().isEmpty()) {
            throw new IllegalArgumentException("Input text cannot be empty.");
        }

        // 1. Sanitize text: clamp length and strip any XML/HTML tags or control characters
        String text = rawText.trim();
        if (text.length() > MAX_INPUT_LENGTH) {
            text = text.substring(0, MAX_INPUT_LENGTH);
        }
        text = text.replaceAll("<[^>]*>", " ").replaceAll("[\\p{Cntrl}&&[^\r\n\t]]", "").trim();

        if (text.isEmpty()) {
            throw new IllegalArgumentException("Input text contains no pronounceable characters.");
        }

        VoiceManager voiceManager = VoiceManager.getInstance();
        Voice voice = voiceManager.getVoice(VOICE_NAME);

        if (voice == null) {
            throw new IOException("FreeTTS voice '" + VOICE_NAME + "' could not be loaded.");
        }

        SingleFileAudioPlayer player = null;
        try {
            voice.allocate();

            if (speed > 0.2 && speed < 3.0) {
                voice.setRate((float) (DEFAULT_WORDS_PER_MINUTE * speed));
            }

            // SingleFileAudioPlayer appends .wav automatically, so strip extension if present
            String basePath = outputFile.getAbsolutePath();
            if (basePath.toLowerCase().endsWith(".wav")) {
                basePath = basePath.substring(0, basePath.length() - 4);
            }

            player = new SingleFileAudioPlayer(basePath, AudioFileFormat.Type.WAVE);
            voice.setAudioPlayer(player);

            boolean success = voice.speak(text);
            if (!success) {
                logger.warn("FreeTTS voice.speak returned false for input length {}", text.length());
            }
        } catch (Exception e) {
            logger.error("FreeTTS synthesis failed: {}", e.getMessage(), e);
            throw new IOException("FreeTTS synthesis error: " + e.getMessage(), e);
        } finally {
            if (player != null) {
                try {
                    player.close();
                } catch (Exception e) {
                    logger.debug("Error closing SingleFileAudioPlayer: {}", e.getMessage());
                }
            }
            try {
                voice.deallocate();
            } catch (Exception e) {
                logger.debug("Error deallocating FreeTTS voice: {}", e.getMessage());
            }
        }
    }
}
