package services.api.ai;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import play.libs.Files;
import play.libs.Files.TemporaryFile;
import services.api.ai.tts.FreeTtsSynthesizer;
import services.api.ai.tts.RobotAudioDsp;
import services.api.ai.tts.SamSynthesizer;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;

import static org.junit.Assert.*;

public class RobotVoiceSynthesisTest {

    private TemporaryFile tempFile;
    private File wavFile;

    @Before
    public void setUp() {
        tempFile = Files.singletonTemporaryFileCreator().create("test_robot", ".wav");
        wavFile = tempFile.path().toFile();
    }

    @After
    public void tearDown() {
        if (wavFile != null && wavFile.exists()) {
            wavFile.delete();
        }
    }

    @Test
    public void testTextToPhonemes() {
        List<SamSynthesizer.Phoneme> phonemes = SamSynthesizer.textToPhonemes("I am a robot");
        assertNotNull(phonemes);
        assertFalse("Phonemes list should not be empty", phonemes.isEmpty());

        // Verify known words map to dictionary phonemes
        List<SamSynthesizer.Phoneme> robotPhonemes = SamSynthesizer.textToPhonemes("robot");
        assertEquals("robot should produce 5 phonemes (R OW B AA T)", 5, robotPhonemes.size());
        assertEquals("R", robotPhonemes.get(0).name);
        assertEquals("OW", robotPhonemes.get(1).name);
    }

    @Test
    public void testSynthesizePcm() {
        short[] pcm = SamSynthesizer.synthesizePcm("Hello Data Foundry", SamSynthesizer.DEFAULT_PITCH_HZ, 1.0);
        assertNotNull(pcm);
        assertTrue("PCM sample count should be greater than 1000", pcm.length > 1000);

        // Verify there is signal variation (not silence)
        boolean nonZeroFound = false;
        for (short s : pcm) {
            if (Math.abs(s) > 100) {
                nonZeroFound = true;
                break;
            }
        }
        assertTrue("Generated PCM should contain audible signal", nonZeroFound);
    }

    @Test
    public void testPcmToWav() throws Exception {
        SamSynthesizer.synthesize("Exterminate", wavFile);
        assertTrue("WAV file must exist", wavFile.exists());
        assertTrue("WAV file must be greater than 1KB", wavFile.length() > 1000);

        byte[] bytes = java.nio.file.Files.readAllBytes(wavFile.toPath());
        ByteBuffer bb = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);

        // Check RIFF header
        assertEquals("RIFF", new String(bytes, 0, 4));
        assertEquals("WAVE", new String(bytes, 8, 4));
        assertEquals("fmt ", new String(bytes, 12, 4));

        // Format code 1 (PCM)
        assertEquals(1, bb.getShort(20));
        // 1 channel (mono)
        assertEquals(1, bb.getShort(22));
        // Sample rate
        assertEquals(SamSynthesizer.SAMPLE_RATE, bb.getInt(24));
        // 16 bits per sample
        assertEquals(16, bb.getShort(34));
    }

    @Test
    public void testRingModulationDalek() throws Exception {
        SamSynthesizer.synthesize("Data Foundry is online", wavFile);
        long initialLen = wavFile.length();

        RobotAudioDsp.applyRingModulation(wavFile, 50.0);
        assertTrue("WAV file should still exist", wavFile.exists());
        assertEquals("File length should be preserved after in-place modulation", initialLen, wavFile.length());

        byte[] bytes = java.nio.file.Files.readAllBytes(wavFile.toPath());
        assertEquals("RIFF", new String(bytes, 0, 4));
    }

    @Test
    public void testCombFilterCyborg() throws Exception {
        SamSynthesizer.synthesize("Data Foundry is online", wavFile);
        long initialLen = wavFile.length();

        RobotAudioDsp.applyCombFilter(wavFile, 3.5, 0.6);
        assertTrue("WAV file should still exist", wavFile.exists());
        assertEquals("File length should be preserved after in-place comb filtering", initialLen, wavFile.length());

        byte[] bytes = java.nio.file.Files.readAllBytes(wavFile.toPath());
        assertEquals("RIFF", new String(bytes, 0, 4));
    }

    @Test
    public void testLocalModelMetadataRecognition() {
        LocalModelMetadata metadata = new LocalModelMetadata();
        assertTrue("Metadata should recognize 'robot' as a valid placeholder",
                metadata.isPlaceholder(LocalModelMetadata.PLACEHOLDER_ROBOT));
        assertEquals("Placeholder resolution for robot should succeed",
                "robot", metadata.resolvePlaceholder("robot"));
    }

    @Test
    public void testFreeTtsSynthesis() throws Exception {
        FreeTtsSynthesizer.synthesize("Hello Data Foundry from FreeTTS", wavFile, 1.0);
        assertTrue("WAV file must exist", wavFile.exists());
        assertTrue("WAV file must be greater than 1KB", wavFile.length() > 1000);

        byte[] bytes = java.nio.file.Files.readAllBytes(wavFile.toPath());
        ByteBuffer bb = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);

        assertEquals("RIFF", new String(bytes, 0, 4));
        assertEquals("WAVE", new String(bytes, 8, 4));
        assertEquals("fmt ", new String(bytes, 12, 4));
        assertEquals(1, bb.getShort(20)); // PCM format
        assertEquals(1, bb.getShort(22)); // Mono
        assertEquals(16000, bb.getInt(24)); // 16kHz
    }

    @Test
    public void testFreeTtsInputSanitizationAndLimit() throws Exception {
        // Test HTML/XML stripping
        String inputWithTags = "<p>Hello <script>alert(1)</script> world!</p>";
        FreeTtsSynthesizer.synthesize(inputWithTags, wavFile, 1.0);
        assertTrue("Sanitized input should produce valid WAV file", wavFile.exists() && wavFile.length() > 1000);

        // Test long input beyond 1024 characters
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 150; i++) {
            sb.append("Data Foundry robot voice. ");
        }
        assertTrue("Input should exceed 1024 chars", sb.length() > 1024);
        FreeTtsSynthesizer.synthesize(sb.toString(), wavFile, 1.0);
        assertTrue("Truncated input should produce valid WAV file", wavFile.exists() && wavFile.length() > 1000);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testFreeTtsEmptyInputThrows() throws Exception {
        FreeTtsSynthesizer.synthesize("   ", wavFile, 1.0);
    }

    @Test
    public void testFreeTtsDalekRingModulation() throws Exception {
        FreeTtsSynthesizer.synthesize("Exterminate all intruders", wavFile, 1.0);
        long initialLen = wavFile.length();
        assertTrue("Initial file should exist", wavFile.exists() && initialLen > 1000);

        RobotAudioDsp.applyRingModulation(wavFile, 45.0);
        assertTrue("File should still exist after Dalek DSP", wavFile.exists());
        assertEquals("File length should be preserved", initialLen, wavFile.length());
    }

    @Test
    public void testFreeTtsCyborgCombFilter() throws Exception {
        FreeTtsSynthesizer.synthesize("Resistance is futile", wavFile, 1.0);
        long initialLen = wavFile.length();
        assertTrue("Initial file should exist", wavFile.exists() && initialLen > 1000);

        RobotAudioDsp.applyCombFilter(wavFile, 3.5, 0.55);
        assertTrue("File should still exist after Cyborg DSP", wavFile.exists());
        assertEquals("File length should be preserved", initialLen, wavFile.length());
    }
}
