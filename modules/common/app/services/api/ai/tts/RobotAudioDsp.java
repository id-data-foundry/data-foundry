package services.api.ai.tts;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;

/**
 * Pure Java Audio DSP processor for Robotic Voice effects.
 * Provides in-memory PCM transformations such as Ring Modulation (Dalek effect)
 * and Resonant Comb Filtering (Metallic Cyborg chassis) with zero external dependencies.
 */
public class RobotAudioDsp {

    /**
     * Applies Ring Modulation (Dalek effect) directly to a 16-bit PCM WAV file.
     *
     * @param wavFile Target WAV file to read and rewrite in-place
     * @param carrierHz Frequency of the modulation carrier (e.g. 50.0 Hz)
     * @throws IOException If file I/O or parsing fails
     */
    public static void applyRingModulation(File wavFile, double carrierHz) throws IOException {
        PcmAudio audio = readWav(wavFile);
        if (audio == null || audio.samples.length == 0) return;

        double omega = 2.0 * Math.PI * carrierHz / audio.sampleRate;
        for (int i = 0; i < audio.samples.length; i++) {
            double modulation = Math.sin(i * omega);
            double val = audio.samples[i] * modulation;
            audio.samples[i] = (short) Math.max(Short.MIN_VALUE, Math.min(Short.MAX_VALUE, (int) val));
        }

        writeWav(wavFile, audio);
    }

    /**
     * Applies a Resonant Comb Filter / Flanger (Metallic Cyborg effect) to a 16-bit PCM WAV file.
     *
     * @param wavFile Target WAV file to read and rewrite in-place
     * @param delayMs Delay in milliseconds (e.g. 3.5 ms for sharp metallic resonance)
     * @param feedback Feedback gain (0.0 to 0.8)
     * @throws IOException If file I/O or parsing fails
     */
    public static void applyCombFilter(File wavFile, double delayMs, double feedback) throws IOException {
        PcmAudio audio = readWav(wavFile);
        if (audio == null || audio.samples.length == 0) return;

        int delaySamples = (int) (delayMs * audio.sampleRate / 1000.0);
        if (delaySamples < 1) delaySamples = 1;

        short[] out = new short[audio.samples.length];
        double dry = 0.7;
        double fb = Math.min(0.85, Math.max(0.0, feedback));

        for (int i = 0; i < audio.samples.length; i++) {
            double delayed = (i >= delaySamples) ? out[i - delaySamples] : 0.0;
            double val = (audio.samples[i] * dry) + (delayed * fb);
            out[i] = (short) Math.max(Short.MIN_VALUE, Math.min(Short.MAX_VALUE, (int) val));
        }

        audio.samples = out;
        writeWav(wavFile, audio);
    }

    /**
     * Internal container for parsed PCM audio data.
     */
    private static class PcmAudio {
        int sampleRate;
        short[] samples;

        PcmAudio(int sampleRate, short[] samples) {
            this.sampleRate = sampleRate;
            this.samples = samples;
        }
    }

    /**
     * Parses a standard 16-bit PCM WAV file into a PcmAudio object.
     */
    private static PcmAudio readWav(File file) throws IOException {
        byte[] bytes = Files.readAllBytes(file.toPath());
        if (bytes.length < 44) {
            throw new IOException("File too small to be a valid WAV file: " + file.getName());
        }

        ByteBuffer bb = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        // Verify 'RIFF'
        if (bb.getInt(0) != 0x46464952) { // "RIFF" in LE
            throw new IOException("Not a valid RIFF file: " + file.getName());
        }

        // Find "data" chunk
        int sampleRate = bb.getInt(24);
        int dataOffset = 12;
        int dataSize = 0;

        while (dataOffset < bytes.length - 8) {
            int chunkId = bb.getInt(dataOffset);
            int chunkSize = bb.getInt(dataOffset + 4);
            if (chunkId == 0x61746164) { // "data" in LE
                dataOffset += 8;
                dataSize = chunkSize;
                break;
            }
            dataOffset += 8 + chunkSize;
        }

        if (dataSize <= 0 || dataOffset + dataSize > bytes.length) {
            dataOffset = 44;
            dataSize = bytes.length - 44;
        }

        int numSamples = dataSize / 2;
        short[] samples = new short[numSamples];
        for (int i = 0; i < numSamples; i++) {
            samples[i] = bb.getShort(dataOffset + i * 2);
        }

        return new PcmAudio(sampleRate, samples);
    }

    /**
     * Writes 16-bit PCM audio back to standard WAV format.
     */
    private static void writeWav(File file, PcmAudio audio) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(baos);

        int totalAudioLen = audio.samples.length * 2;
        int totalDataLen = totalAudioLen + 36;
        int byteRate = audio.sampleRate * 2;

        dos.writeBytes("RIFF");
        dos.writeInt(Integer.reverseBytes(totalDataLen));
        dos.writeBytes("WAVE");
        dos.writeBytes("fmt ");
        dos.writeInt(Integer.reverseBytes(16));
        dos.writeShort(Short.reverseBytes((short) 1)); // PCM
        dos.writeShort(Short.reverseBytes((short) 1)); // Mono
        dos.writeInt(Integer.reverseBytes(audio.sampleRate));
        dos.writeInt(Integer.reverseBytes(byteRate));
        dos.writeShort(Short.reverseBytes((short) 2)); // BlockAlign
        dos.writeShort(Short.reverseBytes((short) 16)); // 16-bit
        dos.writeBytes("data");
        dos.writeInt(Integer.reverseBytes(totalAudioLen));

        for (short s : audio.samples) {
            dos.writeShort(Short.reverseBytes(s));
        }
        dos.flush();

        try (FileOutputStream fos = new FileOutputStream(file)) {
            fos.write(baos.toByteArray());
        }
    }
}
