package services.api.ai.tts;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

/**
 * Pure Java Formant Speech Synthesizer for Robotic Voices.
 * Emulates vintage 8-bit rule-based formant speech synthesis (SAM / Klatt model)
 * with zero external dependencies and in-process sub-millisecond execution.
 */
public class SamSynthesizer {

    public static final int SAMPLE_RATE = 22050;
    public static final double DEFAULT_PITCH_HZ = 105.0; // Monotone robot pitch

    public static class Phoneme {
        public final String name;
        public final double f1, f2, f3; // Formant frequencies (Hz)
        public final double b1, b2, b3; // Formant bandwidths (Hz)
        public final double av;         // Voiced amplitude (0.0 to 1.0)
        public final double an;         // Noise amplitude (0.0 to 1.0)
        public final int durationMs;

        public Phoneme(String name, double f1, double f2, double f3, double av, double an, int durationMs) {
            this.name = name;
            this.f1 = f1;
            this.f2 = f2;
            this.f3 = f3;
            this.b1 = 80;
            this.b2 = 110;
            this.b3 = 140;
            this.av = av;
            this.an = an;
            this.durationMs = durationMs;
        }
    }

    private static final Map<String, Phoneme> PHONEMES = new HashMap<>();
    static {
        // Vowels
        PHONEMES.put("IY", new Phoneme("IY", 270, 2290, 3010, 1.0, 0.0, 140)); // beet
        PHONEMES.put("IH", new Phoneme("IH", 390, 1990, 2550, 1.0, 0.0, 120)); // bit
        PHONEMES.put("EH", new Phoneme("EH", 530, 1840, 2480, 1.0, 0.0, 130)); // bet
        PHONEMES.put("AE", new Phoneme("AE", 660, 1720, 2410, 1.0, 0.0, 150)); // bat
        PHONEMES.put("AA", new Phoneme("AA", 730, 1090, 2440, 1.0, 0.0, 160)); // father
        PHONEMES.put("AH", new Phoneme("AH", 520, 1190, 2390, 1.0, 0.0, 110)); // but
        PHONEMES.put("AO", new Phoneme("AO", 570, 840, 2410, 1.0, 0.0, 150));  // bought
        PHONEMES.put("UH", new Phoneme("UH", 440, 1020, 2240, 1.0, 0.0, 120)); // book
        PHONEMES.put("UW", new Phoneme("UW", 300, 870, 2240, 1.0, 0.0, 140));  // boot
        PHONEMES.put("ER", new Phoneme("ER", 490, 1350, 1690, 1.0, 0.0, 140)); // bird
        PHONEMES.put("EY", new Phoneme("EY", 450, 2000, 2600, 1.0, 0.0, 160)); // bait
        PHONEMES.put("AY", new Phoneme("AY", 700, 1400, 2500, 1.0, 0.0, 170)); // bite
        PHONEMES.put("OW", new Phoneme("OW", 500, 950, 2400, 1.0, 0.0, 160));  // boat
        PHONEMES.put("AW", new Phoneme("AW", 700, 1100, 2400, 1.0, 0.0, 170)); // cow
        PHONEMES.put("OY", new Phoneme("OY", 550, 1300, 2500, 1.0, 0.0, 170)); // boy

        // Sonorants / Nasals
        PHONEMES.put("M", new Phoneme("M", 280, 1000, 2200, 0.7, 0.0, 100));
        PHONEMES.put("N", new Phoneme("N", 300, 1400, 2200, 0.7, 0.0, 100));
        PHONEMES.put("NG", new Phoneme("NG", 300, 2000, 2600, 0.7, 0.0, 100));
        PHONEMES.put("L", new Phoneme("L", 380, 1100, 2600, 0.8, 0.0, 110));
        PHONEMES.put("R", new Phoneme("R", 420, 1300, 1600, 0.8, 0.0, 110));
        PHONEMES.put("W", new Phoneme("W", 300, 700, 2200, 0.8, 0.0, 100));
        PHONEMES.put("Y", new Phoneme("Y", 280, 2200, 2900, 0.8, 0.0, 100));

        // Fricatives (Voiceless & Voiced)
        PHONEMES.put("S", new Phoneme("S", 250, 4000, 5000, 0.0, 0.9, 130));
        PHONEMES.put("SH", new Phoneme("SH", 300, 2500, 3500, 0.0, 0.9, 130));
        PHONEMES.put("F", new Phoneme("F", 300, 1500, 2800, 0.0, 0.6, 110));
        PHONEMES.put("TH", new Phoneme("TH", 300, 2000, 3200, 0.0, 0.6, 110));
        PHONEMES.put("Z", new Phoneme("Z", 350, 3800, 4800, 0.5, 0.7, 120));
        PHONEMES.put("ZH", new Phoneme("ZH", 350, 2500, 3500, 0.5, 0.7, 120));
        PHONEMES.put("V", new Phoneme("V", 350, 1500, 2600, 0.6, 0.5, 100));
        PHONEMES.put("DH", new Phoneme("DH", 350, 1800, 2800, 0.6, 0.5, 90));
        PHONEMES.put("HH", new Phoneme("HH", 400, 1600, 2500, 0.0, 0.5, 90));

        // Plosives / Stops
        PHONEMES.put("P", new Phoneme("P", 300, 800, 2200, 0.0, 0.7, 70));
        PHONEMES.put("T", new Phoneme("T", 300, 2500, 3500, 0.0, 0.8, 70));
        PHONEMES.put("K", new Phoneme("K", 300, 1800, 2800, 0.0, 0.8, 80));
        PHONEMES.put("B", new Phoneme("B", 250, 1000, 2200, 0.5, 0.4, 70));
        PHONEMES.put("D", new Phoneme("D", 250, 1700, 2600, 0.5, 0.5, 70));
        PHONEMES.put("G", new Phoneme("G", 250, 1800, 2500, 0.5, 0.5, 80));
        PHONEMES.put("CH", new Phoneme("CH", 300, 2500, 3500, 0.0, 0.9, 120));
        PHONEMES.put("JH", new Phoneme("JH", 350, 2400, 3300, 0.5, 0.7, 120));

        // Silence / Pause
        PHONEMES.put("PAUSE", new Phoneme("PAUSE", 0, 0, 0, 0.0, 0.0, 80));
    }

    private static final Map<String, String[]> DICTIONARY = new HashMap<>();
    static {
        DICTIONARY.put("i", new String[]{"AY"});
        DICTIONARY.put("am", new String[]{"AE", "M"});
        DICTIONARY.put("a", new String[]{"AH"});
        DICTIONARY.put("an", new String[]{"AE", "N"});
        DICTIONARY.put("the", new String[]{"DH", "AH"});
        DICTIONARY.put("to", new String[]{"T", "UW"});
        DICTIONARY.put("of", new String[]{"AH", "V"});
        DICTIONARY.put("in", new String[]{"IH", "N"});
        DICTIONARY.put("is", new String[]{"IH", "Z"});
        DICTIONARY.put("it", new String[]{"IH", "T"});
        DICTIONARY.put("you", new String[]{"Y", "UW"});
        DICTIONARY.put("that", new String[]{"DH", "AE", "T"});
        DICTIONARY.put("he", new String[]{"HH", "IY"});
        DICTIONARY.put("was", new String[]{"W", "AA", "Z"});
        DICTIONARY.put("for", new String[]{"F", "AO", "R"});
        DICTIONARY.put("on", new String[]{"AA", "N"});
        DICTIONARY.put("are", new String[]{"AA", "R"});
        DICTIONARY.put("as", new String[]{"AE", "Z"});
        DICTIONARY.put("with", new String[]{"W", "IH", "DH"});
        DICTIONARY.put("his", new String[]{"HH", "IH", "Z"});
        DICTIONARY.put("they", new String[]{"DH", "EY"});
        DICTIONARY.put("at", new String[]{"AE", "T"});
        DICTIONARY.put("be", new String[]{"B", "IY"});
        DICTIONARY.put("this", new String[]{"DH", "IH", "S"});
        DICTIONARY.put("from", new String[]{"F", "R", "AH", "M"});
        DICTIONARY.put("or", new String[]{"AO", "R"});
        DICTIONARY.put("one", new String[]{"W", "AH", "N"});
        DICTIONARY.put("had", new String[]{"HH", "AE", "D"});
        DICTIONARY.put("by", new String[]{"B", "AY"});
        DICTIONARY.put("word", new String[]{"W", "ER", "D"});
        DICTIONARY.put("but", new String[]{"B", "AH", "T"});
        DICTIONARY.put("not", new String[]{"N", "AA", "T"});
        DICTIONARY.put("what", new String[]{"W", "AH", "T"});
        DICTIONARY.put("all", new String[]{"AO", "L"});
        DICTIONARY.put("were", new String[]{"W", "ER"});
        DICTIONARY.put("we", new String[]{"W", "IY"});
        DICTIONARY.put("when", new String[]{"W", "EH", "N"});
        DICTIONARY.put("your", new String[]{"Y", "AO", "R"});
        DICTIONARY.put("can", new String[]{"K", "AE", "N"});
        DICTIONARY.put("said", new String[]{"S", "EH", "D"});
        DICTIONARY.put("there", new String[]{"DH", "EH", "R"});
        DICTIONARY.put("use", new String[]{"Y", "UW", "Z"});
        DICTIONARY.put("yes", new String[]{"Y", "EH", "S"});
        DICTIONARY.put("no", new String[]{"N", "OW"});

        // Robotics & Platform Words
        DICTIONARY.put("robot", new String[]{"R", "OW", "B", "AA", "T"});
        DICTIONARY.put("robotic", new String[]{"R", "OW", "B", "AA", "T", "IH", "K"});
        DICTIONARY.put("data", new String[]{"D", "EY", "T", "AH"});
        DICTIONARY.put("foundry", new String[]{"F", "AW", "N", "D", "R", "IY"});
        DICTIONARY.put("online", new String[]{"AA", "N", "L", "AY", "N"});
        DICTIONARY.put("operational", new String[]{"AA", "P", "ER", "EY", "SH", "AH", "N", "AH", "L"});
        DICTIONARY.put("hello", new String[]{"HH", "EH", "L", "OW"});
        DICTIONARY.put("world", new String[]{"W", "ER", "L", "D"});
        DICTIONARY.put("system", new String[]{"S", "IH", "S", "T", "AH", "M"});
        DICTIONARY.put("exterminate", new String[]{"EH", "K", "S", "T", "ER", "M", "IH", "N", "EY", "T"});
        DICTIONARY.put("ready", new String[]{"R", "EH", "D", "IY"});
        DICTIONARY.put("ai", new String[]{"EY", "AY"});
        DICTIONARY.put("tts", new String[]{"T", "IY", "T", "IY", "EH", "S"});
        DICTIONARY.put("voice", new String[]{"V", "OY", "S"});
        DICTIONARY.put("status", new String[]{"S", "T", "AE", "T", "AH", "S"});
        DICTIONARY.put("ok", new String[]{"OW", "K", "EY"});
    }

    private static final String[] DIGIT_WORDS = {
        "zero", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine"
    };

    /**
     * Normalize text: expands digits and normalizes characters.
     */
    public static String normalizeText(String input) {
        if (input == null) return "";
        StringBuilder sb = new StringBuilder();
        for (char c : input.toCharArray()) {
            if (Character.isDigit(c)) {
                sb.append(DIGIT_WORDS[c - '0']).append(' ');
            } else if (c == '+') {
                sb.append("plus ");
            } else if (c == '%') {
                sb.append("percent ");
            } else if (c == '&') {
                sb.append("and ");
            } else {
                sb.append(c);
            }
        }
        return sb.toString();
    }

    /**
     * Translates English text into a sequence of phonemes.
     */
    public static List<Phoneme> textToPhonemes(String rawText) {
        List<Phoneme> result = new ArrayList<>();
        String text = normalizeText(rawText);
        String[] words = text.toLowerCase().replaceAll("[^a-z\\s]", " ").trim().split("\\s+");

        for (int w = 0; w < words.length; w++) {
            String word = words[w];
            if (word.isEmpty()) continue;

            if (DICTIONARY.containsKey(word)) {
                for (String p : DICTIONARY.get(word)) {
                    if (PHONEMES.containsKey(p)) result.add(PHONEMES.get(p));
                }
            } else {
                // Letter-to-sound rule-based fallback
                int i = 0;
                while (i < word.length()) {
                    if (i + 1 < word.length()) {
                        String pair = word.substring(i, i + 2);
                        if (pair.equals("th")) { result.add(PHONEMES.get("TH")); i += 2; continue; }
                        if (pair.equals("sh")) { result.add(PHONEMES.get("SH")); i += 2; continue; }
                        if (pair.equals("ch")) { result.add(PHONEMES.get("CH")); i += 2; continue; }
                        if (pair.equals("ph")) { result.add(PHONEMES.get("F")); i += 2; continue; }
                        if (pair.equals("ee") || pair.equals("ea")) { result.add(PHONEMES.get("IY")); i += 2; continue; }
                        if (pair.equals("oo")) { result.add(PHONEMES.get("UW")); i += 2; continue; }
                        if (pair.equals("ou") || pair.equals("ow")) { result.add(PHONEMES.get("AW")); i += 2; continue; }
                        if (pair.equals("ay") || pair.equals("ai")) { result.add(PHONEMES.get("EY")); i += 2; continue; }
                        if (pair.equals("ar")) { result.add(PHONEMES.get("AA")); result.add(PHONEMES.get("R")); i += 2; continue; }
                        if (pair.equals("er") || pair.equals("ir") || pair.equals("ur")) { result.add(PHONEMES.get("ER")); i += 2; continue; }
                        if (pair.equals("or")) { result.add(PHONEMES.get("AO")); result.add(PHONEMES.get("R")); i += 2; continue; }
                        if (pair.equals("ck")) { result.add(PHONEMES.get("K")); i += 2; continue; }
                        if (pair.equals("ng")) { result.add(PHONEMES.get("NG")); i += 2; continue; }
                    }
                    char c = word.charAt(i);
                    switch (c) {
                        case 'a': result.add(PHONEMES.get("AE")); break;
                        case 'e': result.add(PHONEMES.get("EH")); break;
                        case 'i': result.add(PHONEMES.get("IH")); break;
                        case 'o': result.add(PHONEMES.get("AA")); break;
                        case 'u': result.add(PHONEMES.get("AH")); break;
                        case 'b': result.add(PHONEMES.get("B")); break;
                        case 'c': result.add(PHONEMES.get("K")); break;
                        case 'd': result.add(PHONEMES.get("D")); break;
                        case 'f': result.add(PHONEMES.get("F")); break;
                        case 'g': result.add(PHONEMES.get("G")); break;
                        case 'h': result.add(PHONEMES.get("HH")); break;
                        case 'j': result.add(PHONEMES.get("JH")); break;
                        case 'k': result.add(PHONEMES.get("K")); break;
                        case 'l': result.add(PHONEMES.get("L")); break;
                        case 'm': result.add(PHONEMES.get("M")); break;
                        case 'n': result.add(PHONEMES.get("N")); break;
                        case 'p': result.add(PHONEMES.get("P")); break;
                        case 'r': result.add(PHONEMES.get("R")); break;
                        case 's': result.add(PHONEMES.get("S")); break;
                        case 't': result.add(PHONEMES.get("T")); break;
                        case 'v': result.add(PHONEMES.get("V")); break;
                        case 'w': result.add(PHONEMES.get("W")); break;
                        case 'y': result.add(PHONEMES.get("Y")); break;
                        case 'z': result.add(PHONEMES.get("Z")); break;
                        default: break;
                    }
                    i++;
                }
            }
            if (w < words.length - 1) {
                result.add(PHONEMES.get("PAUSE"));
            }
        }
        return result;
    }

    public static final int MAX_SYNTHESIS_SECONDS = 60;
    private static final int MAX_TOTAL_SAMPLES = SAMPLE_RATE * MAX_SYNTHESIS_SECONDS;
    public static final double MIN_SPEED = 0.25;
    public static final double MAX_SPEED = 3.0;

    /**
     * Synthesizes text into 16-bit PCM audio samples at 22,050 Hz.
     */
    public static short[] synthesizePcm(String text, double pitchHz, double speed) {
        if (Double.isNaN(speed) || Double.isInfinite(speed) || speed <= 0.0) {
            speed = 1.0;
        } else if (speed < MIN_SPEED) {
            speed = MIN_SPEED;
        } else if (speed > MAX_SPEED) {
            speed = MAX_SPEED;
        }
        if (Double.isNaN(pitchHz) || Double.isInfinite(pitchHz) || pitchHz <= 20.0) {
            pitchHz = DEFAULT_PITCH_HZ;
        }

        List<Phoneme> phonemes = textToPhonemes(text);
        if (phonemes.isEmpty()) {
            return new short[0];
        }

        // Calculate total samples with speed factor (capped to prevent excessive memory allocation)
        long estimatedSamples = 0;
        for (Phoneme p : phonemes) {
            estimatedSamples += (long) ((p.durationMs / speed) * SAMPLE_RATE / 1000.0);
        }
        int totalSamples = (int) Math.min(MAX_TOTAL_SAMPLES, Math.max(0L, estimatedSamples));

        short[] output = new short[totalSamples];
        Random rnd = new Random(1337); // deterministic seed for reproducibility

        // Resonator state
        double y1_1 = 0, y1_2 = 0;
        double y2_1 = 0, y2_2 = 0;
        double y3_1 = 0, y3_2 = 0;

        int sampleIndex = 0;
        double glottalPhase = 0.0;
        double pitchPeriod = SAMPLE_RATE / pitchHz;

        double curF1 = 500, curF2 = 1500, curF3 = 2500;
        double curAv = 0, curAn = 0;

        for (Phoneme target : phonemes) {
            int phonemeSamples = (int) ((target.durationMs / speed) * SAMPLE_RATE / 1000.0);
            double startF1 = curF1, startF2 = curF2, startF3 = curF3;
            double startAv = curAv, startAn = curAn;

            for (int s = 0; s < phonemeSamples && sampleIndex < totalSamples; s++) {
                double progress = Math.min(1.0, (double) s / (0.3 * phonemeSamples + 1));
                curF1 = startF1 + (target.f1 - startF1) * progress;
                curF2 = startF2 + (target.f2 - startF2) * progress;
                curF3 = startF3 + (target.f3 - startF3) * progress;
                curAv = startAv + (target.av - startAv) * progress;
                curAn = startAn + (target.an - startAn) * progress;

                // Glottal excitation
                glottalPhase += 1.0;
                if (glottalPhase >= pitchPeriod) {
                    glottalPhase -= pitchPeriod;
                }

                double voiceExcite = 0.0;
                double tp = glottalPhase / pitchPeriod;
                if (tp < 0.4) {
                    voiceExcite = 0.5 * (1.0 - Math.cos(Math.PI * tp / 0.4));
                } else if (tp < 0.6) {
                    voiceExcite = Math.cos(Math.PI * (tp - 0.4) / 0.4);
                }

                double noiseExcite = (rnd.nextDouble() * 2.0 - 1.0);
                double excitation = curAv * voiceExcite + curAn * noiseExcite * 0.4;

                // Formant 1
                double r1 = Math.exp(-Math.PI * target.b1 / SAMPLE_RATE);
                double theta1 = 2.0 * Math.PI * curF1 / SAMPLE_RATE;
                double a1_1 = 2.0 * r1 * Math.cos(theta1);
                double a1_2 = -r1 * r1;
                double b1_0 = 1.0 - r1;
                double out1 = b1_0 * excitation + a1_1 * y1_1 + a1_2 * y1_2;
                y1_2 = y1_1; y1_1 = out1;

                // Formant 2
                double r2 = Math.exp(-Math.PI * target.b2 / SAMPLE_RATE);
                double theta2 = 2.0 * Math.PI * curF2 / SAMPLE_RATE;
                double a2_1 = 2.0 * r2 * Math.cos(theta2);
                double a2_2 = -r2 * r2;
                double b2_0 = 1.0 - r2;
                double out2 = b2_0 * excitation + a2_1 * y2_1 + a2_2 * y2_2;
                y2_2 = y2_1; y2_1 = out2;

                // Formant 3
                double r3 = Math.exp(-Math.PI * target.b3 / SAMPLE_RATE);
                double theta3 = 2.0 * Math.PI * curF3 / SAMPLE_RATE;
                double a3_1 = 2.0 * r3 * Math.cos(theta3);
                double a3_2 = -r3 * r3;
                double b3_0 = 1.0 - r3;
                double out3 = b3_0 * excitation + a3_1 * y3_1 + a3_2 * y3_2;
                y3_2 = y3_1; y3_1 = out3;

                // Mix formants
                double val = (0.5 * out1 + 0.3 * out2 + 0.2 * out3) * 22000.0;
                if (val > 32767) val = 32767;
                if (val < -32768) val = -32768;

                output[sampleIndex++] = (short) val;
            }
        }
        return output;
    }

    /**
     * Converts 16-bit PCM array to standard RIFF WAV byte array.
     */
    public static byte[] pcmToWav(short[] pcm, int sampleRate) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(baos);

        int totalAudioLen = pcm.length * 2;
        int totalDataLen = totalAudioLen + 36;
        int byteRate = sampleRate * 2; // 16-bit mono

        dos.writeBytes("RIFF");
        dos.writeInt(Integer.reverseBytes(totalDataLen));
        dos.writeBytes("WAVE");
        dos.writeBytes("fmt ");
        dos.writeInt(Integer.reverseBytes(16));
        dos.writeShort(Short.reverseBytes((short) 1)); // PCM
        dos.writeShort(Short.reverseBytes((short) 1)); // Mono
        dos.writeInt(Integer.reverseBytes(sampleRate));
        dos.writeInt(Integer.reverseBytes(byteRate));
        dos.writeShort(Short.reverseBytes((short) 2)); // BlockAlign
        dos.writeShort(Short.reverseBytes((short) 16)); // 16-bit
        dos.writeBytes("data");
        dos.writeInt(Integer.reverseBytes(totalAudioLen));

        for (short s : pcm) {
            dos.writeShort(Short.reverseBytes(s));
        }
        dos.flush();
        return baos.toByteArray();
    }

    /**
     * Synthesizes input text and writes standard WAV audio directly to the target file.
     */
    public static void synthesize(String text, File outputFile) throws IOException {
        synthesize(text, outputFile, DEFAULT_PITCH_HZ, 1.0);
    }

    /**
     * Synthesizes input text with custom pitch and speed, writing to target file.
     */
    public static void synthesize(String text, File outputFile, double pitchHz, double speed) throws IOException {
        short[] pcm = synthesizePcm(text, pitchHz, speed);
        byte[] wavBytes = pcmToWav(pcm, SAMPLE_RATE);
        try (FileOutputStream fos = new FileOutputStream(outputFile)) {
            fos.write(wavBytes);
        }
    }
}
