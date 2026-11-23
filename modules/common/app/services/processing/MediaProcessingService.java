package services.processing;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.opendataloader.pdf.api.OpenDataLoaderPDF;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.typesafe.config.Config;

import play.Environment;
import play.Logger;
import play.cache.SyncCacheApi;

@Singleton
public class MediaProcessingService {

	public static final int EXPIRATION_TIMEOUT_SECS = 60 * 60 * 12;
	public static final int ESPEAK_TIMEOUT_SECONDS = 60;

	private static final Logger.ALogger logger = Logger.of(MediaProcessingService.class);

	private final int STT_PROCESSING_JOBS = 20;
	private final Semaphore jobTickets = new Semaphore(STT_PROCESSING_JOBS);

	// we use a single thread executor to ensure that processing jobs will not run in parallel
	private final Executor executor = Executors.newSingleThreadExecutor();
	private final SyncCacheApi cache;

	@Inject
	public MediaProcessingService(Environment env, Config configuration, SyncCacheApi cache) {
		this.cache = cache;
	}

	public int getEnqueuedJobs() {
		return STT_PROCESSING_JOBS - jobTickets.availablePermits();
	}

	public CompletionStage<String> scheduleMediaToTextProcess(File inputFile, String language, String type, String user,
			String internalToken) {
		return CompletableFuture.supplyAsync(() -> run(inputFile, language, type, user, internalToken), executor);
	}

	/**
	 * run the processing request
	 * 
	 * @param inputFile
	 * @param language
	 * @param type
	 * @param user
	 * @param internalToken
	 * @return
	 */
	private String run(File inputFile, String language, String type, String user, String internalToken) {

		// set the cache with a waiting message
		cache.set(internalToken, "waiting for data...", EXPIRATION_TIMEOUT_SECS);

		// wait for an empty processing slot
		try {
			jobTickets.acquire();
		} catch (InterruptedException e) {
		}

		try {
			if (!inputFile.exists()) {
				return "[ERROR] File missing.";
			}

			// check file type and route request
			String result;
			if (type.startsWith("image/")) {
				result = unsupportedMedia(inputFile, "[ERROR] Image OCR processing is not supported.", internalToken);
			} else if (type.startsWith("application/pdf")) {
				// process PDF file
				result = processPDF(inputFile, user, internalToken);
			} else if (type.startsWith("text/")) {
				// process text or markdown file
				result = processText(inputFile, user, internalToken);
			} else {
				result = unsupportedMedia(inputFile,
						"[ERROR] Local audio processing is not supported; use the AI transcription service.",
						internalToken);
			}

			return result;
		} finally {
			jobTickets.release();
		}
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	/**
	 * Clean up an unsupported temporary media file and store an error response in the cache.
	 *
	 * @param inputFile     temporary uploaded file to delete
	 * @param message       error message returned to the caller
	 * @param internalToken cache key for polling status
	 * @return the error message
	 */
	private String unsupportedMedia(File inputFile, String message, String internalToken) {
		try {
			inputFile.delete();
		} catch (Exception ignored) {
		}
		cache.set(internalToken, message + " [END]", EXPIRATION_TIMEOUT_SECS);
		return message;
	}

	/**
	 * process the input file as a text or markdown file
	 *
	 * @param inputFile
	 * @param user
	 * @param internalToken
	 * @return
	 */
	private String processText(File inputFile, String user, String internalToken) {

		String output = "";
		try {
			output = java.nio.file.Files.readString(inputFile.toPath());
		} catch (Exception e) {
			logger.error("Text processing error", e);
		} finally {
			// delete input file
			inputFile.delete();
		}

		// update cache for independent retrieval
		cache.set(internalToken, output, EXPIRATION_TIMEOUT_SECS);

		return output;
	}

	/**
	 * process the input file as a PDF file
	 * 
	 * @param inputFile
	 * @param user
	 * @param internalToken
	 * @return
	 */
	private String processPDF(File inputFile, String user, String internalToken) {

		File removeFolder = null;

		String output = "";
		try {
			// create working folder for PDF operations
			File workingFolder = new File(inputFile.getParent(), "pdfprocessing" + System.currentTimeMillis());
			workingFolder.mkdir();

			// check folder
			if (!workingFolder.exists()) {
				return "";
			}

			// mark folder for removal
			removeFolder = workingFolder;

			// configuration of PDF worker
			org.opendataloader.pdf.api.Config config = new org.opendataloader.pdf.api.Config();
			config.setOutputFolder(workingFolder.getAbsolutePath());
			config.setAddImageToMarkdown(false);
			config.setUseHTMLInMarkdown(false);
			config.setGenerateMarkdown(true);
			config.setGeneratePDF(false);
			config.setGenerateText(false);
			config.setGenerateJSON(false);
			config.setGenerateHtml(false);
			config.setKeepLineBreaks(true);
			config.setReplaceInvalidChars("?");

			// run PDF processing
			OpenDataLoaderPDF.processFile(inputFile.getAbsolutePath(), config);

			// read from output markdown file and delete it afterwards
			File[] outputFiles = workingFolder.listFiles();
			for (File file : outputFiles) {
				if (file.isFile()) {
					output = Files.readString(file.toPath());
					file.delete();
				} else {
					Arrays.stream(file.listFiles()).forEach(f -> f.delete());
				}
				file.delete();
			}

			// delete dir
			workingFolder.delete();
		} catch (Exception e) {
			// do nothing, just close
			logger.error("PDF processing error", e);
		} finally {

			// delete input file
			inputFile.delete();

			// remove processing folder
			if (removeFolder != null && removeFolder.exists()) {
				removeFolder.delete();
			}
		}

		// remove markdown image links
		output = output.replaceAll("!\\[[^\\]]*\\]\\([^)]*\\)", "");

		// remove excessive blank lines
		output = output.replaceAll("(?m)(^[ \t]*\\r?\\n){3,}", "\n\n");

		// update cache for independent retrieval
		cache.set(internalToken, output, EXPIRATION_TIMEOUT_SECS);

		return output;
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	/**
	 * process the input text and generate a speech file; assumes sanitized text input and language arguments
	 * 
	 * @param input
	 * @param outputFile
	 * @param user
	 * @throws Exception
	 */
	public synchronized void processText(String input, File outputFile, String language, String user) throws Exception {
		// check if script is available
		final String[] command = new String[] { "espeak", "\"" + input + "\"", "-v" + language, "-s160", "-w",
				outputFile.getAbsolutePath() };

		ProcessBuilder pb = new ProcessBuilder(command);
		pb.redirectErrorStream(true);
		logger.info("Speech generation calling: " + pb.command().stream().collect(Collectors.joining(" "))
				+ " in directory " + (pb.directory() != null ? pb.directory().getAbsolutePath() : "?") + "...");
		try {
			Process p = pb.start();
			if (!p.waitFor(ESPEAK_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
				p.descendants().forEach(ProcessHandle::destroyForcibly);
				p.destroyForcibly();
				logger.error("Speech generation process timed out and was forcibly destroyed");
				throw new IOException("Speech generation process timed out");
			}
		} catch (IOException | InterruptedException e) {
			logger.error("Speech generation problem I/O or Interrupted Exception", e);
			throw e;
		} catch (Exception e) {
			logger.error("Speech generation problem exception", e);
			throw e;
		}
	}

}
