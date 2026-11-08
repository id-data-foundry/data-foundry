package services.api.ai;

import services.api.ApiServiceConstants;

/**
 * A category of AI work, carrying its own concurrency budget and deadline. Mirrors the taxonomy already used by
 * UnmanagedAIApiService.mapTaskToType().
 */
public enum AiLane {

	LLM(16, 120_000), //
	STT(1, 1_800_000), // 30 minutes for audio transcription & diarization (single-threaded backend)
	STT_REALTIME(8, 600_000), // 10 minutes session for real-time streaming STT (multi-connection WebSocket)
	TTS(1, 60_000), // single-threaded backend
	IMAGE(1, 600_000), // single-threaded backend
	EMBEDDING(1, 60_000), // single-threaded backend
	MODELS(0, 5_000); // 0 = unlimited; served from cache

	private final int defaultConcurrency;
	private final int defaultTimeoutMs;

	AiLane(int defaultConcurrency, int defaultTimeoutMs) {
		this.defaultConcurrency = defaultConcurrency;
		this.defaultTimeoutMs = defaultTimeoutMs;
	}

	public int concurrency() {
		return defaultConcurrency;
	}

	public int timeoutMs() {
		return defaultTimeoutMs;
	}

	public static AiLane of(String task) {
		if (task == null) {
			return LLM;
		}
		switch (task) {
		case ApiServiceConstants.REQUEST_TASK_AUDIO_TRANSCRIPTION:
			return STT;
		case ApiServiceConstants.REQUEST_TASK_SPEECH_GENERATION:
			return TTS;
		case ApiServiceConstants.REQUEST_TASK_IMAGE_GENERATION:
		case ApiServiceConstants.REQUEST_TASK_IMAGE_EDIT:
		case ApiServiceConstants.REQUEST_TASK_IMAGE_VARIATION:
			return IMAGE;
		case ApiServiceConstants.REQUEST_TASK_EMBEDDING:
			return EMBEDDING;
		case ApiServiceConstants.REQUEST_TASK_MODELS:
			return MODELS;
		default:
			return LLM;
		}
	}
}
