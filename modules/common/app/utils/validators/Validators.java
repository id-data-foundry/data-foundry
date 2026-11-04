package utils.validators;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class Validators {

	static private final Map<String, AbstractValidator> validators = new HashMap<String, AbstractValidator>();
	static private final AbstractValidator yesMan = new AbstractValidator() {
		@Override
		public boolean validate(String value) {
			return true;
		}
	};

	static {
		// NOTE (DF-21): OOCSI channel names are global across projects by architectural design.
		// Channels are not namespaced per project to allow intended cross-project sensor streams
		// and shared hardware broker channels. Reserved broker system channels are blocked below.
		AbstractValidator channelValidator = new AbstractValidator() {
			private final List<String> BUSY_CHANNELS = new ArrayList<String>(
			        Arrays.asList("testchannel", "timechannel", "echochannel", "OOCSI_events", "OOCSI_connections",
			                "OOCSI_channels", "OOCSI_clients", "OOCSI_metrics"));

			private String extractRootChannel(String value) {
				if (value == null) {
					return "";
				}
				String s = value.trim().toLowerCase(java.util.Locale.ROOT);
				while (s.startsWith("/")) {
					s = s.substring(1).trim();
				}
				if (s.startsWith("presence(") && s.endsWith(")")) {
					s = s.substring("presence(".length(), s.length() - 1).trim();
				}
				int bracketIndex = s.indexOf('[');
				if (bracketIndex >= 0) {
					s = s.substring(0, bracketIndex).trim();
				}
				int delimiterIndex = -1;
				for (int i = 0; i < s.length(); i++) {
					char ch = s.charAt(i);
					if (ch == ':' || ch == '?' || ch == '/') {
						delimiterIndex = i;
						break;
					}
				}
				if (delimiterIndex >= 0) {
					s = s.substring(0, delimiterIndex).trim();
				}
				return s;
			}

			@Override
			public boolean validate(String value) {
				if (value == null || value.trim().isEmpty()) {
					return true;
				}
				String root = extractRootChannel(value);
				String lower = value.toLowerCase(java.util.Locale.ROOT);
				return BUSY_CHANNELS.stream().noneMatch(c -> {
					String busyLower = c.toLowerCase(java.util.Locale.ROOT);
					return root.equals(busyLower) || root.startsWith(busyLower) || lower.startsWith(busyLower);
				});
			}

			@Override
			public String explainNo(String key, String value) {
				return "The channel '" + value + "' is not allowed for an OOCSI channel.";
			}
		};
		validators.put("OOCSI_channel", channelValidator);
		validators.put("OOCSI_output", channelValidator);
		validators.put("OOCSI_backup", channelValidator);
		validators.put("OOCSI_service", new AbstractValidator() {
			private final List<String> BUSY_CHANNELS = new ArrayList<String>(
			        Arrays.asList("testchannel", "timechannel", "echochannel", "OOCSI_events", "OOCSI_connections",
			                "OOCSI_channels", "OOCSI_clients", "OOCSI_metrics"));

			private String extractRootChannel(String value) {
				if (value == null) {
					return "";
				}
				String s = value.trim().toLowerCase(java.util.Locale.ROOT);
				while (s.startsWith("/")) {
					s = s.substring(1).trim();
				}
				if (s.startsWith("presence(") && s.endsWith(")")) {
					s = s.substring("presence(".length(), s.length() - 1).trim();
				}
				int bracketIndex = s.indexOf('[');
				if (bracketIndex >= 0) {
					s = s.substring(0, bracketIndex).trim();
				}
				int delimiterIndex = -1;
				for (int i = 0; i < s.length(); i++) {
					char ch = s.charAt(i);
					if (ch == ':' || ch == '?' || ch == '/') {
						delimiterIndex = i;
						break;
					}
				}
				if (delimiterIndex >= 0) {
					s = s.substring(0, delimiterIndex).trim();
				}
				return s;
			}

			@Override
			public boolean validate(String value) {
				if (value == null || value.trim().isEmpty()) {
					return true;
				}
				String root = extractRootChannel(value);
				String lower = value.toLowerCase(java.util.Locale.ROOT);
				return BUSY_CHANNELS.stream().noneMatch(c -> {
					String busyLower = c.toLowerCase(java.util.Locale.ROOT);
					return root.equals(busyLower) || root.startsWith(busyLower) || lower.startsWith(busyLower);
				});
			}

			@Override
			public String explainNo(String key, String value) {
				return "The channel '" + value + "' is not allowed for an Entity dataset service.";
			}
		});
	}

	public static final AbstractValidator get(String validationChoice) {
		return validators.containsKey(validationChoice) ? validators.get(validationChoice) : yesMan;
	}
}
