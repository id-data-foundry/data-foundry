package utils;

import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.stream.Collectors;

import com.google.common.html.HtmlEscapers;

public class StringUtils {

	public static final String VERSION = "1.0.0-rc2";

	/**
	 * null safe string
	 */
	static public final String nss(String s) {
		return s != null ? s : "";
	}

	/**
	 * null safe string with max length
	 */
	static public final String nss(String s, int maxLength) {
		String result = s != null ? s : "";
		return result.length() > maxLength ? result.substring(0, maxLength) : result;
	}

	/**
	 * return a pluralized string if number != 1
	 * 
	 * @param s
	 * @param number
	 * @return
	 */
	static public final String pluralize(String s, int number) {
		return number + " " + (number == 1 ? s : s + "s");
	}

	/**
	 * escape HTML meta characters in String
	 * 
	 * @param s
	 * @return
	 */
	static public final String htmlEscape(String s) {
		return HtmlEscapers.htmlEscaper().escape(s);
	}

	/**
	 * valid text = Not Null and Not Empty
	 */
	static public final boolean nnne(String text) {
		return text != null && text.length() > 0;
	}

	/**
	 * format / escape string for CSV output
	 */
	static public final String cf(String s) {
		return DataUtils.sanitizeCsvCell(s);
	}

	/**
	 * encode a string for use in a URL
	 * 
	 * @param s
	 * @return
	 */
	static public final String s2url(String s) {
		return URLEncoder.encode(s, StandardCharsets.UTF_8);
	}

	/**
	 * decode a string from a URL
	 * 
	 * @param url
	 * @return
	 */
	static public final String url2s(String url) {
		try {
			return URLDecoder.decode(url, StandardCharsets.UTF_8);
		} catch (IllegalArgumentException e) {
			return url;
		}
	}

	/**
	 * js block to scramble a string for transport; counterpart to unscrambleTransport
	 * 
	 * @param contentVariable
	 * @return
	 */
	static public final String scrambleTransport(String contentVariable) {
		return """
				{
					const src = %s;
				    const key = 3;
				    let scrambled = "";
				    for (let i = 0; i < src.length; i++) {
				    	scrambled += String.fromCharCode(src.charCodeAt(i) ^ key);
					}
					%s = "TRANSPORT_SCRAMBLE__" + btoa(unescape(encodeURIComponent(scrambled)))
				}""".formatted(contentVariable, contentVariable);
	}

	/**
	 * unscramble transport string
	 * 
	 * @param scrambled
	 * @return
	 */
	static public final String unscrambleTransport(String scrambled) {
		final int key = 3;
		final String prefix = "TRANSPORT_SCRAMBLE__";
		return scrambled.startsWith(prefix)
				? new String(Base64.getDecoder().decode(scrambled.substring(prefix.length()))).chars().map(c -> c ^ key)
						.mapToObj(c -> String.valueOf((char) c)).collect(Collectors.joining())
				: scrambled;
	}

	/**
	 * sanitize label for Mermaid/Pele Gantt diagrams
	 * 
	 * @param name
	 * @param fallback
	 * @return
	 */
	static public final String sanitizeGanttLabel(String name, String fallback) {
		if (name == null) {
			return fallback != null ? fallback.trim() : "";
		}
		String sanitized = name.replaceAll("[^\\p{L}\\p{N}_\\-+ ]", "").trim();
		if (sanitized.isEmpty()) {
			sanitized = (fallback != null && !fallback.trim().isEmpty()) ? fallback.trim() : "Item";
		}
		if (sanitized.matches("(?i)^(click|call|gantt|section|title|accTitle|accDescr|accDescription|weekday|weekend)\\b.*")) {
			sanitized = "\u200B" + sanitized;
		}
		return sanitized;
	}

	/**
	 * sanitize and bound a string for safe use as a filesystem/archive name prefix
	 *
	 * @param value
	 * @param maxLength
	 * @param fallback
	 * @return
	 */
	public static String safeFileName(String value, int maxLength, String fallback) {
		String sanitized = nss(value).replaceAll("[\\W_]+", "_").replaceAll("^_+|_+$", "");
		if (sanitized.isEmpty()) {
			sanitized = nss(fallback);
		}
		if (maxLength > 0 && sanitized.length() > maxLength) {
			sanitized = sanitized.substring(0, maxLength).replaceAll("_+$", "");
			if (sanitized.isEmpty()) {
				sanitized = nss(fallback);
			}
		}
		return sanitized;
	}

}
