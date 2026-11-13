package utils.validators;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;

import org.junit.Test;

import utils.validators.FileTypeUtils.FileCategory;

public class FileTypeUtilsTest {

	@Test
	public void knowledgeBaseAllowsMarkdownFilesOnDisk() throws Exception {
		File mdFile = File.createTempFile("protocol", ".md");
		try {
			Files.writeString(mdFile.toPath(), "# Study Protocol\n\n## Rules\nWrite one entry per day.\n",
					StandardCharsets.UTF_8);
			assertEquals("text/x-web-markdown", FileTypeUtils.detectMime(mdFile));
			assertTrue("Markdown files detected as text/x-web-markdown must be allowed for KNOWLEDGE_BASE",
					FileTypeUtils.isAllowed(mdFile, FileCategory.KNOWLEDGE_BASE));
		} finally {
			mdFile.delete();
		}
	}

	@Test
	public void knowledgeBaseAllowsPlainTextAndRejectsHtml() throws Exception {
		File txtFile = File.createTempFile("notes", ".txt");
		File htmlFile = File.createTempFile("page", ".html");
		try {
			Files.writeString(txtFile.toPath(), "Plain text reference note.", StandardCharsets.UTF_8);
			Files.writeString(htmlFile.toPath(), "<!DOCTYPE html><html><body><script>alert(1)</script></body></html>",
					StandardCharsets.UTF_8);

			assertTrue(FileTypeUtils.isAllowed(txtFile, FileCategory.KNOWLEDGE_BASE));
			assertFalse("HTML must remain rejected for KNOWLEDGE_BASE",
					FileTypeUtils.isAllowed(htmlFile, FileCategory.KNOWLEDGE_BASE));
		} finally {
			txtFile.delete();
			htmlFile.delete();
		}
	}

	@Test
	public void isAllowedMimeNormalizesParametersAndCase() {
		assertTrue(FileTypeUtils.isAllowedMime("text/markdown", FileCategory.KNOWLEDGE_BASE));
		assertTrue(FileTypeUtils.isAllowedMime("text/x-web-markdown", FileCategory.KNOWLEDGE_BASE));
		assertTrue(FileTypeUtils.isAllowedMime("text/x-markdown", FileCategory.KNOWLEDGE_BASE));
		assertTrue(FileTypeUtils.isAllowedMime("text/markdown; charset=utf-8", FileCategory.KNOWLEDGE_BASE));
		assertTrue(FileTypeUtils.isAllowedMime("TEXT/PLAIN; charset=ISO-8859-1", FileCategory.KNOWLEDGE_BASE));

		assertFalse(FileTypeUtils.isAllowedMime("text/html", FileCategory.KNOWLEDGE_BASE));
		assertFalse(FileTypeUtils.isAllowedMime("text/javascript", FileCategory.KNOWLEDGE_BASE));
		assertFalse(FileTypeUtils.isAllowedMime("application/octet-stream", FileCategory.KNOWLEDGE_BASE));
		assertFalse(FileTypeUtils.isAllowedMime("", FileCategory.KNOWLEDGE_BASE));
		assertFalse(FileTypeUtils.isAllowedMime(null, FileCategory.KNOWLEDGE_BASE));
	}
}
