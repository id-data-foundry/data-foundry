package utils.validators;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import org.junit.Test;

public class OOCSIChannelValidationTest {

	@Test
	public void testReservedOOCSIChannelsAreRejected() {
		AbstractValidator channelValidator = Validators.get("OOCSI_channel");

		assertFalse(channelValidator.validate("OOCSI_events"));
		assertFalse(channelValidator.validate("OOCSI_connections"));
		assertFalse(channelValidator.validate("OOCSI_channels"));
		assertFalse(channelValidator.validate("OOCSI_clients"));
		assertFalse(channelValidator.validate("OOCSI_metrics"));
		assertFalse(channelValidator.validate("testchannel"));
		assertFalse(channelValidator.validate("timechannel"));
		assertFalse(channelValidator.validate("echochannel"));
	}

	@Test
	public void testReservedChannelsWithFilterExpressionsAndWrappersAreRejected() {
		AbstractValidator channelValidator = Validators.get("OOCSI_channel");

		// Bracketed filter expressions
		assertFalse(channelValidator.validate("testchannel[filter(temp > 25)]"));
		assertFalse(channelValidator.validate("OOCSI_events[filter(active == true)]"));
		assertFalse(channelValidator.validate("timechannel[filter(m == 26)]"));
		assertFalse(channelValidator.validate("echochannel[transform(x, x * 2)]"));

		// Presence wrappers
		assertFalse(channelValidator.validate("presence(testchannel)"));
		assertFalse(channelValidator.validate("presence(OOCSI_events)"));
		assertFalse(channelValidator.validate("presence(testchannel[filter(temp > 25)])"));

		// Delimiters: passwords, subpaths, status queries
		assertFalse(channelValidator.validate("testchannel:secretPassword"));
		assertFalse(channelValidator.validate("testchannel/?"));
		assertFalse(channelValidator.validate("/testchannel"));
		assertFalse(channelValidator.validate("OOCSI_clients:password"));

		// Case-insensitive variants with filters
		assertFalse(channelValidator.validate("TESTCHANNEL[filter(temp > 25)]"));
		assertFalse(channelValidator.validate("presence(oocsi_events)"));
	}

	@Test
	public void testValidCustomChannelsWithFiltersAndWrappersAreAccepted() {
		AbstractValidator channelValidator = Validators.get("OOCSI_channel");

		assertTrue(channelValidator.validate("heartrate"));
		assertTrue(channelValidator.validate("heartrate[filter(bpm > 100)]"));
		assertTrue(channelValidator.validate("presence(room101)"));
		assertTrue(channelValidator.validate("sensor_stream[transform(celsius, (celsius * 1.8) + 32)]"));
		assertTrue(channelValidator.validate("study-2026-accelerometer:pw123"));
	}

	@Test
	public void testValidCustomChannelsAreAccepted() {
		AbstractValidator channelValidator = Validators.get("OOCSI_channel");

		assertTrue(channelValidator.validate("heartrate"));
		assertTrue(channelValidator.validate("room101"));
		assertTrue(channelValidator.validate("sensor_stream"));
		assertTrue(channelValidator.validate("study-2026-accelerometer"));
		assertTrue(channelValidator.validate(""));
		assertTrue(channelValidator.validate(null));
	}

	@Test
	public void testOutputAndBackupValidatorsMatchChannelValidator() {
		AbstractValidator outputValidator = Validators.get("OOCSI_output");
		AbstractValidator backupValidator = Validators.get("OOCSI_backup");

		assertFalse(outputValidator.validate("OOCSI_events"));
		assertFalse(backupValidator.validate("OOCSI_events"));

		assertTrue(outputValidator.validate("custom_output"));
		assertTrue(backupValidator.validate("custom_backup"));
	}
}
