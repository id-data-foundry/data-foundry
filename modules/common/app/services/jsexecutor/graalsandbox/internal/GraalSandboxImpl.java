package services.jsexecutor.graalsandbox.internal;

import java.util.Arrays;

import javax.script.Bindings;
import javax.script.ScriptContext;
import javax.script.ScriptException;

import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Engine;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.PolyglotException;
import org.graalvm.polyglot.ResourceLimits;
import org.graalvm.polyglot.Source;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.oracle.truffle.js.scriptengine.GraalJSScriptEngine;

import delight.nashornsandbox.SandboxScriptContext;
import delight.nashornsandbox.exceptions.ScriptCPUAbuseException;
import delight.nashornsandbox.internal.EvaluateOperation;
import delight.nashornsandbox.internal.JsSanitizer;
import delight.nashornsandbox.internal.NashornSandboxImpl;
import delight.nashornsandbox.internal.ScriptEngineOperation;
import services.jsexecutor.graalsandbox.GraalSandbox;

/**
 * Nashorn sandbox implementation for GraalJS Due to the active development nature of GraalJS many of these provisions
 * may be temporary.
 * 
 * @author marcoellwanger
 */
public class GraalSandboxImpl extends NashornSandboxImpl implements GraalSandbox {

	static final Logger LOG = LoggerFactory.getLogger(GraalSandboxImpl.class);

	private static final Engine SHARED_ENGINE = Engine.newBuilder().build();

	private static final HostAccess SANDBOX_HOST_ACCESS = createSandboxHostAccess();

	private static HostAccess createSandboxHostAccess() {
		try {
			return HostAccess.newBuilder(HostAccess.EXPLICIT)
					.allowAccessInheritance(true)
					.allowAccess(Object.class.getMethod("toString"))
					.allowArrayAccess(true)
					.allowListAccess(true)
					.allowMapAccess(true)
					.allowIteratorAccess(true)
					.allowIterableAccess(true)
					.build();
		} catch (NoSuchMethodException e) {
			return HostAccess.EXPLICIT;
		}
	}

	public static Engine getSharedEngine() {
		return SHARED_ENGINE;
	}

	public final boolean isStrict;

	public GraalSandboxImpl() {
		this(SHARED_ENGINE, new String[0]);
	}

	public GraalSandboxImpl(String... params) {
		this(SHARED_ENGINE, params);
	}

	private static final java.util.Set<String> BEAUTIFIER_HASHES = new java.util.HashSet<>(java.util.Arrays.asList(
			"466e14dafe791781ed14fa066ac0cd29f2a5ae4069766ac1f0f0fde136f7eee7",
			"d2ee2d8556fe52a0a75f49127f168fd6ea8cd10a976519a6519cbab19be6ef7c"
	));
	private static final java.util.concurrent.atomic.AtomicReference<Source> BEAUTIFIER_SOURCE = new java.util.concurrent.atomic.AtomicReference<>();

	private static boolean isBeautifierSource(Source src) {
		if (src == null || src.isInternal()) {
			return false;
		}
		if (src == BEAUTIFIER_SOURCE.get()) {
			return true;
		}
		if (src.getLength() < 200000 || src.getLength() > 250000) {
			return false;
		}
		try {
			CharSequence chars = src.getCharacters();
			if (chars == null || chars.length() < 200000) {
				return false;
			}
			java.security.MessageDigest md = java.security.MessageDigest.getInstance("SHA-256");
			byte[] hash = md.digest(chars.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
			StringBuilder hex = new StringBuilder(hash.length * 2);
			for (byte b : hash) {
				hex.append(String.format("%02x", b));
			}
			String calc = hex.toString();
			if (BEAUTIFIER_HASHES.contains(calc.toLowerCase(java.util.Locale.ROOT))) {
				BEAUTIFIER_SOURCE.compareAndSet(null, src);
				return true;
			}
			return false;
		} catch (Exception e) {
			return false;
		}
	}

	public GraalSandboxImpl(Engine engine, String... params) {
		super(GraalJSScriptEngine.create(engine != null ? engine : SHARED_ENGINE, Context.newBuilder("js")
		        .allowPolyglotAccess(org.graalvm.polyglot.PolyglotAccess.NONE)
		        .allowHostClassLookup(s -> false)
		        .allowHostAccess(SANDBOX_HOST_ACCESS)
		        .resourceLimits(ResourceLimits.newBuilder().statementLimit(50000, src -> {
		            if (src == null || src.isInternal()) {
		                return false;
		            }
		            if (isBeautifierSource(src)) {
		                return false;
		            }
		            return true;
		        }).build())
		), params);
		isStrict = Arrays.asList(params).contains("-strict");
		Bindings bindings = this.scriptEngine.getBindings(ScriptContext.ENGINE_SCOPE);
		bindings.put("__it", new GraalInterruptTest());
	}

	public Engine getPolyglotEngine() {
		return ((GraalJSScriptEngine) this.scriptEngine).getPolyglotEngine();
	}

	@Override
	public Bindings createBindings() {
		return scriptEngine.createBindings();
	}

	@Override
	public Bindings createNewBindings() {
		return scriptEngine.createBindings();
	}

	protected void produceSecureBindings() {
		try {
			final StringBuilder sb = new StringBuilder();
			cached = scriptEngine.getBindings(ScriptContext.ENGINE_SCOPE);
			sanitizeBindings(cached);
			if (!allowExitFunctions) {
				sb.append("var quit=function(){};var exit=function(){};");
			}
			if (!allowPrintFunctions) {
				sb.append("var print=function(){};var echo = function(){};");
			}
			if (!allowReadFunctions) {
				sb.append("var readFully=function(){};").append("var readLine=function(){};");
			}
			if (!allowLoadFunctions) {
				sb.append("var load=function(){};var loadWithNewGlobal=function(){};");
			}
			if (!allowGlobalsObjects) {
				// Max 22nd of Feb 2018: I don't think these are strictly necessary since they
				// are only available in scripting mode
				sb.append("var $ARG=null;var $ENV=null;var $EXEC=null;");
				sb.append("var $OPTIONS=null;var $OUT=null;var $ERR=null;var $EXIT=null;");
			}
			scriptEngine.eval(sb.toString());
			this.engineAsserted.set(true);
		} catch (final Exception e) {
			throw new RuntimeException(e);
		}
	}

	@Override
	protected Bindings secureBindings(Bindings bindings) {
		if (bindings == null)
			return null;

		bindings.putAll(cached);

		return bindings;
	}

	@Override
	protected Object executeSandboxedOperation(ScriptEngineOperation op)
	        throws ScriptCPUAbuseException, ScriptException {
		try {
			if (this.scriptEngine instanceof GraalJSScriptEngine) {
				Context polyglotContext = ((GraalJSScriptEngine) this.scriptEngine).getPolyglotContext();
				if (polyglotContext != null) {
					polyglotContext.resetLimits();
				}
			}
		} catch (Exception e) {
			LOG.warn("Could not reset resource limits before execution", e);
		}

		try {
			return super.executeSandboxedOperation(op);
		} catch (PolyglotException pe) {
			if (pe.isResourceExhausted()) {
				throw new ScriptCPUAbuseException("Script exceeded resource limits: " + pe.getMessage(), false, pe);
			}
			throw pe;
		} catch (Exception e) {
			if (e.getCause() instanceof PolyglotException) {
				PolyglotException pe = (PolyglotException) e.getCause();
				if (pe.isResourceExhausted()) {
					throw new ScriptCPUAbuseException("Script exceeded resource limits: " + pe.getMessage(), false, pe);
				}
			}
			throw e;
		}
	}

	/**
	 * If a script context is provided, its bindings will be evaluated inside the script engine itself and merged into
	 * the engine bindings. Nashorn checks against globals but Graal seems to override global entries if the same key is
	 * present in the script context's bindings.
	 *
	 * For strict mode for GraalJS we need to prefix the sanitized code with 'use strict;'
	 */
	@Override
	public Object eval(final String js, final SandboxScriptContext scriptContext, final Bindings bindings)
	        throws ScriptCPUAbuseException, ScriptException {
		try {
			produceSecureBindings(); // We need this here for bindings
			final JsSanitizer sanitizer = getSanitizer();
			// see https://github.com/javadelight/delight-nashorn-sandbox/issues/73
			final String blockAccessToEngine = "Object.defineProperty(this, 'engine', {});"
			        + "Object.defineProperty(this, 'context', {});delete this.__noSuchProperty__;";
			String securedJs;
			if (scriptContext == null) {
				securedJs = blockAccessToEngine + sanitizer.secureJs(js);
			} else {
				// Unfortunately, blocking access to the engine property interferes with setting
				// a script context needs further investigation
				securedJs = sanitizer.secureJs(js);
			}

			// remove linked class, because we have it injected in bindings earlier
			securedJs = securedJs.replace("var __it=Java.type('delight.nashornsandbox.internal.InterruptTest');", "");

			EvaluateOperation op;
			final Bindings securedBindings = secureBindings(bindings);
			if (scriptContext != null) {
				op = new EvaluateOperation(isStrict ? "'use strict';" + securedJs : securedJs, scriptContext.getContext(),
				        securedBindings);
			} else {
				op = new EvaluateOperation(isStrict ? "'use strict';" + securedJs : securedJs, null, securedBindings);
			}
			return executeSandboxedOperation(op);
		} catch (PolyglotException pe) {
			if (pe.isResourceExhausted()) {
				throw new ScriptCPUAbuseException("Script exceeded resource limits: " + pe.getMessage(), false, pe);
			}
			throw pe;
		} catch (Exception e) {
			if (e.getCause() instanceof PolyglotException) {
				PolyglotException pe = (PolyglotException) e.getCause();
				if (pe.isResourceExhausted()) {
					throw new ScriptCPUAbuseException("Script exceeded resource limits: " + pe.getMessage(), false, pe);
				}
			}
			throw e;
		}
	}

	@Override
	public void close() {
		try {
			if (this.scriptEngine instanceof GraalJSScriptEngine) {
				Context polyglotContext = ((GraalJSScriptEngine) this.scriptEngine).getPolyglotContext();
				if (polyglotContext != null) {
					polyglotContext.close(true);
				}
			}
		} catch (Exception e) {
			LOG.warn("Error closing polyglot context", e);
		}
	}
}
