package com.winterwell.es.fail;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.winterwell.utils.StrUtils;
import com.winterwell.utils.log.Log;
import com.winterwell.web.WebEx;
/*
 * e.g. 400: [HTTP/1.1 400 Bad Request]{"error":{"root_cause":[{"type":"illegal_argument_exception",
 * "reason":"failed to execute script"}],"type":"illegal_argument_exception",
 * "reason":"failed to execute script",
 * "caused_by":{"type":"script_exception","reason":"runtime error",
 * "script_stack":["java.base/jdk.internal.util.Preconditions.outOfBounds(Preconditions.java:64)",
 * "java.base/jdk.internal.util.Preconditions.outOfBoundsCheckIndex(Preconditions.java:70)",
 * "java.base/jdk.internal.util.Preconditions.checkIndex(Preconditions.java:266)",
 * "java.base/java.util.Objects.checkIndex(Objects.java:359)",
 * "java.base/java.util.ArrayList.set(ArrayList.java:441)",
 * "e.videos.1=params.p0;\n","        ^---- HERE"],
 * "script":"Map e=ctx._source; ...","lang":"painless",
 * "position":{"offset":104,"start":96,"end":118},
 * "caused_by":{"type":"index_out_of_bounds_exception","reason":"Index 1 out of bounds for length 1"}}},
 * "status":400} (untrusted) http://localhost:9200/test/_doc/testCharacterEscapingBug_oneBit/_update?refresh=true
 * 
 */
public class ESScriptException extends WebEx.E40X implements IElasticException{

	public ESScriptException(String msg) {
		super(400, null, extractReason(msg));
	}

	//		"e.videos.1=params.p0;\n","        ^---- HERE"
	static final Pattern p = Pattern.compile("\"([^\"]+)\",\" *\\^\\-+ HERE\"");

	private static String extractReason(String msg) {
		try {
			int i = msg.lastIndexOf("\"reason\":");
			if (i==-1) return msg;
			String reason = msg.substring(i+10, msg.indexOf("\"", i+10));
			// here?
			String[] fnd = StrUtils.find(p, msg);
			if (fnd!=null) {
				reason += " Here: "+ fnd[1];
			}
			// Keep script_stack and position
			return reason+" "+msg;
		} catch(Exception ex) {
			// paranoia
			Log.e("ESScriptException", ex+" from "+msg);
			return msg;
		}
	}

	private static final long serialVersionUID = 1L;

	public static class OutOfBoundsException extends ESScriptException {

		public OutOfBoundsException(String msg) {
			super(msg);
		}
		private static final long serialVersionUID = 1L;
		
	}
}
