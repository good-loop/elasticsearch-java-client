package com.winterwell.es.client;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import com.winterwell.utils.StrUtils;
import com.winterwell.utils.TodoException;
import com.winterwell.utils.containers.ArrayMap;
import com.winterwell.utils.containers.Containers;
import com.winterwell.utils.io.FileUtils;
import com.winterwell.utils.time.Time;
import com.winterwell.utils.web.JsonPatchOp;
import com.winterwell.utils.web.JsonPatchOp.KOp;
import com.winterwell.web.data.XId;

/**
 * Make Painless scripts
 * @author daniel
 * @testedby  PainlessScriptBuilderTest
 * 
 */
public class PainlessScriptBuilder {

	private static final String NULL_STRING = "null";

	private String script;

	Map params = new ArrayMap();

	private Map<String, Object> jsonObject;

	/**
	 * parameters that should not be merged (use overwrite instead)
	 */
	private Set<String> hardSetParams = new HashSet();

	private List<JsonPatchOp> diffs;

	public static String basicScript = loadScript(PainlessScriptBuilder.class.getResourceAsStream(
			"update.painless.js"));
	

	/**
	 * parameters that should not be merged (use overwrite instead)
	 */
	public PainlessScriptBuilder setNoMergeParam(String p) {
		hardSetParams.add(p);
		return this;
	}
	
	public Map getParams() {
		return params.isEmpty()? null : params;
	}

	public String getLang() {
		return "painless";
	}
	
	/**
	 * use static methods to make??
	 */
	PainlessScriptBuilder() {
	}

	/**
	 * Build and return the script
	 * @return
	 */
	public String getScript() {
		if (script==null) buildScript();
		return script;
	}

	private void buildScript() {
		if (jsonObject!=null) {
			StringBuilder sb = new StringBuilder();
			String var = "e";
			fromJsonObject2(jsonObject, sb, var);
			script = sb.toString();
		} else if (diffs!=null) {
			StringBuilder sb = new StringBuilder();
			fromJsonPatchOps2(sb);
			script = sb.toString();			
		}
	}

	private void fromJsonPatchOps2(StringBuilder sb) {		
		sb.append("Map e=ctx._source; ");
		for(JsonPatchOp op : diffs) {
			appendOp(sb, op);
		}			
	}

	private void appendOp(StringBuilder sb, JsonPatchOp op) {
		String e = "e";
		String vs = op.value==null? NULL_STRING : encodeValue(op.value);
		sb.append(e);
		switch(op.op) {
		case add: // same as replace
			// TODO add into an array should never replace
		case replace:
			appendOp2_path_set(sb, op.path, vs);
			break;
		case copy: case move: // NB: move = copy + remove
			StringBuilder fsb = new StringBuilder();
			appendOp2_path_set(fsb, op.from, null);					
			appendOp2_path_set(sb, op.path, fsb.toString());
			if (op.op==KOp.copy) break;
			// NB: no break so go onto remove
			sb.append(e);
		case remove:
			appendOp2_path_set(sb,op.path,NULL_STRING);
			break;
		case test:
			throw new TodoException(op);
		}
		sb.append(";\n");
	}

	/**
	 * 
	 * @param sb
	 * @param path
	 * @param vs Java encoded value, e.g. 1, "one", or myobj.subobj.myvalue
	 * Does not include closing ";\n"
	 */
	private void appendOp2_path_set(StringBuilder sb, String path, String vs) {
		assert path.length() > 1 : path;	
		String[] bits = path.split("/"); // TODO what if a path segment uses a / character?!
		// possible array add?
		if (StrUtils.isInteger(bits[bits.length-1]) && vs!=null) {
			String e = sb.substring(sb.length()-1); // HACK assume one-character entity var
			StrUtils.pop(sb, 1); // remove e
			StringBuilder target = new StringBuilder(e);
			String path2 = path.substring(0, path.lastIndexOf('/'));
			appendOp2_path_set(target, path2, null); // what does this do??
			String i = bits[bits.length-1];
			
			// Array operation (add/remove index) or object operation (assign obj[key] = value)?
			sb.append("if ("+target+"?.length != null) {\n");
				if (NULL_STRING.equals(vs)) {
					// If target key is within length of array, this is a "remove from array" operation
					sb.append("	if ("+target+".length > "+i+") "+target+".remove("+i+");\n");
					// else no-op if an array	
				} else {
					// If target key is beyond length of array, this is an "add to array" operation
					int i2 = Integer.valueOf(i) + 1; // correct for zero-indexing
					sb.append("	if ("+target+".length < "+i2+") "+target+".add("+vs+");\n");
					sb.append("	else "+target+"."+i+"="+vs+";\n");		
				}
			sb.append("} else "+target+"."+i+"="+vs); // target is not an array, this is an "assign in object" operation
			// NB: the put() code below is not needed as i does not need escaping
			return;
		}
		// Does not end with an array, so there should be no out-of-bounds worries
		sb.append('.');
		for (int i = 1; i < bits.length; i++) { // NB: skip initial "/" from path
			String bit = bits[i];
			// normal
			if (StrUtils.isWord(bit)) {
				sb.append(bit);
				sb.append('.');
				continue;
			
			}
			// get() or put() NB: this cannot be an array 
			if (i==bits.length-1 && vs!=null) {
				sb.append("put(");
				sb.append(convertToPainlessString(bit));
				sb.append(','); sb.append(vs);
				sb.append(")");
				return; // done
			} else {
				sb.append("get(");
				sb.append(convertToPainlessString(bit));
				sb.append(").");
			}
		}
		// pop the end .
		StrUtils.pop(sb, 1);
		// set the value
		if (vs==null) return;
		sb.append("=");
		sb.append(vs);
	}

	static String convertToPainlessString(String txt) {
		String jtext = '"'+StrUtils.escape(txt, "\"\\", '\\')+'"';
		return jtext;
	}

	/**
	 * @param v
	 * @return v for Painless - possibly adding it to params
	 */
	private String encodeValue(Object v) {
		if (v instanceof Collection || v.getClass().isArray() || v instanceof Map) {
			// shove into params
			String pid = addParam(v);
			return "params."+pid;
		}		
		if (v instanceof String) {
			return convertToPainlessString((String) v);
		}
		if (v instanceof Time) {
			return convertToPainlessString(((Time)v).toISOString()); 
		}
		if (v instanceof XId) {
			return convertToPainlessString(v.toString());
		}
		if (v instanceof Long) {
			return v.toString()+"L";
		}
		// just number, boolean I think??
		return v.toString();		
	}

	/**
	 * Make an update script for this doc.
	 * @param doc
	 * @return this
	 */
	public static PainlessScriptBuilder fromJsonObject(Map<String, Object> doc) {
		// NB use Debug.explain(var) to get debug info out		
		PainlessScriptBuilder psb = new PainlessScriptBuilder();
		psb.setJsonObject(doc);
		return psb;
	}
	
	public void setJsonObject(Map<String, Object> jsonObject) {
		assert script == null;
		assert diffs==null;
		this.jsonObject = jsonObject;
	}

	private void fromJsonObject2(Map<String, Object> doc, StringBuilder sb, String var) {		
		if (hardSetParams.isEmpty()) {
			fromJsonObject2_reusableScript(doc, sb);
			return;
		}
		
		sb.append("Map e=ctx._source;\n");
		for(Map.Entry me : doc.entrySet()) {
			final String k = (String) me.getKey();
			Object v = me.getValue();
			if (v==null) continue;
			
			// hard-set parameter? This allows for _not_ doing the collection merge below
			if (hardSetParams.contains(k)) {
				String pid = addParam(v);
				sb.append(var+"."+k+"=params."+pid+";\n");
				continue;
			}
			
			// collections?
			if (v instanceof Collection || v.getClass().isArray()) {
				String el = var+"."+k;
				List<Object> vlist = Containers.asList(v);
				// shove into params
				String pid = addParam(vlist);
				String rlist = "params."+pid; 
				// This fugly code does set-style uniqueness. If there is a nicer way please do say.
				// I assume naming the language "painless" is ES's joke on the rest of us.
				sb.append("if ("+el+"!=null) {for(int i=0; i<"+rlist+".size(); i++) {def x="+rlist+".get(i); if (!"+el+".contains(x)) "+el+".add(x);}} else {"+el+"="+rlist+";}\n");
				continue;
			} else if (v instanceof Map) {
				String el = var+"."+me.getKey();
				Map vmap = (Map) v;								
				// shove into params
				String pid = addParam(vmap);
				// TODO recurse??
				sb.append("if ("+el+"==null) "+el+"=params."+pid+"; else "+el+".putAll(params."+pid+");\n");
				continue;
			}
			
			String vs;
			if (v instanceof String) {
				vs = convertToPainlessString((String) v);
			} else if (v instanceof Time) {
				vs = '"'+((Time)v).toISOString()+'"'; 
			} else if (v instanceof XId) {
				vs = convertToPainlessString(v.toString());
			} else {
				// just number, boolean I think??
				vs = v.toString();
			}
			if (StrUtils.isWord(k)) {
				sb.append(var+"."+k+" = "+vs+";\n");
			} else {
				// handle e.g. "@class"
				sb.append(var+".put(\""+k+"\","+vs+");\n");
			}
		}	
	}

	private void fromJsonObject2_reusableScript(Map<String, Object> doc, StringBuilder sb) {
		doc = deepArrayToList(doc);
		String p = addParam(doc);
		assert p.equals("p0") : p;
		
		String s = basicScript;
		
		sb.append(s);
		// Recursion!
		// Painless function??
		// Use a while loop??		
//		List<Object[]> todo = new ArrayList();
//		while( ! todo.isEmpty()) {
//			Object[] obj_prop_val = todo.remove(todo.size()-1);
//			
//		}

		// This fugly code does set-style uniqueness. If there is a nicer way please do say.
		// I assume naming the language "painless" is ES's joke on the rest of us.
	}

	/**
	 * 
	 * @param r e.g. PainlessScriptBuilder.class.getResourceAsStream("update.painless.js");
	 * @return
	 */
	public static String loadScript(InputStream r) {
		assert r != null;
		String s = FileUtils.read(r);
//		assert ! s.contains("oldlc");
		// remove comments
		s = Pattern.compile("^\\s*//.*$", Pattern.MULTILINE).matcher(s).replaceAll(" ");
		// remove tabs
		s = StrUtils.compactWhitespace(s); // NOT universally valid, but fine for this script.
		return s;
	}

	/**
	 * Standardise on List not Object[] or String[] for saner Painless scripts
	 * @param doc
	 * @return
	 */
	Map<String, Object> deepArrayToList(Map doc) {
		Map doc2 = new ArrayMap();
		for(Object k : doc.keySet()) {
			Object v = doc.get(k);
			if (v==null) continue;
			if (v instanceof Map) {
				v = deepArrayToList((Map)v);
			} else if (v instanceof List) {
				v = deepArrayToList2((List)v);			
			} else if (v.getClass().isArray()) {
				v = deepArrayToList2(Containers.asList(v));
			}
			doc2.put(k, v);
		}
		return doc2;
	}

	private List deepArrayToList2(List list) {
		List vl2 = new ArrayList();
		for (Object vli : list) {
			if (vli==null) continue;
			if (vli instanceof Map) {
				vli = deepArrayToList((Map)vli);
			} else if (vli instanceof List) {
				vli = deepArrayToList2((List)vli);
			} else if (vli.getClass().isArray()) {
				vli = deepArrayToList2(Containers.asList(vli));
			}
			vl2.add(vli);
		}
		return vl2;
	}

	private String addParam(Object paramValue) {
		String pid = "p"+params.size();
		params.put(pid, paramValue);
		return pid;
	}

	@Override
	public String toString() {
		return "PainlessScriptBuilder [script=\n" + script + "\nparams=" + params + "]";
	}

	public static PainlessScriptBuilder fromJsonPatchOps(List<JsonPatchOp> diffs) {
		PainlessScriptBuilder psb = new PainlessScriptBuilder();
		psb.setJsonPatchOps(diffs);
		return psb;
	}

	private void setJsonPatchOps(List<JsonPatchOp> diffs) {
		assert jsonObject == null;
		assert script == null;
		this.diffs = diffs;
	}

	
}
