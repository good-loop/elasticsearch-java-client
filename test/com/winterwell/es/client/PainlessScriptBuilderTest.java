package com.winterwell.es.client;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.eclipse.jetty.util.ajax.JSON;
import org.junit.Test;

import com.winterwell.datalog.DataLogEvent;
import com.winterwell.es.ESPath;
import com.winterwell.es.ESTest;
import com.winterwell.es.fail.ESScriptException;
import com.winterwell.gson.Gson;
import com.winterwell.utils.Dep;
import com.winterwell.utils.Printer;
import com.winterwell.utils.Utils;
import com.winterwell.utils.containers.ArrayMap;
import com.winterwell.utils.containers.Containers;
import com.winterwell.utils.web.JsonPatchOp;
import com.winterwell.utils.web.SimpleJson;
import com.winterwell.utils.web.WebUtils2;

import junit.framework.Assert;

public class PainlessScriptBuilderTest extends ESTest  {


	@Test
	public void testCharacterEscapingBug() {
		String json = "[{\"op\":\"add\",\"path\":\"/videos/0/created\"},{\"op\":\"add\",\"path\":\"/videos/0/width\"},{\"op\":\"replace\",\"path\":\"/videos/0/videoSeconds\",\"value\":2},{\"op\":\"add\",\"path\":\"/videos/0/nested\"},{\"op\":\"add\",\"path\":\"/videos/0/height\"},{\"op\":\"add\",\"path\":\"/videos/0/duration/@class\"},{\"op\":\"add\",\"path\":\"/videos/0/duration/unit\",\"value\":\"SECOND\"},{\"op\":\"remove\",\"path\":\"/videos/0/@class\"},{\"op\":\"add\",\"path\":\"/videos/0/url\",\"value\":\"https://testmedia.good-loop.com/uploads/standard/MOV__4040-8852897961076453553.mp4\"},{\"op\":\"add\",\"path\":\"/videos/0/@type\",\"value\":\"VideoObject\"},{\"op\":\"add\",\"path\":\"/videos/1\",\"value\":{\"url\":\"https://testmedia.good-loop.com/uploads/mobile/MOV__4040-8852897961076453553.mp4\",\"duration\":{\"n\":2,\"unit\":\"SECOND\"},\"videoSeconds\":2,\"format\":\"video\",\"mobile\":true,\"@type\":\"VideoObject\"}}]";
		List diffs = new Gson().fromJson(json);
		List<JsonPatchOp> diffsJPO = Containers.apply(diffs, diff -> new JsonPatchOp((Map)diff));
		Printer.out(Printer.toString(diffsJPO,"\n"));
		PainlessScriptBuilder psb = PainlessScriptBuilder.fromJsonPatchOps(diffsJPO);
		String script = psb.getScript();
		Map params = psb.getParams();
		System.out.println(script);
		System.out.println(params);
		
		// does it run?
		BulkRequestBuilderTest brbt = new BulkRequestBuilderTest();
		brbt.testBulkIndex1();
		ESHttpClient esjc = Dep.get(ESHttpClient.class);
		// make initial object
		ESPath path = new ESPath("test", "testCharacterEscapingBug");
		esjc.prepareIndex(path).setBodyDoc(
				new ArrayMap("videos", Arrays.asList(
					new ArrayMap(
						"height", 100,
						"duration", new ArrayMap("@class", "FooClass")
					)
			)))
			.setRefresh("true")
			.setDebug(true)
			.get();
		
		// update!
		try {
			UpdateRequest up = esjc.prepareUpdate(path);
			up.setRefresh(KRefresh.TRUE);
			up.setScript(psb);
			up.setDebug(true);
			IESResponse resp = up.get();
			resp.check();
			System.out.println(resp.getJson());
		} catch(ESScriptException.OutOfBoundsException ess) {
			System.out.println(ess);
		}
	}
	

	

	@Test
	public void testLineBreaks() {
		String nl = String.valueOf((char)0x0a);
		BulkRequestBuilderTest brbt = new BulkRequestBuilderTest();
		brbt.testBulkIndex1();
		ESHttpClient esjc = Dep.get(ESHttpClient.class);
		// make initial object
		ESPath path = new ESPath("test", "testLineBreaks");
		
//		Map<String, Object> before = esjc.get(path);
//		String btext = (String) before.get("mytext");
		
		String json = "[{\"op\":\"replace\",\"path\":\"/mytext\",\"value\":\"alice\nbob\"}]";
		List diffs = new Gson().fromJson(json);
		List<JsonPatchOp> diffsJPO = Containers.apply(diffs, diff -> new JsonPatchOp((Map)diff));
		Printer.out(Printer.toString(diffsJPO,"\n"));
		PainlessScriptBuilder psb = PainlessScriptBuilder.fromJsonPatchOps(diffsJPO);
		String script = psb.getScript();
		Map params = psb.getParams();
		System.out.println(script);
		System.out.println(params);
		
		// does it run?
		esjc.prepareIndex(path).setBodyDoc(
				new ArrayMap("sheets", Arrays.asList(
					new ArrayMap(
						"text", ""
					)
			)))
			.setRefresh("true")
			.setDebug(true)
			.get();
		
		// update!
		try {
			UpdateRequest up = esjc.prepareUpdate(path);
			up.setRefresh(KRefresh.TRUE);
			up.setScript(psb);
			up.setDebug(true);
			IESResponse resp = up.get();
			resp.check();
			System.out.println(resp.getJson());
		} catch(ESScriptException.OutOfBoundsException ess) {
			System.out.println(ess);
		}
		
		Map<String, Object> after = esjc.get(path);
		String text = (String) after.get("mytext");
		org.junit.Assert.assertEquals(text, "alice\nbob");
	}
	
	

	@Test
	public void testSyntaxErrorExceptionReporting() {
		String script = "foobar";
		
		// does it run?
		BulkRequestBuilderTest brbt = new BulkRequestBuilderTest();
		brbt.testBulkIndex1();
		ESHttpClient esjc = Dep.get(ESHttpClient.class);
		// make initial object
		ESPath path = new ESPath("test", "testCharacterEscapingBug");
		esjc.prepareIndex(path).setBodyDoc(
				new ArrayMap("videos", Arrays.asList(
					new ArrayMap(
						"height", 100,
						"duration", new ArrayMap("@class", "FooClass")
					)
			)))
			.setRefresh("true")
			.setDebug(true)
			.get();
		
		// update!
		try {
			UpdateRequest up = esjc.prepareUpdate(path);
			up.setRefresh(KRefresh.TRUE);
			up.setScriptLang("painless");
			up.setScript(script);
			up.setDebug(true);
			IESResponse resp = up.get();
			resp.check();
			System.out.println(resp.getJson());
			assert false;
		} catch(ESScriptException ess) {
			System.out.println(ess);
		}
	}
	


	@Test
	public void testCharacterEscapingBug_oneBit() {
		String json = 
//				"[{\"op\":\"add\",\"path\":\"/videos/0/duration/unit\",\"value\":\"SECOND\"}]"
//				"[{\"op\":\"replace\",\"path\":\"/videos/0\",\"value\":{\"url\":\"https://testmedia.good-loop.com/uploads/mobile/MOV__4040-8852897961076453553.mp4\",\"duration\":{\"n\":2,\"unit\":\"SECOND\"},\"videoSeconds\":2,\"format\":\"video\",\"mobile\":true,\"@type\":\"VideoObject\"}}]"
//				"[{\"op\":\"add\",\"path\":\"/videos/1\",\"value\":7}]"
				"[{\"op\":\"add\",\"path\":\"/videos/1\",\"value\":{\"url\":\"https://testmedia.good-loop.com/uploads/mobile/MOV__4040-8852897961076453553.mp4\",\"duration\":{\"n\":2,\"unit\":\"SECOND\"},\"videoSeconds\":2,\"format\":\"video\",\"mobile\":true,\"@type\":\"VideoObject\"}}]"

				;
		List diffs = new Gson().fromJson(json);
		List<JsonPatchOp> diffsJPO = Containers.apply(diffs, diff -> new JsonPatchOp((Map)diff));
		Printer.out(Printer.toString(diffsJPO,"\n"));
		PainlessScriptBuilder psb = PainlessScriptBuilder.fromJsonPatchOps(diffsJPO);
		String script = psb.getScript();
		Map params = psb.getParams();
		System.out.println(script);
		System.out.println(params);
		
		// does it run?
		BulkRequestBuilderTest brbt = new BulkRequestBuilderTest();
		brbt.testBulkIndex1();
		ESHttpClient esjc = Dep.get(ESHttpClient.class);
		// make initial object
		ESPath path = new ESPath("test", "thingy", "testCharacterEscapingBug_oneBit");
		esjc.prepareIndex(path).setBodyDoc(
				new ArrayMap("videos", Arrays.asList(
					new ArrayMap(
						"height", 100,
						"duration", new ArrayMap("@class", "FooClass")
					)
			)))
			.setRefresh("true")
			.setDebug(true)
			.get();
		
		// update!
		try {
			UpdateRequest up = esjc.prepareUpdate(path);
			up.setRefresh(KRefresh.TRUE);
			up.setScript(psb);
			up.setDebug(true);
			IESResponse resp = up.get();
			resp.check();
			System.out.println(resp.getJson());
		} catch(ESScriptException.OutOfBoundsException ess) {
			System.out.println(ess);
		}
	}


	@Test
	public void testFakeArray() {
		String json = 
				"[{\"op\":\"add\",\"path\":\"/notarray/1\",\"value\":{\"url\":\"https://bbc.com\"}}]"
				;
		List diffs = new Gson().fromJson(json);
		List<JsonPatchOp> diffsJPO = Containers.apply(diffs, diff -> new JsonPatchOp((Map)diff));
		Printer.out(Printer.toString(diffsJPO,"\n"));
		PainlessScriptBuilder psb = PainlessScriptBuilder.fromJsonPatchOps(diffsJPO);
		String script = psb.getScript();
		Map params = psb.getParams();
		System.out.println(script);
		System.out.println(params);
		
		// does it run?
		BulkRequestBuilderTest brbt = new BulkRequestBuilderTest();
		brbt.testBulkIndex1();
		ESHttpClient esjc = Dep.get(ESHttpClient.class);
		// make initial object
		ESPath path = new ESPath("test", "thingy", "testFakeArray");
		esjc.prepareIndex(path).setBodyDoc(
				new ArrayMap("notarray", 
					new ArrayMap(
						"zero", new ArrayMap("url", "https://zero.com")
					)
			))
			.setRefresh("true")
			.setDebug(true)
			.get();
		
		// update!
		UpdateRequest up = esjc.prepareUpdate(path);
		up.setRefresh(KRefresh.TRUE);
		up.setScript(psb);
		up.setDebug(true);
		IESResponse resp = up.get();
		resp.check();
		System.out.println(resp.getJson());
	}

	@Test
	public void testSimpleMap() {
		PainlessScriptBuilder psb = new PainlessScriptBuilder();
		Map<String, Object> jsonObject = new ArrayMap(
				"a", "Apple", "n", 10, "x", 0.5);
		psb.setJsonObject(jsonObject);
		String script = psb.getScript();
		Map params = psb.getParams();
		System.out.println(script);
		System.out.println(params);
	}

	@Test
	public void testMapAndList() {
		PainlessScriptBuilder psb = new PainlessScriptBuilder();
		Map<String, Object> jsonObject = new ArrayMap(
				"a", new String[] {"Apple"}, 
				"n", Arrays.asList(10, 20));
		psb.setJsonObject(jsonObject);
		String script = psb.getScript();
		Map params = psb.getParams();
		System.out.println(script);
		System.out.println(params);
	}

	@Test
	public void testCallES() {
		BulkRequestBuilderTest brbt = new BulkRequestBuilderTest();
		brbt.testBulkIndex1();

		PainlessScriptBuilder psb = new PainlessScriptBuilder();
		Map<String, Object> jsonObject = new ArrayMap(
				"a", new String[] {"Apple"}, 
				"n", Arrays.asList(10, 20));
		psb.setJsonObject(jsonObject);
		String script = psb.getScript();
		Map params = psb.getParams();
		System.out.println(script);
		System.out.println(params);
		
		ESHttpClient esjc = Dep.get(ESHttpClient.class);
		
		ESPath path = new ESPath("test", "thingy", "testCallES");
		
		esjc.prepareDelete(path).setRefresh(KRefresh.TRUE).get();
		
		esjc.prepareIndex(path).setBodyDoc(new ArrayMap("b", "Bee"))
			.setRefresh("true")
			.get();
		
		UpdateRequest up = esjc.prepareUpdate(path);
		up.setRefresh(KRefresh.TRUE);
		up.setScript(psb);
		up.setDebug(true);
		IESResponse resp = up.get();
		resp.check();
		System.out.println(resp.getJson());
	}


//	@Test
	public void TODOtestAddToEmpty() {
		BulkRequestBuilderTest brbt = new BulkRequestBuilderTest();
		brbt.testBulkIndex1();

		List<JsonPatchOp> diffs = Arrays.asList(new JsonPatchOp(new ArrayMap(
		
				)));
		PainlessScriptBuilder psb = PainlessScriptBuilder.fromJsonPatchOps(diffs);
		Map<String, Object> jsonObject = new ArrayMap(
				"a", new String[] {}
		);
		psb.setJsonObject(jsonObject);
		String script = psb.getScript();
		Map params = psb.getParams();
		System.out.println(script);
		System.out.println(params);
		
		ESHttpClient esjc = Dep.get(ESHttpClient.class);
		
		ESPath path = new ESPath("test", "thingy", "testCallES");
		
		esjc.prepareDelete(path).setRefresh(KRefresh.TRUE).get();
		
		esjc.prepareIndex(path).setBodyDoc(new ArrayMap("b", "Bee"))
			.setRefresh("true")
			.get();
		
		UpdateRequest up = esjc.prepareUpdate(path);
		up.setRefresh(KRefresh.TRUE);
		up.setScript(psb);
		up.setDebug(true);
		IESResponse resp = up.get();
		resp.check();
		System.out.println(resp.getJson());
	}


	@Test
	public void testCallES_addToList() {
		BulkRequestBuilderTest brbt = new BulkRequestBuilderTest();
		brbt.testBulkIndex1();
		
		ESHttpClient esjc = Dep.get(ESHttpClient.class);
		
		ESPath path = new ESPath("test", "thingy", "testCallES_addToList");
		
		esjc.prepareDelete(path).setRefresh(KRefresh.TRUE).get();
		
		esjc.prepareIndex(path).setBodyDoc(
				new ArrayMap("a", new String[] {"Avocado"}, "n", Arrays.asList(20)))
			.setRefresh("true")
			.get();

		// save the object {a:[Apple], n:[10,20]} 
		PainlessScriptBuilder psb = new PainlessScriptBuilder();
		Map<String, Object> jsonObject = new ArrayMap(
				"a", new String[] {"Apple"}, 
				"n", Arrays.asList(10, 20));
		psb.setJsonObject(jsonObject);
		
		UpdateRequest up = esjc.prepareUpdate(path);
		up.setRefresh(KRefresh.TRUE);
		up.setScript(psb);
		up.setDebug(true);
		IESResponse resp = up.get();
		resp.check();
		System.out.println(resp.getJson());
		
		// get
		Map<String, Object> got = esjc.get(path);
		Printer.out(got);
		// ...merged?
		List as = SimpleJson.getList(got, "a");
		assert as.contains("Apple");
		assert as.contains("Avocado");
	}

	
	@Test
	public void testCallES_setNull_byRemove() {
		BulkRequestBuilderTest brbt = new BulkRequestBuilderTest();
		brbt.testBulkIndex1();
		
		ESHttpClient esjc = Dep.get(ESHttpClient.class);
		
		ESPath path = new ESPath(new String[]{"test"}, "testCallES_setNull");
		
		esjc.prepareDelete(path).setRefresh(KRefresh.TRUE).get();
		
		esjc.prepareIndex(path).setBodyDoc(
				new ArrayMap("a", new String[] {"Avocado"}, "n", Arrays.asList(20)))
			.setRefresh("true")
			.get();

		Map<String, Object> jsonObject = new ArrayMap("n", Arrays.asList(10, 20));
		// diff? using json-patch https://tools.ietf.org/html/rfc6902
//		[
//	     { "op": "test", "path": "/a/b/c", "value": "foo" },
//	     { "op": "remove", "path": "/a/b/c" },
//	     { "op": "add", "path": "/a/b/c", "value": [ "foo", "bar" ] },
//	     { "op": "replace", "path": "/a/b/c", "value": 42 },
//	     { "op": "move", "from": "/a/b/c", "path": "/a/b/d" },
//	     { "op": "copy", "from": "/a/b/d", "path": "/a/b/e" }
//	   ]
		List<JsonPatchOp> diffs = Arrays.asList(
			JsonPatchOp.remove("/a")
		);
		PainlessScriptBuilder psb = PainlessScriptBuilder.fromJsonPatchOps(diffs);
		Printer.out(psb.toString());
		
		UpdateRequest up = esjc.prepareUpdate(path);
		up.setRefresh(KRefresh.TRUE);
		up.setScript(psb);
		up.setDebug(true);
		IESResponse resp = up.get();
		resp.check();
		System.out.println(resp.getJson());
		
		// get
		Map<String, Object> got = esjc.get(path);
		Printer.out(got);
		// ...removed?
		List as = SimpleJson.getList(got, "a");
		assert as==null || ! as.contains("Avocado");
	}

	

	
	@Test
	public void testScript_setNull_byRemove() {

		List<JsonPatchOp> diffs = Arrays.asList(
			JsonPatchOp.remove("/a"),
			JsonPatchOp.remove("/b/1"),
			JsonPatchOp.replace("/b/1", "c")
		);
		PainlessScriptBuilder psb = PainlessScriptBuilder.fromJsonPatchOps(diffs);
		String s = psb.getScript();
		Printer.out(s);
	}
	

	
	@Test
	public void testScript_DatalogEvent() {
		DataLogEvent event = new DataLogEvent("test", "testid", 1, new String[] {"a","b"}, new ArrayMap("cause","worry","oxid","danw"));
		Map<String, Object> doc = event.toJson2();
		PainlessScriptBuilder psb = PainlessScriptBuilder.fromJsonObject(doc);
		String s = psb.getScript();
		Printer.out(s);
	}

	

	@Test
	public void testCallES_setNull_byReplace() {
		BulkRequestBuilderTest brbt = new BulkRequestBuilderTest();
		brbt.testBulkIndex1();
		
		ESHttpClient esjc = Dep.get(ESHttpClient.class);
		
		ESPath path = new ESPath(new String[]{"test"}, "testCallES_setNull2");
		
		esjc.prepareDelete(path).setRefresh(KRefresh.TRUE).get();
		
		esjc.prepareIndex(path).setBodyDoc(
				new ArrayMap("name", "my-test", "dntn", new ArrayMap("value", 213))
				)
			.setRefresh("true")
			.get();

		List<JsonPatchOp> diffs = Arrays.asList(
			JsonPatchOp.replace("/dntn", null)
		);
		PainlessScriptBuilder psb = PainlessScriptBuilder.fromJsonPatchOps(diffs);
		Printer.out(psb.toString());
		
		UpdateRequest up = esjc.prepareUpdate(path);
		up.setRefresh(KRefresh.TRUE);
		up.setScript(psb);
		up.setDebug(true);
		IESResponse resp = up.get();
		resp.check();
		System.out.println(resp.getJson());
		
		// get
		Map<String, Object> got = esjc.get(path);
		Printer.out(got);
		// ...removed?
		Object as = got.get("dntn");
		assert as==null;
	}

	

	@Test
	public void testNullInArrayBug_middleNull() {
		BulkRequestBuilderTest brbt = new BulkRequestBuilderTest();
		brbt.testBulkIndex1();
		ESHttpClient esjc = Dep.get(ESHttpClient.class);
		
		ESPath path = new ESPath(new String[]{"test"}, "testNullInArrayBug");
		
		esjc.prepareDelete(path).setRefresh(KRefresh.TRUE).get();
		
		esjc.prepareIndex(path).setBodyDoc(
				new ArrayMap(
					"name", "my-test",
					"nums", Arrays.asList("zero","one","two"),
					"fruit", Arrays.asList("apple", "banana", "cantaloupe"),
					"inner", new ArrayMap(
							"colours", Arrays.asList("red", "green", "blue"),
							"people", Arrays.asList("alice", "bob", "claire")
					)
				)
			)
			.setRefresh("true")
			.get();

		// based on looking at jsonpatch output in .js
		List<JsonPatchOp> diffs = Arrays.asList(
			JsonPatchOp.remove("/nums/2"), // Remove last item from top-level list
			JsonPatchOp.remove("/fruit/1"), // Remove middle item from top-level list
			JsonPatchOp.remove("/inner/colours/2"), // Remove last item from nested list
			JsonPatchOp.remove("/inner/people/1") // Remove middle item from nested list
		);
		PainlessScriptBuilder psb = PainlessScriptBuilder.fromJsonPatchOps(diffs);
		Printer.out(psb.toString());
		
		UpdateRequest up = esjc.prepareUpdate(path);
		up.setRefresh(KRefresh.TRUE);
		up.setScript(psb);
		up.setDebug(true);
		IESResponse resp = up.get();
		resp.check();
		System.out.println(resp.getJson());
		
		// get
		Map<String, Object> got = esjc.get(path);
		Printer.out(got);
		// ...removed?
		List nums = SimpleJson.getList(got, "nums");
		List fruit = SimpleJson.getList(got, "fruit");
		Map inner = SimpleJson.get(got, "inner");
		List colours = SimpleJson.getList(inner, "colours");
		List people = SimpleJson.getList(inner, "people");
		assert Containers.same(nums, Arrays.asList("zero","one")) : nums;
		assert Containers.same(fruit, Arrays.asList("apple","cantaloupe")) : fruit;
		assert Containers.same(colours, Arrays.asList("red","green")) : colours;
		assert Containers.same(people, Arrays.asList("alice","claire")) : people;
	}

	

	@Test
	public void testNullInArrayBug_simple() {
		BulkRequestBuilderTest brbt = new BulkRequestBuilderTest();
		brbt.testBulkIndex1();
		ESHttpClient esjc = Dep.get(ESHttpClient.class);
		
		ESPath path = new ESPath(new String[]{"test"}, "testNullInArrayBug");
		
		esjc.prepareDelete(path).setRefresh(KRefresh.TRUE).get();
		
		esjc.prepareIndex(path).setBodyDoc(
				new ArrayMap("name", "my-test", "nums", Arrays.asList("zero","one","two"))
				)
			.setRefresh("true")
			.get();

		// based on looking at jsonpatch output in .js
		List<JsonPatchOp> diffs = Arrays.asList(
			JsonPatchOp.remove("/nums/2")
		);
		PainlessScriptBuilder psb = PainlessScriptBuilder.fromJsonPatchOps(diffs);
		Printer.out(psb.toString());
		
		UpdateRequest up = esjc.prepareUpdate(path);
		up.setRefresh(KRefresh.TRUE);
		up.setScript(psb);
		up.setDebug(true);
		IESResponse resp = up.get();
		resp.check();
		System.out.println(resp.getJson());
		
		// get
		Map<String, Object> got = esjc.get(path);
		Printer.out(got);
		// ...removed?
		List nums = SimpleJson.getList(got, "nums");
		assert Containers.same(nums, Arrays.asList("zero","one")) : nums;
	}

	

	@Test
	public void testSetNullInArray() {
		BulkRequestBuilderTest brbt = new BulkRequestBuilderTest();
		brbt.testBulkIndex1();
		ESHttpClient esjc = Dep.get(ESHttpClient.class);
		
		ESPath path = new ESPath(new String[]{"test"}, "testSetNullInArray");
		
		esjc.prepareDelete(path).setRefresh(KRefresh.TRUE).get();
		
		esjc.prepareIndex(path).setBodyDoc(
				new ArrayMap("name", "my-test-null-in-array", "nums", new ArrayList())
				)
			.setRefresh("true")
			.get();

		// based on looking at jsonpatch output in .js
		List<JsonPatchOp> diffs = Arrays.asList(
			JsonPatchOp.remove("/nums/0")
		);
		PainlessScriptBuilder psb = PainlessScriptBuilder.fromJsonPatchOps(diffs);
		Printer.out(psb.getScript());
		
		UpdateRequest up = esjc.prepareUpdate(path);
		up.setRefresh(KRefresh.TRUE);
		up.setScript(psb);
		up.setDebug(true);
		IESResponse resp = up.get();
		resp.check();
		System.out.println(resp.getJson());
		
		// get
		Map<String, Object> got = esjc.get(path);
		Printer.out(got);
		// ...removed?
		List nums = SimpleJson.getList(got, "nums");
		assert nums==null || nums.isEmpty();
	}

	
	@Test
	public void testCallES_patch_remove_add_replace() {
		BulkRequestBuilderTest brbt = new BulkRequestBuilderTest();
		brbt.testBulkIndex1();
		
		ESHttpClient esjc = Dep.get(ESHttpClient.class);
		
		ESPath path = new ESPath("test", "testCallES_patch_remove_add_replace");
		
		esjc.prepareDelete(path).setRefresh(KRefresh.TRUE).get();
		
		String b4 = "{'testa':{'b':{'c':3}},'x':24}".replace('\'','"');
		Object before = WebUtils2.parseJSON(b4);
		esjc.prepareIndex(path).setBodyDoc(before)
			.setDebug(true)
			.setRefresh(KRefresh.TRUE)
			.get();

		{
			Utils.sleep(100);
			Map<String, Object> got = esjc.get(path);
			Printer.out(got);
		}
		// diff? using json-patch https://tools.ietf.org/html/rfc6902
//		[
//	     { "op": "test", "path": "/a/b/c", "value": "foo" },
//	     { "op": "remove", "path": "/a/b/c" },
//	     { "op": "add", "path": "/a/b/c", "value": [ "foo", "bar" ] },
//	     { "op": "replace", "path": "/a/b/c", "value": 42 },
//	     { "op": "move", "from": "/a/b/c", "path": "/a/b/d" },
//	     { "op": "copy", "from": "/a/b/d", "path": "/a/b/e" }
//	   ]
		List<JsonPatchOp> diffs = Arrays.asList(
			JsonPatchOp.remove("/testa/b/c"),
//			JsonPatchOp.add("/a/b/c", new String[] {"foo","bar"}),
//			JsonPatchOp.replace("/a/b/c/0", "meh"),
			JsonPatchOp.add("/f", "frog")
//			JsonPatchOp.add("/d", new ArrayMap("e",5))
		);
		PainlessScriptBuilder psb = PainlessScriptBuilder.fromJsonPatchOps(diffs);
		Printer.out(psb.toString());
		
		UpdateRequest up = esjc.prepareUpdate(path);
		up.setRefresh(KRefresh.TRUE);
		up.setScript(psb);
		up.setDebug(true);
		IESResponse resp = up.get();
		resp.check();
		System.out.println(resp.getJson());
		
		// get
		Map<String, Object> got = esjc.get(path);
		Printer.out(got);
		// ...removed?
		List as = SimpleJson.getList(got, "a");
		assert as==null || ! as.contains("Avocado");
	}
	
}
