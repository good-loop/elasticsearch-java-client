package com.winterwell.es.client.admin;

import java.util.Map;

import org.junit.Test;

import com.winterwell.es.ESTest;
import com.winterwell.es.ESType;
import com.winterwell.es.client.ESHttpClient;
import com.winterwell.es.client.IESResponse;
import com.winterwell.es.client.IndexRequest;
import com.winterwell.gson.Gson;
import com.winterwell.utils.Printer;
import com.winterwell.utils.Utils;
import com.winterwell.utils.containers.ArrayMap;
import com.winterwell.utils.web.SimpleJson;

public class PutMappingRequestTest extends ESTest {

	public String makeRandomIndexWithMapping() {
		ESHttpClient esjc = getESJC();		
		// make an index
		String v = Utils.getRandomString(3);
		String idx = "test_mapping_"+v;
		CreateIndexRequest cir = esjc.admin().indices().prepareCreate(idx);
		cir.get().check();
		Utils.sleep(100);					
				
		// set a mapping
		String type = "mytype";
		PutMappingRequest pm = esjc.admin().indices().preparePutMapping(idx, type);
		ESType mytype = new ESType()
				.property("foo", ESType.keyword)
				.property("bar", new ESType().text());
		pm.setMapping(mytype);
		pm.setDebug(true);
		
		IESResponse resp = pm.get().check();
		Printer.out(resp.getJson());	
		return idx;
	}
	
	@Test
	public void testMakeIndexWithMapping() {
		String idx = makeRandomIndexWithMapping();
	}
	

	@Test
	public void testPutMappingRequestBuilderWithTypeName() {
		ESHttpClient esjc = getESJC();		
		// make an index
		String v = Utils.getRandomString(3);
		String idx = "test_mapping_"+v;
		CreateIndexRequest cir = esjc.admin().indices().prepareCreate(idx);
		cir.get().check();
		Utils.sleep(100);					
				
		// set a mapping
		String type = "mytype";
		PutMappingRequest pm = esjc.admin().indices().preparePutMapping(idx);
		ESType mytype = new ESType()
				.property("foo", ESType.keyword)
				.property("bar", new ESType().text());
		pm.setIncludeTypeName(true);
		pm.setType(type);
		pm.setMapping(mytype);		
		pm.setDebug(true);
		
		IESResponse resp = pm.get().check();
		Printer.out(resp.getJson());				
	}

	@Test
	public void testMappingGood() {
		ESHttpClient esjc = getESJC();		
		// make an index
		String v = Utils.getRandomString(3);
		String idx = "test_mapping_"+v;
		CreateIndexRequest cir = esjc.admin().indices().prepareCreate(idx);
		cir.get().check();
		Utils.sleep(100);					
				
		GetMappingRequest gm0 = esjc.admin().indices().prepareGetMapping(idx);
		Map<String, Object> jobj0 = gm0.get().getParsedJson();
		Map m0 = esjc.admin().indices().getMapping(idx);
		
		// set a mapping
		PutMappingRequest pm = esjc.admin().indices().preparePutMapping(idx);
		ESType mytype = new ESType()
				.property("foo", ESType.keyword)
				.property("bar", new ESType().text());
		pm.setMapping(mytype);
		pm.setDebug(true);
		
		IESResponse resp = pm.get().check();
		
		// now index an item
		IndexRequest irb = esjc.prepareIndex(idx, "test_id_1");
		irb.setBodyDoc(new ArrayMap(
			"foo", "hello",
			"bar", "world"
		));
		irb.setDebug(true);
		IESResponse resp2 = irb.get().check();
		System.out.println(resp2);
		
		// get mapping
		GetMappingRequest gm = esjc.admin().indices().prepareGetMapping(idx);
		Map<String, Object> jobj = gm.get().getParsedJson();
		Map mapping = SimpleJson.get(jobj, idx, "mappings", "properties");
//		System.out.println(jobj);
		assert Gson.toJSON(mapping.get("foo")).equals("{\"type\":\"keyword\"}") : mapping;
	}
		

	@Test
	public void testMappingBad() {
		ESHttpClient esjc = getESJC();		
		// make an index
		String v = Utils.getRandomString(3);
		String idx = "test_mapping_"+v;
		CreateIndexRequest cir = esjc.admin().indices().prepareCreate(idx);
		cir.get().check();
		Utils.sleep(100);					
				
		// set a mapping
		PutMappingRequest pm = esjc.admin().indices().preparePutMapping(idx);
		ESType mytype = new ESType()
				.property("foo", ESType.keyword)
				.property("bar", new ESType().INTEGER());
		pm.setMapping(mytype);
		pm.setDebug(true);
		
		IESResponse resp = pm.get().check();
		
		// now index an item
		try {
			IndexRequest irb = esjc.prepareIndex(idx, "test_id_1");
			irb.setBodyDoc(new ArrayMap(
				"foo", true,
				"bar", "Not a number"
			));
			irb.setDebug(true);
			IESResponse resp2 = irb.get().check();
			assert false;
		} catch(Exception ex) {
			// meant to fail :)
		}
	}
	
}
