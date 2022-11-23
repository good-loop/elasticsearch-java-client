package com.winterwell.es.client;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.BeforeClass;
import org.junit.Test;

import com.winterwell.es.ESTest;
import com.winterwell.es.UtilsForESTests;
import com.winterwell.gson.FlexiGson;
import com.winterwell.utils.Dep;
import com.winterwell.utils.Utils;
import com.winterwell.utils.containers.ArrayMap;

public class BulkRequestBuilderTest extends ESTest {


	public final static String INDEX = "testbulk";

	@BeforeClass
	public static void setup() {
		ESHttpClient esjc = getESJC();
		esjc.admin().indices().prepareCreate(BulkRequestBuilderTest.INDEX).get();
	}

	@Test
	public void testBulkIndex1() {
		Dep.setIfAbsent(FlexiGson.class, new FlexiGson());
		Dep.setIfAbsent(ESConfig.class, new ESConfig());
		ESConfig esconfig = Dep.get(ESConfig.class);
		if ( ! Dep.has(ESHttpClient.class)) Dep.setSupplier(ESHttpClient.class, false, ESHttpClient::new);
		UtilsForESTests.init();
		ESHttpClient esc = Dep.get(ESHttpClient.class);
		esc.getESVersion();
		
		BulkRequest bulk = esc.prepareBulk();
		IndexRequest pi = esc.prepareIndex(INDEX, "simple", "s1");
		pi.setBodyMap(new ArrayMap("one", "a"));
		bulk.add(pi);
		
		BulkResponse br = bulk.get();
		assert ! br.hasErrors() : br.getError();
		
		Utils.sleep(1500);
		
		Map<String, Object> got = esc.get(INDEX, "simple", "s1");
		System.out.println(got);
	}


	@Test
	public void testBulkIndexMany() {
		// NB: tests must return void
		testBulkIndexMany2();
	}
	
	public List<String> testBulkIndexMany2() {
		Dep.setIfAbsent(FlexiGson.class, new FlexiGson());
		UtilsForESTests.init();
		ESHttpClient esc = getESJC();		
		
		List<String> ids = new ArrayList();
		BulkRequest bulk = esc.prepareBulk();
		for(int i=0; i<100; i++) {
			IndexRequest pi = esc.prepareIndex(INDEX, "simple", "s_"+i);			
			pi.setBodyMap(new ArrayMap("k", ""+i, "name", "name"+i));
			bulk.add(pi);
			ids.add("s_"+i);
		}		
		bulk.setRefresh(KRefresh.WAIT_FOR);
		bulk.setDebug(true);
		BulkResponse br = bulk.get();
		assert ! br.hasErrors() : br.getError();
		
		Map<String, Object> got = esc.get(INDEX, "simple", "s_22");
		System.out.println(got);
		return ids;
	}
}
