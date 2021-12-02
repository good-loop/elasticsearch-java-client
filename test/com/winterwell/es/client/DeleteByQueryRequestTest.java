package com.winterwell.es.client;

import org.junit.Test;

import com.winterwell.es.ESPath;
import com.winterwell.es.ESTest;
import com.winterwell.es.client.admin.CreateIndexRequest;
import com.winterwell.es.client.query.ESQueryBuilders;
import com.winterwell.utils.Utils;
import com.winterwell.utils.containers.ArrayMap;
import com.winterwell.utils.time.Time;
import com.winterwell.web.WebEx;

public class DeleteByQueryRequestTest extends ESTest {


	@Test
	public void testDeleteByQuery() {
		ESHttpClient esjc = getESJC();		
		// make an index
		String idx = "test_dbq";
		if ( ! esjc.admin().indices().indexExists(idx)) {
			CreateIndexRequest cir = esjc.admin().indices().prepareCreate(idx);
			cir.get().check();
			Utils.sleep(100);					
		}

		// now index an item
		IndexRequest irb = esjc.prepareIndex(idx, "test_id_1");
		irb.setBodyDoc(new ArrayMap(
			"foo", "hello",
			"bar", "world"
		));
		irb.setDebug(true);
		IESResponse resp2 = irb.get().check();
		System.out.println(resp2);
		// and another
		IndexRequest irb2 = esjc.prepareIndex(idx, "test_id_2");
		irb2.setBodyDoc(new ArrayMap(
			"foo", "foo",
			"bar", "pub"
		));
		irb2.setDebug(true);
		IESResponse resp3 = irb2.get().check();
		System.out.println(resp3);
		
		Utils.sleep(1000);
		
		// and delete it!
		DeleteByQueryRequest drb = new DeleteByQueryRequest(esjc, idx);
		drb.setQuery(ESQueryBuilders.matchQuery("foo", "hello"));
		drb.setDebug(true);
		
		drb.get().check();
	}
	
	

	@Test
	public void testDeleteByQueryNov() {
		ESHttpClient esjc = getESJC();		
		// make an index
		String idx = "test_dbq";

		// and delete it!
		DeleteByQueryRequest drb = new DeleteByQueryRequest(esjc, idx);
		drb.setQuery(ESQueryBuilders.dateRangeQuery("time", 
				null, //new Time(2021,12,1), 
				new Time(2021,11,30,23,59,59)
				));
		drb.setDebug(true);
		
		drb.get().check();
	}
	
}
